use std::io::IoSlice;

use futures_util::FutureExt;
use http::{header, HeaderMap, HeaderValue, Response, StatusCode, Version};
use http_body::Body;
use http_body_util::BodyExt;
use tokio::io::AsyncWriteExt;

use crate::{
    h1::{write_chunk_size, Http1Write, ZerocopyResponse, ZerocopySend, WRITE_BUF_BATCH_THRESHOLD},
    Http1Options,
};

/// A Content-Length value: an empty body's (redirects, 304s) is the static `0` rather
/// than a buffer the number is formatted into (edge#10); the bytes are the same.
#[inline]
fn length_value(n: u64) -> HeaderValue {
    if n == 0 {
        HeaderValue::from_static("0")
    } else {
        n.into()
    }
}

impl<Io> Http1Write<Io>
where
    Io: tokio::io::AsyncWrite + Unpin + 'static,
{
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub(crate) async fn write_response<Z: ZerocopySend<Io>>(
        &mut self,
        mut response: Response<
            impl Body<Data = bytes::Bytes, Error = impl std::error::Error> + Unpin,
        >,
        version: Version,
        write_trailers: bool,
        is_head: bool,
        zerocopy: &mut Z,
        options: &Http1Options,
        cached_headers: &std::cell::RefCell<Option<HeaderMap>>,
    ) -> Result<(), std::io::Error> {
        // What the head needs from the response's headers, in one pass instead of a
        // lookup (a hash of the name) for each (edge#10): whether it has a Date, and its
        // first Content-Length and Transfer-Encoding, as `HeaderMap::get` gives them.
        let (mut has_date, mut length, mut encoding) = (false, None, None);
        for (name, value) in response.headers() {
            if *name == header::DATE {
                has_date = true;
            } else if *name == header::CONTENT_LENGTH {
                length = length.or(Some(value));
            } else if *name == header::TRANSFER_ENCODING {
                encoding = encoding.or(Some(value));
            }
        }
        let add_date = options.send_date_header && !has_date;
        // Such a response gets no framing headers either: a 1xx or 204 must not have them
        // (RFC 9110 Section 8.6, RFC 9112 Section 6.1), and a length made up for a 304
        // would be taken for that of the response it stands for.
        let bodiless = is_bodiless(response.status());
        // If the body has a size hint, the Content-Length when it is not set
        let add_length = match response.body().size_hint().exact() {
            Some(n) if !bodiless && length.is_none() => Some(n),
            _ => None,
        };
        // Responses with trailers require chunked encoding.
        let chunked = !bodiless
            && (write_trailers
                || match encoding {
                    Some(v) => v.to_str().ok().is_some_and(|s| {
                        s.split(',')
                            .any(|s| s.trim().eq_ignore_ascii_case("chunked"))
                    }),
                    None => {
                        add_length.is_none()
                            && length
                                .and_then(|v| v.to_str().ok())
                                .is_none_or(|s| s.parse::<u64>().is_err())
                    }
                });

        // The Date and Content-Length the head adds go after the response's own headers,
        // where inserting them into the map put them; a chunked response, which changes
        // the map further, has them inserted as before.
        let (date, added_length) = if chunked {
            if add_date {
                let date = self.get_date_header_value();
                response.headers_mut().insert(header::DATE, date);
            }
            if let Some(n) = add_length {
                response
                    .headers_mut()
                    .insert(header::CONTENT_LENGTH, length_value(n));
            }
            response.headers_mut().insert(
                header::TRANSFER_ENCODING,
                HeaderValue::from_static("chunked"),
            );
            while response
                .headers_mut()
                .remove(header::CONTENT_LENGTH)
                .is_some()
            {}
            (false, None)
        } else {
            (add_date, add_length)
        };

        let content_length = if chunked || bodiless {
            None
        } else if let Some(n) = added_length {
            Some(n)
        } else {
            response
                .headers()
                .get(header::CONTENT_LENGTH)
                .map(|cl| {
                    cl.to_str()
                        .ok()
                        .and_then(|cls| cls.parse::<u64>().ok())
                        .ok_or_else(|| std::io::Error::other("invalid Content-Length value"))
                })
                .transpose()?
        };

        let (parts, body, chunked) = if !is_head && !bodiless {
            let (parts, body) = response.into_parts();
            (parts, Some(body), chunked)
        } else {
            let (parts, _) = response.into_parts();
            (parts, None, false)
        };

        self.response_head_buf.clear();
        let estimated_head_len = 30 + parts.headers.len() * 30; // Similar to Hyper's heuristic
        if self.response_head_buf.capacity() < estimated_head_len {
            self.response_head_buf
                .reserve(estimated_head_len - self.response_head_buf.capacity());
        }
        let head = &mut self.response_head_buf;
        if version == Version::HTTP_10 {
            head.extend_from_slice(b"HTTP/1.0 ");
        } else {
            head.extend_from_slice(b"HTTP/1.1 ");
        }
        let status = parts.status;
        head.extend_from_slice(status.as_str().as_bytes());
        if let Some(canonical_reason) = status.canonical_reason() {
            head.extend_from_slice(b" ");
            head.extend_from_slice(canonical_reason.as_bytes());
        }
        head.extend_from_slice(b"\r\n");
        for (name, value) in &parts.headers {
            head.extend_from_slice(name.as_str().as_bytes());
            head.extend_from_slice(b": ");
            head.extend_from_slice(value.as_bytes());
            head.extend_from_slice(b"\r\n");
        }
        if date {
            // This thread's value, copied into the head without a clone of it.
            crate::date::with_thread_date(std::time::SystemTime::now(), |value| {
                head.extend_from_slice(b"date: ");
                head.extend_from_slice(value.map_or(&b""[..], HeaderValue::as_bytes));
                head.extend_from_slice(b"\r\n");
            });
        }
        if let Some(n) = added_length {
            head.extend_from_slice(b"content-length: ");
            head.extend_from_slice(length_value(n).as_bytes());
            head.extend_from_slice(b"\r\n");
        }
        head.extend_from_slice(b"\r\n");
        unsafe {
            self.write_buf.push(IoSlice::new(head));
        }

        if !chunked && body.is_some() {
            if let Some(content_length) = content_length {
                if let Some(zero_copy) = parts.extensions.get::<ZerocopyResponse>() {
                    if zerocopy.enabled() {
                        // Zerocopy
                        unsafe {
                            self.write_buf
                                .flush(&mut self.io, options.enable_vectored_write)
                                .await?
                        };

                        // SAFETY: the borrowed I/O is only used for zerocopy, and the
                        // borrow ends when the future is dropped.
                        let zerocopy_io = unsafe { self.io.borrow_for_zerocopy() };
                        zerocopy
                            .send(zero_copy, zerocopy_io, content_length)
                            .await?;
                        self.io.flush().await?;
                        let reclaimed_headers = parts.headers;
                        *cached_headers.borrow_mut() = Some(reclaimed_headers);
                        return Ok(());
                    }
                }
            }
        }

        if let Some(mut body) = body {
            let mut trailers_written = false;
            let mut first_chunk = true;
            let mut body_len: u64 = 0;
            while let Some(chunk) = futures_util::select_biased! {
                // Biased, so the next chunk is tried before flushing the buffer.

                chunk = body.frame().fuse() => chunk,
                _ = (async {
                    if !first_chunk {
                        let _ = unsafe {
                            self.write_buf
                                .flush(&mut self.io, options.enable_vectored_write)
                                .await
                        };
                        let _ = self.io.flush().await;
                    }
                    std::future::pending::<()>().await
                }).fuse() => unreachable!()
            } {
                first_chunk = false;
                let chunk = chunk.map_err(|e| std::io::Error::other(e.to_string()))?;
                match chunk.into_data() {
                    Ok(data) => {
                        if data.is_empty() {
                            continue;
                        }
                        body_len += data.len() as u64;
                        if content_length.is_some_and(|cl| body_len > cl) {
                            return Err(std::io::Error::other(
                                "body length exceeds Content-Length",
                            ));
                        }
                        if chunked {
                            let mut chunk_size_buf = [0u8; 18];
                            let chunk_size = write_chunk_size(&mut chunk_size_buf, data.len());
                            self.write_buf.push_copy(chunk_size);
                            self.write_buf.push_bytes(data);
                            unsafe {
                                self.write_buf.push(IoSlice::new(b"\r\n"));
                            }
                        } else {
                            self.write_buf.push_bytes(data);
                        }
                        while self.write_buf.len() >= WRITE_BUF_BATCH_THRESHOLD {
                            let bytes_written = unsafe {
                                self.write_buf
                                    .write(&mut self.io, options.enable_vectored_write)
                                    .await?
                            };
                            if bytes_written == 0 {
                                return Err(std::io::ErrorKind::WriteZero.into());
                            }
                        }
                    }
                    Err(chunk) => {
                        if content_length.is_some_and(|cl| body_len != cl) {
                            return Err(std::io::Error::other(
                                "body length is smaller than Content-Length",
                            ));
                        }
                        if let Ok(trailers) = chunk.into_trailers() {
                            if write_trailers {
                                unsafe {
                                    self.write_buf.push(IoSlice::new(b"0\r\n"));
                                    for (name, value) in &trailers {
                                        self.write_buf.push_copy(name.as_str().as_bytes());
                                        self.write_buf.push(IoSlice::new(b": "));
                                        self.write_buf.push_copy(value.as_bytes());
                                        self.write_buf.push(IoSlice::new(b"\r\n"));
                                    }
                                    self.write_buf.push(IoSlice::new(b"\r\n"));
                                }
                                trailers_written = true;
                            }
                            break;
                        }
                    }
                };
            }
            if content_length.is_some_and(|cl| body_len != cl) {
                return Err(std::io::Error::other(
                    "body length is smaller than Content-Length",
                ));
            }
            if chunked && !trailers_written {
                // Terminating chunk
                unsafe {
                    self.write_buf.push(IoSlice::new(b"0\r\n\r\n"));
                }
            }
        }
        unsafe {
            self.write_buf
                .flush(&mut self.io, options.enable_vectored_write)
                .await?;
        }
        self.io.flush().await?;
        let reclaimed_headers = parts.headers;
        *cached_headers.borrow_mut() = Some(reclaimed_headers);

        Ok(())
    }

    #[inline]
    pub(crate) async fn write_100_continue(
        &mut self,
        version: Version,
    ) -> Result<(), std::io::Error> {
        if version == Version::HTTP_10 {
            self.io.write_all(b"HTTP/1.0 100 Continue\r\n\r\n").await?;
        } else {
            self.io.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        }
        self.io.flush().await?;

        Ok(())
    }

    #[inline]
    pub(crate) async fn write_early_hints(
        &mut self,
        version: Version,
        headers: HeaderMap,
    ) -> Result<(), std::io::Error> {
        let mut head = Vec::new();
        if version == Version::HTTP_10 {
            head.extend_from_slice(b"HTTP/1.0 103 Early Hints\r\n");
        } else {
            head.extend_from_slice(b"HTTP/1.1 103 Early Hints\r\n");
        }
        let mut current_header_name = None;
        for (name, value) in headers {
            if let Some(name) = name {
                current_header_name = Some(name);
            };
            if let Some(current_header_name) = &current_header_name {
                head.extend_from_slice(current_header_name.as_str().as_bytes());
                if value.is_empty() {
                    head.extend_from_slice(b":\r\n");
                    continue;
                }
                head.extend_from_slice(b": ");
                head.extend_from_slice(value.as_bytes());
                head.extend_from_slice(b"\r\n");
            }
        }
        head.extend_from_slice(b"\r\n");

        self.io.write_all(&head).await?;

        Ok(())
    }
}

/// Whether a response with this status ends with its head, whatever its fields say
/// (RFC 9112 Section 6.3). A 304 may carry the `Content-Length` of the response it
/// stands for (RFC 9110 Section 8.6).
#[inline]
fn is_bodiless(status: StatusCode) -> bool {
    status.is_informational()
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
}

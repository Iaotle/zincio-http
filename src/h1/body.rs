use std::{
    future::Future,
    mem::MaybeUninit,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::{Context, Poll},
};

use bytes::Buf;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri};
use http_body::Body;
use kanal::AsyncReceiver;
use memchr::memmem;

use crate::{h1::Http1Read, Http1Options, Incoming};

/// Coordinates `100 Continue` between the request-body consumer and the
/// socket reader.
#[derive(Default)]
pub(crate) struct ContinueSignal {
    wanted: AtomicBool,
    notify: tokio::sync::Notify,
}

impl ContinueSignal {
    /// Records the handler's interest in the body and wakes the reader.
    #[inline]
    fn request(&self) {
        self.wanted.store(true, Ordering::Relaxed);
        self.notify.notify_one();
    }

    /// Whether the handler has asked for the body.
    #[inline]
    fn is_wanted(&self) -> bool {
        self.wanted.load(Ordering::Relaxed)
    }
}

impl<Io> Http1Read<Io>
where
    Io: tokio::io::AsyncRead + Unpin + 'static,
{
    #[inline]
    pub(crate) async fn read_body_fn(
        &mut self,
        body_tx: kanal::AsyncSender<Result<http_body::Frame<bytes::Bytes>, std::io::Error>>,
        content_length: u64,
        send_continue_body: &Option<Arc<ContinueSignal>>,
        continue_sent: &std::cell::RefCell<bool>,
    ) -> Result<(), std::io::Error> {
        let mut remaining = content_length;
        let mut just_started = true;
        while remaining > 0 {
            {
                let mut continue_sent = continue_sent.borrow_mut();
                if !*continue_sent
                    && send_continue_body
                        .as_ref()
                        .is_some_and(|signal| signal.is_wanted())
                {
                    *continue_sent = true;
                }
            }

            let have_to_read_buf = !just_started || self.read_buf.is_empty();
            just_started = false;
            if have_to_read_buf {
                let Some(n) = self.fill_buf_or_wanted(send_continue_body).await? else {
                    continue;
                };
                if n == 0 {
                    break;
                }
            }
            let chunk = self
                .read_buf
                .split_to(
                    self.read_buf
                        .len()
                        .min(remaining.min(usize::MAX as u64) as usize),
                )
                .freeze();
            remaining -= chunk.len() as u64;

            let _ = body_tx.send(Ok(http_body::Frame::data(chunk))).await;
        }
        if remaining > 0 {
            // Some response body length remaining, but there's EOF...
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected eof before all data was read",
            ));
        }
        Ok(())
    }

    #[inline]
    pub(crate) async fn read_body_chunk(
        &mut self,
        would_have_trailers: bool,
        send_continue_body: &Option<Arc<ContinueSignal>>,
        continue_sent: &std::cell::RefCell<bool>,
        existing_remaining: &mut usize,
    ) -> Result<bytes::Bytes, std::io::Error> {
        let len = if *existing_remaining > 0 {
            *existing_remaining // Read remaining bytes
        } else {
            let mut len_buf_pos: usize = 0;
            let mut just_started = true;
            loop {
                if len_buf_pos >= 48 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "chunk length buffer overflow",
                    ));
                }

                let begin_search = len_buf_pos.saturating_sub(1);

                let have_to_read_buf = !just_started || self.read_buf.is_empty();
                just_started = false;
                if have_to_read_buf {
                    {
                        let mut continue_sent = continue_sent.borrow_mut();
                        if !*continue_sent
                            && send_continue_body
                                .as_ref()
                                .is_some_and(|signal| signal.is_wanted())
                        {
                            *continue_sent = true;
                        }
                    }
                    let Some(n) = self.fill_buf_or_wanted(send_continue_body).await? else {
                        continue;
                    };
                    if n == 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "unexpected EOF",
                        ));
                    }
                    len_buf_pos += n;
                } else {
                    len_buf_pos += self.read_buf.len();
                }

                if let Some(pos) =
                    memmem::find(&self.read_buf[begin_search..len_buf_pos.min(48)], b"\r\n")
                {
                    let numbers = std::str::from_utf8(&self.read_buf[..begin_search + pos])
                        .map_err(|_| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "invalid chunk length",
                            )
                        })?;
                    let len = usize::from_str_radix(numbers, 16).map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid chunk length")
                    })?;
                    *existing_remaining = len;

                    // Ignore the trailing CRLF
                    self.read_buf.advance(begin_search + pos + 2);
                    break len;
                }
            }
        };
        let mut read = 0;
        if len == 0 && would_have_trailers {
            return Ok(bytes::Bytes::new()); // Empty terminating chunk
        }
        let mut just_started = true;
        // + 2, because we need to read the trailing CRLF
        let Some(len_plus_two) = len.checked_add(2) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "chunk length too large",
            ));
        };
        // Once all of the data is there, its CRLF is needed too
        while read < len_plus_two && (len <= 4096 || read < 4096 || read >= len) {
            let have_to_read_buf = !just_started || self.read_buf.is_empty();
            just_started = false;
            if have_to_read_buf {
                {
                    let mut continue_sent = continue_sent.borrow_mut();
                    if !*continue_sent
                        && send_continue_body
                            .as_ref()
                            .is_some_and(|signal| signal.is_wanted())
                    {
                        *continue_sent = true;
                    }
                }
                let Some(n) = self.fill_buf_or_wanted(send_continue_body).await? else {
                    continue;
                };
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF",
                    ));
                }
                read += n;
            } else {
                read += self.read_buf.len();
            }
        }
        *existing_remaining = len.saturating_sub(read);
        let chunk = self.read_buf.split_to(len.min(read)).freeze();
        if chunk.len() < len {
            // Chunk not fully read
            return Ok(chunk);
        }
        if !chunk.is_empty() {
            // Advance the trailing CRLF, except for terminating chunks
            // (this could interfere with trailers)
            let crlf = self.read_buf.split_to(2).freeze();
            if crlf != b"\r\n"[..] {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "chunk missing trailing CRLF",
                ));
            }
        }
        Ok(chunk)
    }

    #[inline]
    pub(crate) async fn read_trailers(
        &mut self,
        options: &Http1Options,
    ) -> Result<Option<HeaderMap>, std::io::Error> {
        let mut bytes_read: usize = 0;
        let mut just_started = true;
        while bytes_read < options.max_header_size {
            let old_bytes_read = bytes_read;
            let begin_search = old_bytes_read.saturating_sub(3);

            let have_to_read_buf = !just_started || self.read_buf.is_empty();
            just_started = false;
            if have_to_read_buf {
                let n = self.fill_buf().await?;
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF",
                    ));
                }
                bytes_read = (old_bytes_read + n).min(options.max_header_size);
            } else {
                bytes_read = (old_bytes_read + self.read_buf.len()).min(options.max_header_size)
            }

            if bytes_read >= 2 && self.read_buf[0] == b'\r' && self.read_buf[1] == b'\n' {
                // No trailers, return None
                self.read_buf.advance(2);
                return Ok(None);
            }

            if let Some(separator_index) =
                memmem::find(&self.read_buf[begin_search..bytes_read], b"\r\n\r\n")
            {
                let to_parse_length = begin_search + separator_index + 4;
                let buf_ro = self.read_buf.split_to(to_parse_length).freeze();

                let mut httparse_trailers =
                    vec![httparse::EMPTY_HEADER; options.max_header_count].into_boxed_slice();
                let status = httparse::parse_headers(&buf_ro, &mut httparse_trailers)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
                if let httparse::Status::Complete((_, trailers)) = status {
                    let mut trailers_constructed = HeaderMap::new();
                    for header in trailers {
                        if header == &httparse::EMPTY_HEADER {
                            // No more headers...
                            break;
                        }
                        let name = HeaderName::from_bytes(header.name.as_bytes())
                            .map_err(|e| std::io::Error::other(e.to_string()))?;
                        let value_start = header.value.as_ptr() as usize - buf_ro.as_ptr() as usize;
                        let value_len = header.value.len();
                        // Safety: the header value is already validated by httparse
                        let value = unsafe {
                            HeaderValue::from_maybe_shared_unchecked(
                                buf_ro.slice(value_start..(value_start + value_len)),
                            )
                        };
                        trailers_constructed.append(name, value);
                    }

                    return Ok(Some(trailers_constructed));
                } else {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "trailer headers incomplete",
                    ));
                }
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "request too large",
        ))
    }

    /// Reads socket bytes, returning `Ok(None)` when the handler asked for
    /// the body while waiting (the caller re-checks interest and loops).
    /// `Ok(Some(n))` carries the `fill_buf` byte count, with 0 meaning EOF.
    #[inline]
    async fn fill_buf_or_wanted(
        &mut self,
        send_continue_body: &Option<Arc<ContinueSignal>>,
    ) -> Result<Option<usize>, std::io::Error> {
        match send_continue_body.as_ref() {
            Some(signal) => {
                let notified = std::pin::pin!(signal.notify.notified());
                let fill = std::pin::pin!(self.fill_buf());
                match futures_util::future::select(notified, fill).await {
                    futures_util::future::Either::Left((_, _)) => Ok(None),
                    futures_util::future::Either::Right((res, _)) => res.map(Some),
                }
            }
            // No Expect: 100-continue on this request; plain socket read.
            None => self.fill_buf().await.map(Some),
        }
    }

    #[inline]
    pub(crate) async fn read_chunked_body_fn(
        &mut self,
        body_tx: kanal::AsyncSender<Result<http_body::Frame<bytes::Bytes>, std::io::Error>>,
        would_have_trailers: bool,
        send_continue_body: &Option<Arc<ContinueSignal>>,
        continue_sent: &std::cell::RefCell<bool>,
        options: &Http1Options,
    ) -> Result<(), std::io::Error> {
        let mut existing_remaining = 0;
        loop {
            let chunk = self
                .read_body_chunk(
                    would_have_trailers,
                    send_continue_body,
                    continue_sent,
                    &mut existing_remaining,
                )
                .await?;
            if chunk.is_empty() {
                break;
            }

            let _ = body_tx.send(Ok(http_body::Frame::data(chunk))).await;
        }

        // Trailers (always parse them, even when if they won't be used to prevent splitting)
        let trailers = self.read_trailers(options).await?;
        if would_have_trailers {
            if let Some(trailers) = trailers {
                let _ = body_tx.send(Ok(http_body::Frame::trailers(trailers))).await;
            }
        }

        Ok(())
    }

    #[inline]
    pub(crate) async fn read_request(
        &mut self,
        options: &Http1Options,
        cached_headers: &std::cell::RefCell<Option<HeaderMap>>,
    ) -> Result<
        Option<(
            Request<Incoming>,
            Option<kanal::AsyncSender<Result<http_body::Frame<bytes::Bytes>, std::io::Error>>>,
            Option<Arc<ContinueSignal>>,
            HeadFacts,
        )>,
        std::io::Error,
    > {
        let (request, body_tx, send_continue_body, facts) = {
            let Some((head, headers)) = self.get_head(options).await? else {
                return Ok(None);
            };
            // Safety: The headers are read only after the request head has been parsed
            let headers = unsafe {
                std::mem::transmute::<
                    &mut [MaybeUninit<httparse::Header<'static>>],
                    &mut [MaybeUninit<httparse::Header<'_>>],
                >(headers)
            };
            let mut req = httparse::Request::new(&mut []);
            let status = req
                .parse_with_uninit_headers(&head, headers)
                .map_err(|e| match e {
                    // Used to signal this would be 431 error than 400
                    httparse::Error::TooManyHeaders => std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "request head too large",
                    ),

                    e => std::io::Error::new(std::io::ErrorKind::InvalidData, e),
                })?;
            if status.is_partial() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "partial request head",
                ));
            }

            let is_100_continue = options.send_continue_response
                && req.headers.iter().any(|h| {
                    h.name.eq_ignore_ascii_case("expect")
                        && h.value.eq_ignore_ascii_case(b"100-continue")
                });
            let send_continue_body = is_100_continue.then(|| Arc::new(ContinueSignal::default()));

            let mut request = Request::new(());
            match req.version {
                Some(0) => *request.version_mut() = http::Version::HTTP_10,
                Some(1) => *request.version_mut() = http::Version::HTTP_11,
                _ => *request.version_mut() = http::Version::HTTP_11,
            };
            if let Some(method) = req.method {
                *request.method_mut() = Method::from_bytes(method.as_bytes())
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
            }
            if let Some(path) = req.path {
                // The head's own bytes, not a copy; parsed as `from_str` does.
                let start = path.as_ptr() as usize - head.as_ptr() as usize;
                *request.uri_mut() = Uri::from_maybe_shared(head.slice(start..start + path.len()))
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
            }
            let mut header_map = cached_headers.borrow_mut().take().unwrap_or_default();
            header_map.clear();
            let additional_capacity = req.headers.len().saturating_sub(header_map.capacity());
            if additional_capacity > 0 {
                header_map.reserve(additional_capacity);
            }
            let mut facts = HeadFacts::default();
            for header in req.headers {
                if header == &httparse::EMPTY_HEADER {
                    // No more headers...
                    break;
                }
                facts.note(header.name, header.value);
                let name = HeaderName::from_bytes(header.name.as_bytes())
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let value_start = header.value.as_ptr() as usize - head.as_ptr() as usize;
                let value_len = header.value.len();
                // Safety: the header value is already validated by httparse
                let value = unsafe {
                    HeaderValue::from_maybe_shared_unchecked(
                        head.slice(value_start..(value_start + value_len)),
                    )
                };
                header_map.append(name, value);
            }
            // A channel for the body only when there is one: a request without a body is
            // most of them, and the channel is an allocation and its drop (edge#10). The
            // same rules as the connection's (`chunked`, `Content-Length`).
            let has_body = facts.chunked || facts.content_length.is_some_and(|len| len > 0);
            *request.headers_mut() = header_map;
            let (body_tx, body_rx) = if has_body {
                let (tx, rx) = kanal::bounded_async(2);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            let request = request.map(|()| {
                Incoming::H1(Http1Body {
                    inner_fut: None,
                    inner: body_rx.map(Arc::new),
                    send_continue_body: send_continue_body.clone(),
                })
            });

            (request, body_tx, send_continue_body, facts)
        };
        Ok(Some((request, body_tx, send_continue_body, facts)))
    }
}

/// What the connection needs to know of a request's head, noted while the head is
/// parsed instead of looked up in its `HeaderMap` afterwards: six lookups, each a hash
/// of the name, per request (iaotle/edge#10). Each value is the first such header's,
/// read as `HeaderMap::get(..).to_str()` reads it, so the outcome is the same. Only the
/// headers that frame the body count each time: they have to agree.
#[derive(Default, Clone, Copy)]
pub(crate) struct HeadFacts {
    /// `Connection` names `close`.
    pub(crate) close: bool,
    /// `Connection` names `keep-alive`.
    pub(crate) keep_alive: bool,
    /// `Content-Length`, when it parses.
    pub(crate) content_length: Option<u64>,
    /// The body's length is not clear, and the request is refused (RFC 9112 6.3): a
    /// `Content-Length` is not a number or differs from the one before it, or
    /// `Transfer-Encoding` is repeated or does not end in `chunked`.
    pub(crate) malformed: bool,
    /// `Transfer-Encoding` ends in `chunked`.
    pub(crate) chunked: bool,
    /// `Trailer` is there and not empty.
    pub(crate) has_trailers: bool,
    /// `TE` names `trailers`.
    pub(crate) write_trailers: bool,
    /// There is an `Upgrade` header.
    pub(crate) upgrade: bool,
    /// Which of the names above have been seen.
    seen: u8,
}

/// A header value as `HeaderValue::to_str` gives it: `None` unless every byte is visible
/// ASCII or a tab.
#[inline]
fn visible(value: &[u8]) -> Option<&str> {
    if value.iter().all(|&b| (32..127).contains(&b) || b == b'\t') {
        std::str::from_utf8(value).ok()
    } else {
        None
    }
}

#[inline]
fn names(value: &[u8], token: &str) -> bool {
    visible(value).is_some_and(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case(token)))
}

impl HeadFacts {
    #[inline]
    fn first(&mut self, bit: u8) -> bool {
        let first = self.seen & bit == 0;
        self.seen |= bit;
        first
    }

    /// Notes one header of the request's head.
    #[inline]
    pub(crate) fn note(&mut self, name: &str, value: &[u8]) {
        match name.len() {
            10 if name.eq_ignore_ascii_case("connection") && self.first(1) => {
                if let Some(v) = visible(value) {
                    for t in v.split(',') {
                        let t = t.trim();
                        self.close |= t.eq_ignore_ascii_case("close");
                        self.keep_alive |= t.eq_ignore_ascii_case("keep-alive");
                    }
                }
            }
            14 if name.eq_ignore_ascii_case("content-length") => {
                // `parse` would take a sign.
                let length = visible(value)
                    .filter(|v| v.as_bytes().first().is_some_and(u8::is_ascii_digit))
                    .and_then(|v| v.parse::<u64>().ok());
                if self.first(2) {
                    self.content_length = length;
                }
                self.malformed |= length.is_none() || length != self.content_length;
            }
            17 if name.eq_ignore_ascii_case("transfer-encoding") => {
                self.chunked = visible(value)
                    .and_then(|v| v.rsplit(',').next())
                    .is_some_and(|last| last.trim().eq_ignore_ascii_case("chunked"));
                let repeated = !self.first(4);
                self.malformed |= repeated || !self.chunked;
            }
            7 if name.eq_ignore_ascii_case("trailer") && self.first(8) => {
                self.has_trailers = visible(value).is_some_and(|s| !s.is_empty());
            }
            7 if name.eq_ignore_ascii_case("upgrade") => self.upgrade = true,
            2 if name.eq_ignore_ascii_case("te") && self.first(16) => {
                self.write_trailers = names(value, "trailers");
            }
            _ => {}
        }
    }
}

#[allow(clippy::type_complexity)]
pub(crate) struct Http1Body {
    // Borrows `inner`, so it is declared (and dropped) first.
    inner_fut: Option<
        Pin<
            Box<
                kanal::ReceiveFuture<
                    'static,
                    Result<http_body::Frame<bytes::Bytes>, std::io::Error>,
                >,
            >,
        >,
    >,
    /// `None` for a request without a body: it ends at once. In an `Arc`, so
    /// the borrow holds when the body moves.
    inner: Option<Arc<AsyncReceiver<Result<http_body::Frame<bytes::Bytes>, std::io::Error>>>>,
    send_continue_body: Option<Arc<ContinueSignal>>,
}

impl Body for Http1Body {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    #[inline]
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        loop {
            if let Some(inner_fut) = &mut this.inner_fut {
                match Pin::new(inner_fut).poll(cx) {
                    Poll::Ready(Ok(Ok(frame))) => {
                        this.inner_fut.take();
                        return Poll::Ready(Some(Ok(frame)));
                    }
                    Poll::Ready(Ok(Err(e))) => {
                        this.inner_fut.take();
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Ready(Err(_)) => {
                        this.inner_fut.take();
                        return Poll::Ready(None);
                    }
                    Poll::Pending => {
                        if let Some(signal) = this.send_continue_body.as_ref() {
                            signal.request();
                        }
                        return Poll::Pending;
                    }
                }
            }

            let Some(inner) = &this.inner else {
                return Poll::Ready(None);
            };
            let fut = inner.recv();
            // SAFETY: the future borrows the receiver inside the `Arc`, which keeps
            // its address when the body moves and is dropped after `inner_fut`.
            let fut = unsafe {
                std::mem::transmute::<
                    kanal::ReceiveFuture<
                        '_,
                        Result<http_body::Frame<bytes::Bytes>, std::io::Error>,
                    >,
                    kanal::ReceiveFuture<
                        'static,
                        Result<http_body::Frame<bytes::Bytes>, std::io::Error>,
                    >,
                >(fut)
            };
            this.inner_fut = Some(Box::pin(fut));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pending_wait_survives_moving_the_body() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let (tx, rx) = kanal::bounded_async(2);
        let mut body = Box::new(Http1Body {
            inner_fut: None,
            inner: Some(Arc::new(rx)),
            send_continue_body: None,
        });
        assert!(Pin::new(&mut *body).poll_frame(&mut cx).is_pending());

        let moved = *body;
        let mut body = Box::new(moved);
        tx.try_send(Ok(http_body::Frame::data(bytes::Bytes::from_static(
            b"data",
        ))))
        .unwrap();
        assert!(Pin::new(&mut *body).poll_frame(&mut cx).is_ready());

        // Park another wait, then move the body and drop it with the wait parked.
        assert!(Pin::new(&mut *body).poll_frame(&mut cx).is_pending());
        let moved = {
            let old = body;
            *old
        };
        drop(Box::new(moved));
    }
}

mod body;
mod iowrap;
mod options;
mod write;
mod writebuf;
mod zerocopy;

pub(crate) use body::Http1Body;
pub use options::*;
pub use zerocopy::*;

#[cfg(unix)]
pub(crate) type RawHandle = std::os::fd::RawFd;
#[cfg(windows)]
pub(crate) type RawHandle = std::os::windows::io::RawHandle;

use std::{cell::RefCell, mem::MaybeUninit, rc::Rc};

use bytes::{Buf, Bytes, BytesMut};
use http::{header, HeaderValue, Request, Response, Version};
use http_body::Body;
use http_body_util::Empty;
use memchr::memchr3_iter;
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

use crate::{
    h1::{
        iowrap::{io_join, io_wrap, IoWrapRead, IoWrapWrite},
        writebuf::WriteBuf,
    },
    EarlyHints, HttpProtocol, Incoming, Upgrade, Upgraded,
};

const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";
const WRITE_BUF_BATCH_THRESHOLD: usize = 16384;

/// An HTTP/1.x connection handler.
///
/// `Http1` wraps an async I/O stream (`Io`) and provides a complete
/// HTTP/1.0 and HTTP/1.1 server implementation, including:
///
/// - Request head parsing (via [`httparse`])
/// - Streaming request bodies (content-length and chunked transfer-encoding)
/// - Chunked response encoding and trailer support
/// - `100 Continue` and `103 Early Hints` interim responses
/// - HTTP connection upgrades (e.g. WebSocket)
/// - Optional zero-copy response sending on Linux or FreeBSD (see `Http1::zerocopy`)
/// - Keep-alive connection reuse
/// - Graceful shutdown via a [`CancellationToken`]
///
/// # Construction
///
/// ```rust,ignore
/// let http1 = Http1::new(tcp_stream, Http1Options::default());
/// ```
///
/// # Serving requests
///
/// Use the [`HttpProtocol`] trait methods ([`handle`](HttpProtocol::handle) /
/// [`handle_with_error_fn`](HttpProtocol::handle_with_error_fn)) to drive the
/// connection to completion:
///
/// ```rust,ignore
/// http1.handle(|req| async move {
///     Ok::<_, Infallible>(Response::new(Full::new(Bytes::from("Hello!"))))
/// }).await?;
/// ```
pub struct Http1<Io> {
    read: RefCell<Http1Read<Io>>,
    write: RefCell<Http1Write<Io>>,

    cached_headers: RefCell<Option<http::HeaderMap>>,
    cancel_token: Option<CancellationToken>,
    options: options::Http1Options,
}

struct Http1Read<Io> {
    io: IoWrapRead<Io>,
    parsed_headers: Box<[MaybeUninit<httparse::Header<'static>>]>,
    read_buf: BytesMut,
    connection_idle: bool,
}

struct Http1Write<Io> {
    io: IoWrapWrite<Io>,
    response_head_buf: Vec<u8>,
    write_buf: WriteBuf,
}

unsafe impl<Io: Send> Send for Http1<Io> {}
unsafe impl<Io: Sync> Sync for Http1<Io> {}

#[cfg(all(
    any(target_os = "linux", target_os = "freebsd"),
    feature = "h1-zerocopy"
))]
impl<Io> Http1<Io>
where
    for<'a> Io: tokio::io::AsyncRead
        + tokio::io::AsyncWrite
        + zincio::io::AsInnerRawHandle<'a>
        + Unpin
        + 'static,
{
    /// Converts this `Http1` into an [`Http1Zerocopy`] that uses emulated
    /// sendfile (Linux only) to send response bodies without copying data
    /// through user space.
    ///
    /// The response body must have a `ZerocopyResponse` extension installed
    /// (via [`install_zerocopy`]) containing the file descriptor to send from.
    /// Responses without that extension are sent normally.
    ///
    /// Only available on Linux and FreeBSD, and only when `Io`
    /// implements [`zincio::io::AsInnerRawHandle`].
    #[inline]
    pub fn zerocopy(self) -> Http1Zerocopy<Io> {
        Http1Zerocopy {
            inner: self,
            sender: Sendfile,
        }
    }
}

#[cfg(all(
    any(target_os = "linux", target_os = "freebsd"),
    feature = "h1-zerocopy"
))]
impl<Io> Http1<Io>
where
    Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + ZerocopyWrite + Unpin + 'static,
{
    /// Converts this `Http1` into an [`Http1Zerocopy`] that has the stream
    /// send zero-copy response bodies itself ([`ZerocopyWrite`]), for streams
    /// that need more than a plain sendfile, such as kernel TLS.
    ///
    /// Responses without a zero-copy hint are sent normally.
    #[inline]
    pub fn zerocopy_by_io(self) -> Http1Zerocopy<Io, ByIo> {
        Http1Zerocopy {
            inner: self,
            sender: ByIo,
        }
    }
}

impl<Io> Http1<Io>
where
    Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static,
{
    /// Creates a new `Http1` connection handler wrapping the given I/O stream.
    ///
    /// The `options` value controls limits, timeouts, and optional features;
    /// see [`Http1Options`] for details.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let http1 = Http1::new(tcp_stream, Http1Options::default());
    /// ```
    #[inline]
    pub fn new(io: Io, options: options::Http1Options) -> Self {
        let read_buf = BytesMut::with_capacity(options.max_header_size);
        let parsed_headers: Box<[MaybeUninit<httparse::Header<'static>>]> =
            Box::new_uninit_slice(options.max_header_count);
        let (r, w) = io_wrap(io);
        Self {
            options,
            cancel_token: None,
            cached_headers: RefCell::new(None),
            read: RefCell::new(Http1Read {
                io: r,
                parsed_headers,
                read_buf,
                connection_idle: false,
            }),
            write: RefCell::new(Http1Write {
                io: w,
                response_head_buf: Vec::with_capacity(1024),
                write_buf: WriteBuf::new(),
            }),
        }
    }

    /// Attaches a [`CancellationToken`] for graceful shutdown.
    ///
    /// After the current in-flight request has been fully handled and its
    /// response written, the connection loop checks whether the token has been
    /// cancelled. If it has, the loop exits cleanly instead of waiting for the
    /// next request.
    ///
    /// This allows the server to drain active connections without abruptly
    /// closing them mid-response.
    #[inline]
    pub fn graceful_shutdown_token(mut self, token: CancellationToken) -> Self {
        self.cancel_token = Some(token);
        self
    }

    #[allow(clippy::await_holding_refcell_ref)]
    #[inline]
    pub(crate) async fn handle_with_error_fn_and_zerocopy<
        F,
        Fut,
        ResB,
        ResBE,
        ResE,
        EF,
        EFut,
        EResB,
        EResBE,
        EResE,
        Z,
    >(
        mut self,
        request_fn: F,
        error_fn: EF,
        mut zerocopy: Z,
    ) -> Result<(), std::io::Error>
    where
        F: Fn(Request<Incoming>) -> Fut + 'static,
        Fut: std::future::Future<Output = Result<Response<ResB>, ResE>> + 'static,
        ResB: Body<Data = bytes::Bytes, Error = ResBE> + Unpin + 'static,
        ResE: std::error::Error + 'static,
        ResBE: std::error::Error + 'static,
        EF: FnOnce(http::StatusCode) -> EFut,
        EFut: std::future::Future<Output = Result<Response<EResB>, EResE>>,
        EResB: Body<Data = bytes::Bytes, Error = EResBE> + Unpin + 'static,
        EResE: std::error::Error + 'static,
        EResBE: std::error::Error + 'static,
        Z: ZerocopySend<Io>,
    {
        let mut keep_alive = true;
        // For the whole connection, instead of a new timer and a new wait on the token
        // for each request (a heap push and a cancel, a waiter registered and removed
        // under the token's lock, iaotle/edge#10): the token's wait, and a timer that
        // is moved on to each request's deadline only when it fires before it.
        let mut cancelled = self
            .cancel_token
            .clone()
            .map(|token| Box::pin(token.cancelled_owned()));
        let mut header_timer: Option<std::pin::Pin<Box<zincio::time::Sleep>>> = None;

        while keep_alive {
            let deadline = self
                .options
                .header_read_timeout
                .map(|timeout| std::time::Instant::now() + timeout);
            let timer = match (deadline, &mut header_timer) {
                (None, _) => None,
                (Some(_), Some(timer)) => Some(timer),
                (Some(deadline), slot @ None) => {
                    Some(slot.insert(Box::pin(zincio::time::sleep_until(deadline))))
                }
            };
            // As `timeout(header_read_timeout, token.run_until_cancelled(read_request()))`
            // did, but the head first: a head that has come is served even when the token
            // was cancelled meanwhile (it was dropped unanswered), and a wake-up by the
            // head costs no look at the token, which takes its lock. Then the token, then
            // the time; without a timeout, the head alone.
            let outcome: Result<Option<_>, ()> = {
                let read = self
                    .read
                    .get_mut()
                    .read_request(&self.options, &self.cached_headers);
                let mut read = std::pin::pin!(read);
                match (timer, deadline) {
                    (Some(timer), Some(deadline)) => {
                        std::future::poll_fn(|cx| {
                            use std::future::Future as _;
                            if let std::task::Poll::Ready(read) = read.as_mut().poll(cx) {
                                return std::task::Poll::Ready(Ok(Some(read)));
                            }
                            if let Some(cancelled) = cancelled.as_mut() {
                                if cancelled.as_mut().poll(cx).is_ready() {
                                    return std::task::Poll::Ready(Ok(None));
                                }
                            }
                            if timer.as_mut().poll(cx).is_ready() {
                                if std::time::Instant::now() >= deadline {
                                    return std::task::Poll::Ready(Err(()));
                                }
                                // An earlier request's deadline: on to this one's. Due
                                // within the timer's resolution, it is due now, as a new
                                // timeout's sleep would be.
                                timer.as_mut().reset(deadline);
                                if timer.as_mut().poll(cx).is_ready() {
                                    return std::task::Poll::Ready(Err(()));
                                }
                            }
                            std::task::Poll::Pending
                        })
                        .await
                    }
                    _ => Ok(Some(read.await)),
                }
            };
            let (mut request, body_tx, send_continue_body, facts) = match outcome {
                Ok(Some(Ok(Some(d)))) => d,
                Ok(Some(Ok(None))) => {
                    return Ok(());
                }
                Ok(Some(Err(e)))
                    if self.read.get_mut().connection_idle
                        && matches!(
                            e.kind(),
                            std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                                | std::io::ErrorKind::UnexpectedEof
                        ) =>
                {
                    // HTTP/1.x abruptly closed when idle
                    return Ok(());
                }
                Ok(Some(Err(e))) => {
                    let status_code = if e.kind() == std::io::ErrorKind::InvalidData
                        && e.to_string().contains("request head too large")
                    {
                        http::StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE
                    } else {
                        http::StatusCode::BAD_REQUEST
                    };
                    if let Ok(mut response) = error_fn(status_code).await {
                        response
                            .headers_mut()
                            .insert(header::CONNECTION, HeaderValue::from_static("close"));

                        let _ = self
                            .write
                            .get_mut()
                            .write_response(
                                response,
                                Version::HTTP_11,
                                false,
                                false,
                                &mut zerocopy,
                                &self.options,
                                &self.cached_headers,
                            )
                            .await;
                    }
                    return Err(e);
                }
                Ok(None) => {
                    // Graceful shutdown
                    return Ok(());
                }
                Err(_) if self.read.get_mut().connection_idle => {
                    // Idle connection
                    return Ok(());
                }
                Err(_) => {
                    // Timeout error
                    if let Ok(mut response) = error_fn(http::StatusCode::REQUEST_TIMEOUT).await {
                        response
                            .headers_mut()
                            .insert(header::CONNECTION, HeaderValue::from_static("close"));

                        let _ = self
                            .write
                            .get_mut()
                            .write_response(
                                response,
                                Version::HTTP_11,
                                false,
                                false,
                                &mut zerocopy,
                                &self.options,
                                &self.cached_headers,
                            )
                            .await;
                    }
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "header read timeout",
                    ));
                }
            };

            // The request's Connection, Content-Length, Transfer-Encoding, Trailer, TE and
            // Upgrade, as noted while its head was parsed (edge#10).
            keep_alive =
                !facts.close && (facts.keep_alive || request.version() == http::Version::HTTP_11);

            let version = request.version();
            let is_head = request.method() == http::Method::HEAD; // Used to inhibit body sending (to keep HTTP protocol compliance)
            let is_100_continue = send_continue_body.is_some();

            if facts.malformed {
                // RFC 9112 would lead to rejection of malformed Content-Length and Transfer-Encoding
                if let Ok(mut response) = error_fn(http::StatusCode::BAD_REQUEST).await {
                    response
                        .headers_mut()
                        .insert(header::CONNECTION, HeaderValue::from_static("close"));

                    let _ = self
                        .write
                        .get_mut()
                        .write_response(
                            response,
                            Version::HTTP_11,
                            false,
                            false,
                            &mut zerocopy,
                            &self.options,
                            &self.cached_headers,
                        )
                        .await;
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "malformed content length or transfer encoding",
                ));
            }
            let content_length = facts.content_length.unwrap_or(0);
            let chunked = facts.chunked;
            if chunked {
                if content_length != 0 {
                    // CL/TE ambiguity (although Content-Length: 0 with Transfer-Encoding is tolerated
                    // for some old buggy HTTP/1.x clients)
                    if let Ok(mut response) = error_fn(http::StatusCode::BAD_REQUEST).await {
                        response
                            .headers_mut()
                            .insert(header::CONNECTION, HeaderValue::from_static("close"));

                        let _ = self
                            .write
                            .get_mut()
                            .write_response(
                                response,
                                Version::HTTP_11,
                                false,
                                false,
                                &mut zerocopy,
                                &self.options,
                                &self.cached_headers,
                            )
                            .await;
                    }
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "CL/TE ambiguity",
                    ));
                }
                request.headers_mut().remove(header::CONTENT_LENGTH); // prevent ambiguity from being passed on into server
            }
            let has_trailers = facts.has_trailers;
            let write_trailers = facts.write_trailers;

            // Install HTTP upgrade, for a request that asks for one (RFC 9110 7.8: a server
            // switches only to a protocol the request's Upgrade header names). Most do not,
            // and the channel, its two Arcs and the extension are four allocations (edge#10).
            let upgrade = facts.upgrade.then(|| {
                let (upgrade_tx, upgrade_rx) = oneshot::async_channel();
                let upgrade = Upgrade::new(upgrade_rx);
                let upgraded = std::sync::Arc::clone(&upgrade.upgraded);
                request.extensions_mut().insert(upgrade);
                (upgrade_tx, upgraded)
            });

            // Most requests have no body, no 100-continue and no early hints: then the
            // handler's future is awaited alone, without the selects that read the body
            // and send hints beside it (edge#10).
            let handler_alone = body_tx.is_none()
                && send_continue_body.is_none()
                && !self.options.enable_early_hints;

            let continue_sent = RefCell::new(false);

            // Had to wrap it in scope because of the body read stack-allocated and pinned future...
            let was_upgraded = {
                let mut read_self = self.read.borrow_mut();
                let read_body_fut_unpin = async {
                    let Some(body_tx) = body_tx else {
                        return Ok(());
                    };
                    if chunked {
                        read_self
                            .read_chunked_body_fn(
                                body_tx,
                                has_trailers,
                                &send_continue_body,
                                &continue_sent,
                                &self.options,
                            )
                            .await
                    } else {
                        read_self
                            .read_body_fn(
                                body_tx,
                                content_length,
                                &send_continue_body,
                                &continue_sent,
                            )
                            .await
                    }
                };
                let read_body_fut = std::pin::pin!(read_body_fut_unpin);

                // 103 Early Hints
                let early_hints_rx = if self.options.enable_early_hints {
                    let (early_hints, early_hints_rx) = EarlyHints::new_lazy();
                    request.extensions_mut().insert(early_hints);
                    Some(early_hints_rx)
                } else {
                    None
                };

                let (mut response, read_body_fut) = if handler_alone {
                    let response = request_fn(request)
                        .await
                        .map_err(|e| std::io::Error::other(e.to_string()))?;
                    (response, None)
                } else {
                    let mut write_self = self.write.borrow_mut();
                    let body_obtained = Rc::new(RefCell::new(false));

                    let mut continue_really_sent = *continue_sent.borrow();
                    let interim_res_fut = async {
                        let mut early_hints_rx = early_hints_rx;
                        while let Some(message) = std::future::poll_fn(|cx| {
                            if *continue_sent.borrow() && !continue_really_sent {
                                continue_really_sent = true;
                                return std::task::Poll::Ready(Some(
                                    futures_util::future::Either::Left(()),
                                ));
                            }
                            if let Some(early_hints_rxi) = &mut early_hints_rx {
                                match early_hints_rxi.poll_recv(cx) {
                                    std::task::Poll::Ready(None) => {
                                        // No more early hints
                                        early_hints_rx = None;
                                    }
                                    std::task::Poll::Pending => {}
                                    std::task::Poll::Ready(Some(v)) => {
                                        return std::task::Poll::Ready(Some(
                                            futures_util::future::Either::Right(v),
                                        ))
                                    }
                                }
                            }
                            if *body_obtained.borrow() {
                                // No early hints nor obtained body anymore...
                                return std::task::Poll::Ready(None);
                            }
                            std::task::Poll::Pending
                        })
                        .await
                        {
                            match message {
                                futures_util::future::Either::Left(()) => {
                                    let _ = write_self.write_100_continue(version).await;
                                }
                                futures_util::future::Either::Right((headers, sender)) => {
                                    let _ = sender
                                        .into_inner()
                                        .send(write_self.write_early_hints(version, headers).await);
                                }
                            }
                        }
                    };
                    let interim_fut_pin = std::pin::pin!(interim_res_fut);

                    let (response, interim_fut, read_body_fut) = {
                        let request_fut = request_fn(request);
                        let request_fut_pin = std::pin::pin!(request_fut);

                        let select_read_body_either =
                            futures_util::future::select(request_fut_pin, interim_fut_pin);
                        let select_either =
                            futures_util::future::select(read_body_fut, select_read_body_either)
                                .await;

                        match select_either {
                            futures_util::future::Either::Left((result, request_fut)) => {
                                result?;
                                match request_fut.await {
                                    futures_util::future::Either::Left((response, interim_fut)) => {
                                        (response, Some(interim_fut), None)
                                    }
                                    futures_util::future::Either::Right((_, request_fut)) => {
                                        (request_fut.await, None, None)
                                    }
                                }
                            }
                            futures_util::future::Either::Right((response, read_body_fut)) => {
                                match response {
                                    futures_util::future::Either::Left((response, interim_fut)) => {
                                        (response, Some(interim_fut), Some(read_body_fut))
                                    }
                                    futures_util::future::Either::Right((_, request_fut)) => {
                                        (request_fut.await, None, Some(read_body_fut))
                                    }
                                }
                            }
                        }
                    };

                    let response = response.map_err(|e| std::io::Error::other(e.to_string()))?;

                    *body_obtained.borrow_mut() = true;
                    {
                        let mut continue_sent = continue_sent.borrow_mut();
                        if is_100_continue
                            && !*continue_sent
                            && !response.status().is_client_error()
                            && !response.status().is_server_error()
                        {
                            *continue_sent = true; // Send response-triggered 100 Continue
                        }
                    }
                    // Drain away provisional headers
                    if let Some(fut) = interim_fut {
                        fut.await;
                    }

                    (response, read_body_fut)
                };

                // One lookup of the response's Connection for both questions below (edge#10).
                let response_connection = response.headers().get(header::CONNECTION);
                let has_connection = response_connection.is_some();
                if keep_alive
                    && response_connection
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|s| {
                            s.split(",").any(|t| t.trim().eq_ignore_ascii_case("close"))
                        })
                {
                    // Keep-alive deliberately disabled
                    keep_alive = false;
                }

                if self.cancel_token.as_ref().is_some_and(|t| t.is_cancelled()) {
                    // Graceful shutdown: this is the last response, and it has to say so,
                    // or the client loses the request it sends next (RFC 9112 Section 9.6)
                    keep_alive = false;
                }

                let mut was_upgraded = false;
                if upgrade.as_ref().is_some_and(|(_, upgraded)| {
                    upgraded.load(std::sync::atomic::Ordering::Relaxed)
                }) {
                    was_upgraded = true;
                    response
                        .headers_mut()
                        .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
                } else if keep_alive {
                    if version == Version::HTTP_10 || has_connection {
                        response
                            .headers_mut()
                            .insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
                    }
                } else if version == Version::HTTP_11 || has_connection {
                    response
                        .headers_mut()
                        .insert(header::CONNECTION, HeaderValue::from_static("close"));
                }

                {
                    let mut write_self = self.write.borrow_mut();
                    let res_write_fut = write_self.write_response(
                        response,
                        version,
                        write_trailers,
                        is_head,
                        &mut zerocopy,
                        &self.options,
                        &self.cached_headers,
                    );
                    if let Some(read_body_fut) = read_body_fut {
                        let res_write_fut_pin = std::pin::pin!(res_write_fut);
                        let (written, drained) =
                            futures_util::future::join(res_write_fut_pin, read_body_fut).await;
                        written?;
                        // A body that broke off leaves no telling where the next request
                        // starts: the connection ends here.
                        drained?;
                    } else {
                        res_write_fut.await?;
                    }
                }

                was_upgraded
            };

            if let (true, Some((upgrade_tx, _))) = (was_upgraded, upgrade) {
                // HTTP upgrade
                let (read, write) = (self.read.into_inner(), self.write.into_inner());
                let frozen_buf = read.read_buf.freeze();
                let io = io_join(read.io, write.io);
                let _ = upgrade_tx.send(Upgraded::new(
                    io,
                    if frozen_buf.is_empty() {
                        None
                    } else {
                        Some(frozen_buf)
                    },
                ));
                return Ok(());
            }

            if self.cancel_token.as_ref().is_some_and(|t| t.is_cancelled()) {
                // Graceful shutdown requested, break out of loop
                break;
            }

            self.read.get_mut().connection_idle = true;
        }
        Ok(())
    }
}

impl<Io> Http1Write<Io>
where
    Io: tokio::io::AsyncWrite + Unpin + 'static,
{
    #[inline]
    fn get_date_header_value(&mut self) -> HeaderValue {
        crate::date::with_thread_date(std::time::SystemTime::now(), |date| {
            date.cloned()
                .unwrap_or_else(|| HeaderValue::from_static(""))
        })
    }
}

impl<Io> Http1Read<Io>
where
    Io: tokio::io::AsyncRead + Unpin + 'static,
{
    #[inline]
    async fn fill_buf(&mut self) -> Result<usize, std::io::Error> {
        if self.read_buf.capacity() - self.read_buf.len() < 1024 {
            self.read_buf.reserve(1024);
        }
        let spare_capacity = self.read_buf.spare_capacity_mut();
        // Safety: The buffer is are read only after the request head has been parsed
        let n = self
            .io
            .read(unsafe {
                &mut *std::ptr::slice_from_raw_parts_mut(
                    spare_capacity.as_mut_ptr() as *mut u8,
                    spare_capacity.len(),
                )
            })
            .await?;
        if n == 0 {
            return Ok(0);
        }
        unsafe { self.read_buf.set_len(self.read_buf.len() + n) };
        Ok(n)
    }

    #[inline]
    async fn get_head(
        &mut self,
        options: &Http1Options,
    ) -> Result<Option<(Bytes, &mut [MaybeUninit<httparse::Header<'static>>])>, std::io::Error>
    {
        let mut request_line_read = false;
        let mut bytes_read: usize = 0;
        let mut whitespace_trimmed = None;
        let mut just_started = true;
        while bytes_read < options.max_header_size {
            let old_bytes_read = bytes_read;
            let begin_search = old_bytes_read.saturating_sub(3);

            let have_to_read_buf = !just_started || self.read_buf.is_empty();
            just_started = false;
            if have_to_read_buf {
                let n = self.fill_buf().await?;
                if n == 0 {
                    if whitespace_trimmed.is_none() {
                        return Ok(None);
                    }
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF",
                    ));
                } else {
                    self.connection_idle = false;
                }
                bytes_read = (old_bytes_read + n).min(options.max_header_size);
            } else {
                bytes_read = (old_bytes_read + self.read_buf.len()).min(options.max_header_size)
            }

            if whitespace_trimmed.is_none() {
                whitespace_trimmed = self.read_buf[old_bytes_read..bytes_read]
                    .iter()
                    .position(|b| !b.is_ascii_whitespace());
            }

            if let Some(whitespace_trimmed) = whitespace_trimmed {
                // Validate first line (request line) before checking for header/body separator
                if !request_line_read {
                    let memchr = memchr3_iter(
                        b' ',
                        b'\r',
                        b'\n',
                        &self.read_buf[whitespace_trimmed..bytes_read],
                    );
                    let mut spaces = 0;
                    for separator_index in memchr {
                        if self.read_buf[whitespace_trimmed + separator_index] == b' ' {
                            if spaces >= 2 {
                                return Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidInput,
                                    "bad request first line",
                                ));
                            }
                            spaces += 1;
                        } else if spaces == 2 {
                            request_line_read = true;
                            break;
                        } else {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidInput,
                                "bad request first line",
                            ));
                        }
                    }
                }

                if request_line_read {
                    let begin_search = begin_search.max(whitespace_trimmed);
                    if let Some((separator_index, separator_len)) =
                        search_header_body_separator(&self.read_buf[begin_search..bytes_read])
                    {
                        let to_parse_length =
                            begin_search + separator_index + separator_len - whitespace_trimmed;
                        self.read_buf.advance(whitespace_trimmed);
                        let head = self.read_buf.split_to(to_parse_length);
                        return Ok(Some((head.freeze(), &mut self.parsed_headers)));
                    }
                }
            }
        }
        // Answered with 431, as a head with too many fields (`handle_with_error_fn`).
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "request head too large",
        ))
    }
}

impl<Io> HttpProtocol for Http1<Io>
where
    Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static,
{
    #[inline]
    fn handle_with_error_fn<F, Fut, ResB, ResBE, ResE, EF, EFut, EResB, EResBE, EResE>(
        self,
        request_fn: F,
        error_fn: EF,
    ) -> impl std::future::Future<Output = Result<(), std::io::Error>>
    where
        F: Fn(Request<Incoming>) -> Fut + 'static,
        Fut: std::future::Future<Output = Result<Response<ResB>, ResE>> + 'static,
        ResB: Body<Data = bytes::Bytes, Error = ResBE> + Unpin + 'static,
        ResE: std::error::Error + 'static,
        ResBE: std::error::Error + 'static,
        EF: FnOnce(http::StatusCode) -> EFut,
        EFut: std::future::Future<Output = Result<Response<EResB>, EResE>>,
        EResB: Body<Data = bytes::Bytes, Error = EResBE> + Unpin + 'static,
        EResE: std::error::Error + 'static,
        EResBE: std::error::Error + 'static,
    {
        self.handle_with_error_fn_and_zerocopy(request_fn, error_fn, NoZerocopy)
    }

    #[inline]
    fn handle<F, Fut, ResB, ResBE, ResE>(
        self,
        request_fn: F,
    ) -> impl std::future::Future<Output = Result<(), std::io::Error>>
    where
        F: Fn(Request<Incoming>) -> Fut + 'static,
        Fut: std::future::Future<Output = Result<Response<ResB>, ResE>> + 'static,
        ResB: Body<Data = bytes::Bytes, Error = ResBE> + Unpin + 'static,
        ResE: std::error::Error + 'static,
        ResBE: std::error::Error + 'static,
    {
        self.handle_with_error_fn(request_fn, |status_code| async move {
            Response::builder().status(status_code).body(Empty::new())
        })
    }
}

/// Searches for the header/body separator in a given slice.
/// Returns the index of the separator and the length of the separator.
#[inline]
fn search_header_body_separator(slice: &[u8]) -> Option<(usize, usize)> {
    if slice.len() < 2 {
        // Slice too short
        return None;
    }
    // From line end to line end instead of byte by byte: either
    // separator holds a `\n`, at its second byte (`\r\n\r\n`) or its first (`\n\n`),
    // so the first match is found at the first line end that has one.
    for j in memchr::memchr_iter(b'\n', slice) {
        if j > 0 && slice[j - 1] == b'\r' && slice.get(j + 1..j + 3) == Some(&b"\r\n"[..]) {
            return Some((j - 1, 4));
        }
        if slice.get(j + 1) == Some(&b'\n') {
            return Some((j, 2));
        }
    }
    None
}

/// Writes the chunk size to the given buffer in hexadecimal format, followed by `\r\n`.
#[inline]
fn write_chunk_size(dst: &mut [u8; 18], len: usize) -> &[u8] {
    let mut n = len;
    let mut pos = dst.len() - 2;
    loop {
        pos -= 1;
        dst[pos] = HEX_DIGITS[n & 0xF];
        n >>= 4;
        if n == 0 {
            break;
        }
    }
    dst[dst.len() - 2] = b'\r';
    dst[dst.len() - 1] = b'\n';
    &dst[pos..]
}

#[cfg(test)]
mod separator_tests {
    /// The byte-by-byte search the one above replaced.
    fn bytewise(slice: &[u8]) -> Option<(usize, usize)> {
        if slice.len() < 2 {
            return None;
        }
        for (i, b) in slice.iter().copied().enumerate() {
            if b == b'\r' {
                if slice[i + 1..].chunks(3).next() == Some(&b"\n\r\n"[..]) {
                    return Some((i, 4));
                }
            } else if b == b'\n' && slice.get(i + 1) == Some(&b'\n') {
                return Some((i, 2));
            }
        }
        None
    }

    /// Every string of up to nine bytes from `\r`, `\n` and `a`.
    #[test]
    fn finds_what_the_bytewise_search_found() {
        let alphabet = *b"\r\na";
        for len in 0..=9u32 {
            for mut n in 0..3usize.pow(len) {
                let mut s = Vec::new();
                for _ in 0..len {
                    s.push(alphabet[n % 3]);
                    n /= 3;
                }
                assert_eq!(
                    super::search_header_body_separator(&s),
                    bytewise(&s),
                    "{s:?}"
                );
            }
        }
    }
}

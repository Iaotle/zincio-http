use super::*;
use smallvec::SmallVec;

/// How fast the budget for streams reset before acceptance refills.
const PENDING_ACCEPT_RESETS_PER_SECOND: f64 = 50.0;

/// Credit is given back in steps of an eighth of a window, and of this at most.
const CREDIT_STEP: usize = 128 << 10;
/// More DATA than this waiting for a handler: it gets a turn before the next read.
const BEHIND: usize = 64 << 10;

impl<Io> Connection<Io>
where
    Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    /// A HEADERS frame: the start of a request field block, a trailer
    /// section, or a protocol violation.
    #[inline]
    pub(crate) fn handle_headers_frame(
        &mut self,
        stream_id: u32,
        end_stream: bool,
        end_headers: bool,
        block: &[u8],
    ) {
        // During graceful shutdown, the peer must not open streams beyond
        // the id advertised in GOAWAY (RFC 9113 Section 6.8).
        if self.graceful && stream_id > self.graceful_last_stream {
            self.refuse_after_goaway(stream_id, end_headers, block);
            return;
        }
        let (start_new, remote_ended) = match self.streams.get_mut(&stream_id) {
            None => (true, false),
            Some(entry) => {
                if entry.remote_ended {
                    (false, true)
                } else {
                    entry.pending_end_stream = end_stream;
                    entry.extend_block(block);
                    if end_headers {
                        entry.continuation_frames = 0;
                        self.complete_blocks.push_back(stream_id);
                    }
                    (false, false)
                }
            }
        };
        if remote_ended {
            self.stream_error(stream_id, Reason::StreamClosed);
            self.discard_block(stream_id, end_headers, block);
        } else if start_new {
            self.open_request_stream(stream_id, end_stream, end_headers, block);
        } else if !end_headers {
            // The request field block stays open: count this frame towards
            // the CONTINUATION-flood budget.
            self.check_continuation_flood(stream_id);
        }
    }

    /// Refuses a stream above the one our GOAWAY named. The peer may have opened
    /// it before the GOAWAY reached it, and the frames that follow on it must not
    /// be taken for frames on an idle stream, which would end the connection for
    /// the streams still in flight (RFC 9113 Section 6.8).
    fn refuse_after_goaway(&mut self, stream_id: u32, end_headers: bool, block: &[u8]) {
        // The first HEADERS only: these may be the trailers of a refused request.
        if !self.closed_streams.contains(&stream_id) {
            self.mark_closed(stream_id);
            self.writer
                .write_reset(&mut self.out, stream_id, Reason::RefusedStream.code());
        }
        self.discard_block(stream_id, end_headers, block);
    }

    /// A CONTINUATION fragment of the open field block.
    #[inline]
    pub(crate) fn handle_continuation(&mut self, stream_id: u32, end_headers: bool, block: &[u8]) {
        if self
            .discarded_block
            .as_ref()
            .is_some_and(|discarded| discarded.stream_id == stream_id)
        {
            self.discard_block(stream_id, end_headers, block);
            return;
        }
        let Some(entry) = self.streams.get_mut(&stream_id) else {
            // The codec already rejects stray CONTINUATION frames;
            // this guard keeps the module safe on its own.
            self.goaway(Reason::ProtocolError, b"continuation on unknown stream");
            return;
        };
        entry.extend_block(block);
        if end_headers {
            entry.continuation_frames = 0;
            if let Some(cancel) = entry.header_timeout_cancel.take() {
                cancel.cancel();
            }
            self.complete_blocks.push_back(stream_id);
        } else {
            self.check_continuation_flood(stream_id);
        }
    }

    /// Takes a fragment of a field block nobody wants and, once the block is
    /// complete, decodes it: the HPACK table belongs to the connection, so it has
    /// to follow every block the peer sends (RFC 9113 Section 4.3).
    fn discard_block(&mut self, stream_id: u32, end_headers: bool, block: &[u8]) {
        let mut discarded = self.discarded_block.take().unwrap_or(DiscardedBlock {
            stream_id,
            block: Vec::new(),
            frames: 0,
        });
        discarded.block.extend_from_slice(block);
        discarded.frames += 1;
        if end_headers {
            match self.request_decoder.decode(&discarded.block, &mut 0) {
                Ok(_) | Err(HpackError::HeaderListTooLarge) => {}
                Err(_) => self.goaway(Reason::CompressionError, b"hpack decode error"),
            }
        } else if discarded.frames > self.max_continuation_frames {
            // CONTINUATION flood (CVE-2024-27919). There is no stream left to
            // reset, and without the block the table is lost.
            self.goaway(Reason::EnhanceYourCalm, b"too many continuation frames");
        } else {
            self.discarded_block = Some(discarded);
        }
    }

    /// Enforces the CONTINUATION-flood limit (CVE-2024-27919) for a stream
    /// whose field block is still open.
    #[inline]
    pub(crate) fn check_continuation_flood(&mut self, stream_id: u32) {
        let over_limit = match self.streams.get_mut(&stream_id) {
            Some(entry) => {
                entry.continuation_frames += 1;
                entry.continuation_frames > self.max_continuation_frames
            }
            None => return,
        };
        if over_limit {
            if self.decoder.block_stream() == Some(stream_id) {
                self.decoder.clear_block();
            }
            self.stream_error(stream_id, Reason::ProtocolError);
        }
    }

    /// A HEADERS block arrived on a stream with no entry: validate and
    /// open it (RFC 9113 Sections 5.1.1 and 6.2).
    #[inline]
    pub(crate) fn open_request_stream(
        &mut self,
        stream_id: u32,
        end_stream: bool,
        end_headers: bool,
        block: &[u8],
    ) {
        if stream_id == 0 || stream_id.is_multiple_of(2) {
            self.goaway(Reason::ProtocolError, b"headers on invalid stream");
            return;
        }
        if self.closed_early.contains(&stream_id) {
            // Trailers of a request that was answered or reset before it ended:
            // no new stream, and nobody is left to read them.
            if end_stream {
                self.closed_early.remove(&stream_id);
            }
            self.discard_block(stream_id, end_headers, block);
            return;
        }
        if stream_id <= self.highest_stream_id {
            // Stream ids must increase (RFC 9113 Section 5.1.1):
            // connection error PROTOCOL_ERROR.
            self.goaway(Reason::ProtocolError, b"non-increasing stream id");
            return;
        }
        self.highest_stream_id = stream_id;
        if self.streams.len() as u32 >= self.opts.max_concurrent_streams {
            self.mark_closed(stream_id);
            if !end_stream {
                self.closed_early.insert(stream_id);
            }
            self.report_stream_error(
                stream_id,
                format!(
                    "RefusedStream ({:#x}): max concurrent streams exceeded",
                    Reason::RefusedStream.code()
                ),
            );
            self.writer
                .write_reset(&mut self.out, stream_id, Reason::RefusedStream.code());
            self.discard_block(stream_id, end_headers, block);
            return;
        }
        // The message channel would only ever hold a few messages
        // (headers, a handful of body chunks, trailers, close)
        // because every send wakes the drive loop, which drains it.
        let (reset_tx, reset_rx) = kanal::bounded_async(1);
        let (msg_tx, msg_rx) = kanal::bounded_async(8);

        let timeout_fut = if let Some(timeout) = self.header_read_timeout {
            (!end_headers && !end_stream).then(|| HeaderTimeoutFut::new(stream_id, timeout))
        } else {
            None
        };
        let timeout_cancel = if let Some(timeout_fut) = timeout_fut {
            let cancel = timeout_fut.get_cancel_token();
            self.stream_header_timeouts.push(timeout_fut);
            Some(cancel)
        } else {
            None
        };

        let mut entry = StreamEntry::new(reset_tx, msg_rx, timeout_cancel);
        entry.send_window = self.peer.initial_window_size as i64;
        entry.recv_window = self.recv_stream_window;
        entry.msg_tx = Some(msg_tx);
        entry.reset_rx = Some(reset_rx);
        // A request that ended with HEADERS has no body channel.
        if !end_stream {
            let released = self.released.as_ref().expect("released credit");
            let (body_tx, body_rx) = body_queue(stream_id, Arc::clone(released));
            entry.body_tx = Some(body_tx);
            entry.body_rx = Some(body_rx);
            self.receive_changed = true;
        }
        entry.wake_tx = Some(self.wake_tx.as_ref().expect("wake sender").clone());
        entry.pending_end_stream = end_stream;
        entry.extend_block(block);
        if end_headers {
            self.complete_blocks.push_back(stream_id);
        } else {
            // The opening HEADERS is the first frame of the block.
            entry.continuation_frames = 1;
        }
        self.streams.insert(stream_id, entry);
    }

    /// Removes the completed-block marker for a stream, if any. FIFO for fairness.
    #[inline]
    pub(crate) fn take_complete_block(&mut self) -> Option<u32> {
        while let Some(stream_id) = self.complete_blocks.pop_front() {
            // The stream may have been removed in the meantime (e.g.
            // stream_error); skip stale completions.
            if self.streams.contains_key(&stream_id) {
                return Some(stream_id);
            }
        }
        None
    }

    /// The field block is complete: decode it and, depending on the
    /// stream's phase, build and dispatch the request or the trailers.
    #[inline]
    pub(crate) fn finalize_field_block<F, Fut, ResB, ResBE, ResE>(
        &mut self,
        stream_id: u32,
        request_fn: &Arc<F>,
    ) where
        F: Fn(Request<Incoming>) -> Fut + 'static,
        Fut: Future<Output = Result<Response<ResB>, ResE>> + 'static,
        ResB: Body<Data = Bytes, Error = ResBE> + Unpin + 'static,
        ResBE: std::error::Error + 'static,
        ResE: std::error::Error + 'static,
    {
        let Some(entry) = self.streams.get_mut(&stream_id) else {
            return;
        };
        let block = entry.take_block();
        let end_stream = entry.pending_end_stream;
        let decoded = match self
            .request_decoder
            .decode(&block, &mut entry.header_list_size)
        {
            Ok(headers) => headers,
            Err(e) => {
                if matches!(e, HpackError::HeaderListTooLarge) {
                    // A header list exceeding SETTINGS_MAX_HEADER_LIST_SIZE is
                    // a stream error (RFC 9113 Section 10.5.1), not a
                    // connection-level compression error.
                    self.stream_error(stream_id, Reason::ProtocolError);
                } else {
                    // Other compression errors are connection errors
                    // (RFC 9113 Section 4.3).
                    self.goaway(Reason::CompressionError, b"hpack decode error");
                }
                return;
            }
        };
        if entry.request_started {
            // Trailer section (RFC 9113 Section 8.1).
            let trailers = match crate::h2::stream::parse_trailers(&decoded) {
                Ok(trailers) => trailers,
                Err(MalformedRequest) => {
                    self.stream_error(stream_id, Reason::ProtocolError);
                    return;
                }
            };
            if entry.trailers_seen {
                self.stream_error(stream_id, Reason::ProtocolError);
                return;
            }
            entry.trailers_seen = true;
            if !end_stream {
                // Trailers must end the stream (RFC 9113 Section 8.1).
                self.stream_error(stream_id, Reason::ProtocolError);
                return;
            }
            entry.send_body(BodyMsg::Trailers(trailers));
            self.end_request_body(stream_id);
            return;
        }
        let parsed =
            match crate::h2::stream::parse_request(&decoded, self.opts.enable_connect_protocol) {
                Ok(parsed) => parsed,
                Err(MalformedRequest) => {
                    self.stream_error(stream_id, Reason::ProtocolError);
                    return;
                }
            };
        if end_stream {
            // Close the body now; a DATA frame ending the stream is handled
            // by `handle_data_frame`.
            self.end_request_body(stream_id);
        }
        self.spawn_request(stream_id, end_stream, parsed, request_fn);
    }

    /// Spawns the stream task for a parsed request (RFC 9113
    /// Section 8.1.1): builds the `Request<Incoming>`, boxes the
    /// handler response, and hands the channels to a [`StreamDriver`].
    #[inline]
    pub(crate) fn spawn_request<F, Fut, ResB, ResBE, ResE>(
        &mut self,
        stream_id: u32,
        end_stream: bool,
        parsed: ParsedRequest,
        request_fn: &Arc<F>,
    ) where
        F: Fn(Request<Incoming>) -> Fut + 'static,
        Fut: Future<Output = Result<Response<ResB>, ResE>> + 'static,
        ResB: Body<Data = Bytes, Error = ResBE> + Unpin + 'static,
        ResBE: std::error::Error + 'static,
        ResE: std::error::Error + 'static,
    {
        let Some(entry) = self.streams.get_mut(&stream_id) else {
            return;
        };
        entry.request_started = true;
        entry.content_length = parsed.content_length;
        // Sender halves stay in the entry; receiver halves move to the
        // task and the request body.
        let wake_tx = entry.wake_tx.take().expect("wake sender");
        let msg_tx = entry.msg_tx.take().expect("message sender");
        let failed = Arc::clone(&entry.failed);
        let body_rx = entry.body_rx.take();
        let reset_rx = entry.reset_rx.take().expect("reset receiver");

        let is_head = parsed.method == http::Method::HEAD;
        let send_continue = self.opts.send_continue_response && parsed.expect_continue;
        let send_continue_body = send_continue.then(|| Arc::new(AtomicBool::new(false)));
        let (early_hints, early_hints_rx) = EarlyHints::new_lazy();

        let (mut request, upgrade) = if let Some(body_rx) = body_rx {
            if parsed.is_connect {
                (Request::new(Incoming::Empty), Some(body_rx))
            } else {
                (
                    Request::new(Incoming::H2(H2Body::new(
                        body_rx,
                        send_continue_body.clone(),
                    ))),
                    None,
                )
            }
        } else {
            // The request ended with HEADERS, so no body frames can
            // arrive; expose an empty body without a channel for it.
            (Request::new(Incoming::Empty), None)
        };
        *request.method_mut() = parsed.method;
        *request.uri_mut() = parsed.uri;
        *request.version_mut() = http::Version::HTTP_2;
        *request.headers_mut() = parsed.headers;
        request.extensions_mut().insert(early_hints);
        if let Some(protocol) = parsed.protocol {
            request.extensions_mut().insert(protocol);
        }

        let upgrade = if let Some(recv_stream) = upgrade {
            let (upgrade_tx, upgrade_rx) = oneshot::async_channel();
            let upgrade = crate::Upgrade::new(upgrade_rx);
            let upgraded = Arc::clone(&upgrade.upgraded);
            request.extensions_mut().insert(upgrade);
            Some((upgrade_tx, upgraded, recv_stream))
        } else {
            None
        };

        if end_stream && parsed.content_length.is_some_and(|cl| cl != 0) {
            // A request that ended without delivering its declared
            // body: stream error (RFC 9113 Section 8.1.2.6).
            self.stream_error(stream_id, Reason::ProtocolError);
            return;
        }
        if let Some(entry) = self.streams.get_mut(&stream_id) {
            entry.remote_ended = end_stream;
        }

        let date_cache = Arc::clone(&self.date_cache);
        let send_date_header = self.opts.send_date_header;
        let request_fn = Arc::clone(request_fn);
        let response_fut = Box::pin(async move {
            let mut response = request_fn(request).await.map_err(e2io)?;
            sanitize_response(&mut response, send_date_header, &date_cache);
            if !response.body().is_end_stream() {
                if let Some(content_length) = response.body().size_hint().exact() {
                    if !response
                        .headers()
                        .contains_key(http::header::CONTENT_LENGTH)
                    {
                        response
                            .headers_mut()
                            .insert(http::header::CONTENT_LENGTH, content_length.into());
                    }
                }
            }
            Ok::<Response<ConnBody>, std::io::Error>(response.map(ConnBody::new))
        });

        zincio::spawn(StreamDriver::new(
            response_fut,
            reset_rx,
            msg_tx,
            wake_tx,
            failed,
            early_hints_rx,
            send_continue,
            send_continue_body,
            parsed.is_connect,
            is_head,
            upgrade,
        ));
    }

    /// Remembers a closed stream so its frames are not treated as idle
    /// (RFC 9113 Section 5.1). Bounded to 4096 entries via LRU eviction.
    /// Called before the entry is removed, which knows what may still come.
    #[inline]
    pub(crate) fn mark_closed(&mut self, stream_id: u32) {
        if self.closed_streams.len() >= 4096 {
            if let Some(old) = self.closed_order.pop_front() {
                self.closed_streams.remove(&old);
                self.closed_early.remove(&old);
            }
        }
        if self.closed_streams.insert(stream_id) {
            self.closed_order.push_back(stream_id);
        }
        if let Some(entry) = self.streams.get_mut(&stream_id) {
            if !entry.remote_ended && !entry.pending_end_stream {
                self.closed_early.insert(stream_id);
            }
            if self.decoder.block_stream() == Some(stream_id) {
                // The rest of its field block is still to come.
                self.discarded_block = Some(DiscardedBlock {
                    stream_id,
                    block: entry.take_block(),
                    frames: entry.continuation_frames,
                });
            }
        }
    }

    /// How much credit is worth a WINDOW_UPDATE for a window of this size.
    #[inline]
    fn credit_step(window: u32) -> usize {
        (window as usize / 8).clamp(1, CREDIT_STEP)
    }

    #[inline]
    pub(crate) fn connection_step(&self) -> usize {
        Self::credit_step(
            self.opts
                .initial_connection_window_size
                .max(DEFAULT_CONNECTION_WINDOW_SIZE),
        )
    }

    #[inline]
    pub(crate) fn stream_step(&self) -> usize {
        Self::credit_step(self.stream_window)
    }

    /// Lets the peer send again what handlers have let go of (RFC 9113 Section 6.9).
    #[inline]
    pub(crate) fn return_credit(&mut self) {
        let mut streams = std::mem::take(&mut self.released_streams);
        if let Some(released) = &self.released {
            let bytes = released.take(&mut streams);
            self.recv_released += bytes;
            self.waiting -= bytes;
            self.receive_changed |= bytes > 0;
        }
        for (stream_id, bytes) in streams.drain(..) {
            self.return_stream_credit(stream_id, bytes);
        }
        self.released_streams = streams;
        if self.receive_policy.is_some() {
            self.ask_policy();
        } else if self.recv_released >= self.connection_step() {
            let bytes = std::mem::take(&mut self.recv_released);
            self.recv_window += bytes as i64;
            self.writer
                .write_window_update(&mut self.out, 0, bytes as u32);
        }
    }

    #[inline]
    fn return_stream_credit(&mut self, stream_id: u32, bytes: usize) {
        let step = self.stream_step();
        let Some(entry) = self.streams.get_mut(&stream_id) else {
            return;
        };
        entry.recv_released += bytes;
        if entry.recv_released >= step && !entry.remote_ended {
            let mut bytes = std::mem::take(&mut entry.recv_released) as i64;
            let spare = self.beyond_most - self.beyond;
            let more = if spare >= 0 {
                spare.min(3 * bytes)
            } else {
                -bytes.min(entry.beyond).min(-spare)
            };
            entry.beyond += more;
            self.beyond += more;
            bytes += more;
            if bytes == 0 {
                return;
            }
            entry.recv_window += bytes;
            self.writer
                .write_window_update(&mut self.out, stream_id, bytes as u32);
        }
    }

    /// With smaller windows, what was too little to say can be all a peer waits for.
    fn return_all_stream_credit(&mut self) {
        let mut ids = std::mem::take(&mut self.drain_ids);
        ids.clear();
        ids.extend(self.streams.keys());
        for &stream_id in &ids {
            self.return_stream_credit(stream_id, 0);
        }
        self.drain_ids = ids;
    }

    /// Gives the connection the windows its policy wants for it now.
    fn ask_policy(&mut self) {
        if !std::mem::take(&mut self.receive_changed) {
            return;
        }
        let Some(policy) = &mut self.receive_policy else {
            return;
        };
        let settled = self.settings_sent.is_empty();
        if self.beyond > 0 {
            let open = self.streams.values().filter(|entry| !entry.remote_ended);
            self.beyond = open
                .map(|entry| entry.beyond.min(entry.recv_window.max(0)))
                .sum();
        }
        let windows = policy.windows(crate::h2::ReceiveState {
            waiting: self.waiting,
            open: usize::try_from(self.recv_window).unwrap_or(0),
            taken: std::mem::take(&mut self.recv_released),
            beyond: self.beyond as usize,
            settled,
        });
        self.beyond_most = windows.beyond.min(i32::MAX as usize) as i64;
        let connection = u32::try_from(windows.connection.min(i32::MAX as usize)).unwrap_or(0);
        let step = Self::credit_step(connection);
        let more = i64::from(connection) - self.recv_window;
        if more >= step as i64 {
            self.recv_window += more;
            self.writer
                .write_window_update(&mut self.out, 0, more as u32);
        }
        if settled && windows.stream != self.stream_window {
            let setting = Setting {
                id: 0x04,
                value: windows.stream,
            };
            self.writer.write_settings(&mut self.out, &[setting]);
            let smaller = windows.stream < self.stream_window;
            self.stream_window = windows.stream;
            self.settings_sent.push_back(windows.stream);
            if smaller {
                self.return_all_stream_credit();
            }
            // A larger window may be used before the ACK, a smaller one counts from it.
            if i64::from(windows.stream) > self.recv_stream_window {
                self.expect_stream_window(windows.stream);
            }
        }
        if let Some(released) = &self.released {
            released.set_steps(step, self.stream_step());
        }
    }

    /// The peer goes by our SETTINGS from here on.
    #[inline]
    pub(crate) fn handle_settings_ack(&mut self) {
        if let Some(window) = self.settings_sent.pop_front() {
            self.expect_stream_window(window);
            self.receive_changed = true;
        }
    }

    fn expect_stream_window(&mut self, window: u32) {
        let window = i64::from(window);
        let delta = window - self.recv_stream_window;
        if delta != 0 {
            self.recv_stream_window = window;
            for entry in self.streams.values_mut() {
                entry.recv_window += delta;
            }
        }
    }

    /// A DATA frame: forward it to the handler, whose taking it restores the
    /// flow-control windows (RFC 9113 Sections 6.1 and 6.9). `flow_len` counts
    /// the padding too.
    #[inline]
    pub(crate) fn handle_data_frame(
        &mut self,
        stream_id: u32,
        end_stream: bool,
        data: Bytes,
        flow_len: usize,
    ) {
        if flow_len == 0 && !end_stream {
            return;
        }
        if flow_len as i64 > self.recv_window {
            self.goaway(Reason::FlowControlError, b"connection window overrun");
            return;
        }
        self.recv_window -= flow_len as i64;
        self.receive_changed = true;
        // What the handler's queue takes gives its credit back from there.
        let mut unused = flow_len;
        let state = match self.streams.get_mut(&stream_id) {
            None => {
                if self.closed_streams.contains(&stream_id) {
                    StreamDataState::Closed
                } else {
                    StreamDataState::Idle
                }
            }
            Some(entry) => {
                if !entry.request_started || entry.remote_ended {
                    StreamDataState::Bad
                } else if flow_len as i64 > entry.recv_window {
                    StreamDataState::Overrun
                } else {
                    entry.recv_window -= flow_len as i64;
                    entry.data_sum += data.len() as u64;
                    if entry.content_length.is_some_and(|cl| entry.data_sum > cl) {
                        // Malformed at once (RFC 9113 Section 8.1.1), before the
                        // handler, which may stop reading at the declared length.
                        StreamDataState::TooLong
                    } else if data.is_empty() {
                        StreamDataState::Ok
                    } else {
                        let len = data.len();
                        if let Some(waiting) = entry.send_body(BodyMsg::Data(data)) {
                            unused -= len;
                            self.waiting += len;
                            self.behind |= waiting > BEHIND;
                        }
                        StreamDataState::Ok
                    }
                }
            }
        };
        self.recv_released += unused;
        match state {
            StreamDataState::Idle => {
                // DATA on an idle stream: connection error
                // (RFC 9113 Section 5.1).
                self.goaway(Reason::ProtocolError, b"data on idle stream");
            }
            StreamDataState::Closed => {
                // DATA on a closed stream: stream error
                // (RFC 9113 Section 5.1).
                self.report_stream_error(
                    stream_id,
                    format!(
                        "StreamClosed ({:#x}): DATA on closed stream",
                        Reason::StreamClosed.code()
                    ),
                );
                self.writer
                    .write_reset(&mut self.out, stream_id, Reason::StreamClosed.code());
            }
            StreamDataState::Bad => self.stream_error(stream_id, Reason::StreamClosed),
            StreamDataState::TooLong => self.stream_error(stream_id, Reason::ProtocolError),
            StreamDataState::Overrun => self.stream_error(stream_id, Reason::FlowControlError),
            StreamDataState::Ok => {
                if end_stream {
                    self.end_request_body(stream_id);
                } else {
                    self.return_stream_credit(stream_id, unused);
                }
            }
        }
    }

    /// The request body ended: close the request side and enforce the
    /// declared `content-length` (RFC 9113 Section 8.1.2.6).
    #[inline]
    pub(crate) fn end_request_body(&mut self, stream_id: u32) {
        let mismatch = {
            let entry = match self.streams.get_mut(&stream_id) {
                Some(entry) => entry,
                None => return,
            };
            if entry.remote_ended {
                return;
            }
            entry.remote_ended = true;
            if entry.content_length.is_some_and(|cl| entry.data_sum != cl) {
                true
            } else {
                // Nobody to tell without a body channel: the request ended
                // with HEADERS, or the handler let the body go.
                entry.send_body(BodyMsg::EndStream);
                false
            }
        };
        if mismatch {
            self.stream_error(stream_id, Reason::ProtocolError);
        }
    }

    /// A RST_STREAM frame from the peer.
    #[inline]
    pub(crate) fn handle_reset_frame(&mut self, stream_id: u32, error_code: u32) {
        // RFC 9113 Section 5.1: RST_STREAM on a stream that never
        // existed is a connection error.
        let Some(entry) = self.streams.remove(&stream_id) else {
            if !self.closed_streams.contains(&stream_id) {
                self.goaway(Reason::ProtocolError, b"rst on idle stream");
            }
            return;
        };
        let reason_name = Reason::from_code(error_code)
            .map(|reason| format!("{reason:?}"))
            .unwrap_or_else(|| "Unknown".to_string());
        self.report_stream_error(
            stream_id,
            format!("reset by peer with code {error_code:#x} ({reason_name})"),
        );
        if !entry.response_started {
            // Refilled first: a burst long ago must not count against this reset.
            let now = std::time::Instant::now();
            let elapsed = now.saturating_duration_since(self.pending_accept_since);
            let drained = elapsed.as_secs_f64() * PENDING_ACCEPT_RESETS_PER_SECOND;
            self.pending_accept_resets = (self.pending_accept_resets - drained).max(0.0);
            self.pending_accept_since = now;

            // Mitigate CVE-2023-44487 rapid reset
            if let Some(max) = self.opts.max_pending_accept_reset_streams {
                if self.pending_accept_resets as usize >= max {
                    self.goaway(Reason::EnhanceYourCalm, b"too many resets before response");
                    return;
                }
            }
            self.pending_accept_resets += 1.0;
        }
        self.mark_closed(stream_id);
        // Unblock the task: the body reader reports the reset and the
        // task ends. Dropping the entry also severs the message
        // channel, which finishes the task if it was parked.
        if !entry.remote_ended {
            entry.send_reset(error_code);
        }
    }

    #[inline]
    pub(crate) fn handle_header_timeout(&mut self, stream_id: u32) {
        if let Some(entry) = self.streams.get_mut(&stream_id) {
            if !entry.request_started {
                self.report_stream_error(stream_id, "stream header read timeout");
                self.stream_error(stream_id, Reason::Cancel);
            }
        }
    }

    #[inline]
    /// Returns whether the streams' send windows grew.
    pub(crate) fn apply_peer_settings(&mut self, settings: &[crate::h2::codec::Setting]) -> bool {
        let mut raised = false;
        for setting in settings {
            match setting.id {
                0x01 => {
                    // Cap to 64KB to prevent OOM
                    let header_table_size = setting.value.min(65536);
                    self.peer.header_table_size = header_table_size;
                    self.encoder.queue_size_update(header_table_size as usize);
                }
                0x02 => self.peer.enable_push = setting.value,
                0x04 => {
                    // Each setting applies to all open streams at the
                    // moment it is processed (RFC 9113 Section 6.9.2);
                    // a window beyond 2^31-1 is a connection error.
                    let delta = setting.value as i64 - self.peer.initial_window_size as i64;
                    self.peer.initial_window_size = setting.value;
                    let mut overflow = false;
                    for entry in self.streams.values_mut() {
                        entry.send_window += delta;
                        overflow |= entry.send_window > i32::MAX as i64;
                    }
                    if overflow {
                        self.goaway(Reason::FlowControlError, b"initial window overflow");
                    }
                    raised |= delta > 0;
                }
                0x05 => {
                    // SETTINGS_MAX_FRAME_SIZE: bounds-checked, since the
                    // value MUST be in [2^14, 2^24-1] (RFC 9113 Section
                    // 6.5.2). Anything else is a connection error.
                    if setting.value < DEFAULT_MAX_FRAME_SIZE as u32
                        || setting.value > MAX_FRAME_SIZE_LIMIT as u32
                    {
                        self.goaway(Reason::ProtocolError, b"invalid SETTINGS_MAX_FRAME_SIZE");
                        return false;
                    }
                    self.peer.max_frame_size = setting.value as usize;
                    self.writer.max_frame_size = setting.value as usize;
                }
                _ => {}
            }
        }
        raised
    }

    /// Queues a GOAWAY and records the connection error (first one wins).
    #[inline]
    pub(crate) fn goaway(&mut self, reason: Reason, debug: &[u8]) {
        if self.connection_error.is_none() {
            let detail = String::from_utf8_lossy(debug);
            self.connection_error = Some(std::io::Error::other(format!(
                "HTTP/2 connection error: {reason:?} ({:#x}): {detail}",
                reason.code()
            )));
        }
        self.closing = true;
        self.writer
            .write_goaway(&mut self.out, self.highest_stream_id, reason.code(), debug);
    }

    /// Begins a graceful shutdown (RFC 9113 Section 6.8): sends GOAWAY and
    /// stops accepting streams while in-flight streams drain.
    #[inline]
    pub(crate) fn begin_graceful_shutdown(&mut self) {
        if self.graceful || self.closing {
            return;
        }
        self.shutdown = None;
        self.graceful = true;
        self.graceful_last_stream = self.highest_stream_id;
        self.writer.write_goaway(
            &mut self.out,
            self.graceful_last_stream,
            Reason::NoError.code(),
            b"graceful shutdown",
        );
    }

    /// Sends the final GOAWAY that closes the connection. Called when the
    /// graceful drain completes (all streams finished) or its window
    /// elapses; the caller flushes.
    #[inline]
    pub(crate) fn finish_graceful_shutdown(&mut self) {
        // An error already queued a GOAWAY; don't overwrite it.
        if self.closing {
            return;
        }
        self.writer.write_goaway(
            &mut self.out,
            self.graceful_last_stream,
            Reason::NoError.code(),
            b"graceful shutdown",
        );
    }

    /// Queues a RST_STREAM and drops the stream entry.
    #[inline]
    pub(crate) fn stream_error(&mut self, stream_id: u32, reason: Reason) {
        self.report_stream_error(stream_id, format!("{reason:?} ({:#x})", reason.code()));
        // Bound resets for peer protocol errors (RFC 9113 Section 10.5.2);
        // our own stalled-stream resets do not count.
        if reason != Reason::InternalError {
            if let Some(max) = self.opts.max_local_error_reset_streams {
                if self.local_error_resets >= max {
                    self.goaway(
                        Reason::EnhanceYourCalm,
                        b"too many resets for peer protocol errors",
                    );
                    return;
                }
            }
            self.local_error_resets += 1;
        }
        self.writer
            .write_reset(&mut self.out, stream_id, reason.code());
        self.mark_closed(stream_id);
        self.streams.remove(&stream_id);
    }

    /// A WINDOW_UPDATE frame: grow the sender window, checking for the
    /// 2^31-1 overflow (RFC 9113 Sections 6.9 and 6.9.1).
    #[inline]
    pub(crate) fn handle_window_update(&mut self, stream_id: u32, increment: u32) {
        if increment == 0 {
            return;
        }
        let inc = increment as i64;
        if stream_id == 0 {
            if self.conn_window > i32::MAX as i64 - inc {
                self.goaway(Reason::FlowControlError, b"connection window overflow");
                return;
            }
            self.conn_window += inc;
            self.drain_pending_data(None);
        } else {
            let Some(entry) = self.streams.get_mut(&stream_id) else {
                // WINDOW_UPDATE on an idle stream is a connection
                // error (RFC 9113 Section 5.1); closed streams may
                // legitimately receive it.
                if !self.closed_streams.contains(&stream_id) {
                    self.goaway(Reason::ProtocolError, b"window update on idle stream");
                }
                return;
            };
            if entry.send_window > i32::MAX as i64 - inc {
                self.stream_error(stream_id, Reason::FlowControlError);
                return;
            }
            entry.send_window += inc;
            self.drain_pending_data(Some(stream_id));
        }
    }

    /// Sends queued DATA chunks for one stream, respecting the flow
    /// control windows and the peer's max frame size. Returns when the
    /// window is exhausted or the queue is empty.
    #[inline]
    pub(crate) fn pump_stream_data(&mut self, stream_id: u32) {
        self.pump_stream_data_inner(stream_id, false);
    }

    /// Like [`Self::pump_stream_data`], but capped by the stream's DRR
    /// deficit and sends at most one frame per call.
    #[inline]
    fn pump_stream_data_drr(&mut self, stream_id: u32) {
        self.pump_stream_data_inner(stream_id, true);
    }

    /// Drains queued DATA after flow-control windows open.
    ///
    /// A per-stream update pumps only that stream; a connection update uses
    /// deficit round-robin so large responses cannot starve small ones.
    #[inline]
    pub(crate) fn drain_pending_data(&mut self, stream_id: Option<u32>) {
        if self.written.is_some() {
            self.outbound_waits = true;
            return;
        }
        if let Some(id) = stream_id {
            self.pump_stream_data(id);
            return;
        }
        let quantum = self.peer.max_frame_size;
        // Collect streams with pending data.
        let mut ids = std::mem::take(&mut self.drain_ids);
        ids.clear();
        for (id, entry) in self.streams.iter() {
            if !entry.pending_data.is_empty() && !entry.local_ended {
                ids.push(*id);
            }
        }
        if ids.is_empty() {
            self.drain_ids = ids;
            return;
        }
        let mut next_ids = Vec::new();
        let mut progress = true;
        while progress && self.conn_window > 0 && !ids.is_empty() {
            progress = false;
            next_ids.clear();
            for &id in &ids {
                let Some(entry) = self.streams.get_mut(&id) else {
                    continue;
                };
                if entry.pending_data.is_empty() || entry.local_ended || entry.send_window <= 0 {
                    continue;
                }
                entry.deficit = entry.deficit.saturating_add(quantum);
                let before_conn = self.conn_window;
                self.pump_stream_data_drr(id);
                if self.conn_window < before_conn {
                    progress = true;
                }
                if self
                    .streams
                    .get(&id)
                    .is_some_and(|e| !e.pending_data.is_empty() && !e.local_ended)
                {
                    next_ids.push(id);
                }
                if self.conn_window <= 0 {
                    break;
                }
            }
            std::mem::swap(&mut ids, &mut next_ids);
        }
        self.drain_ids = ids;
    }

    #[inline]
    fn pump_stream_data_inner(&mut self, stream_id: u32, drr: bool) {
        loop {
            // Decide how much (if any) of the front chunk to send.
            let (amount, limited) = match self.streams.get_mut(&stream_id) {
                None => return,
                Some(entry) => {
                    if entry.local_ended {
                        return;
                    }
                    let Some((data, end_stream)) = entry.pending_data.front() else {
                        return;
                    };
                    if data.is_empty() {
                        // Zero-length frames are not flow controlled.
                        let end = *end_stream;
                        self.writer.write_data(&mut self.out, stream_id, end, data);
                        let retire = {
                            let entry = self
                                .streams
                                .get_mut(&stream_id)
                                .expect("stream entry exists: lookup succeeded before pump");
                            entry.pending_data.pop_front();
                            if end {
                                entry.local_ended = true;
                                entry.task_done
                            } else {
                                false
                            }
                        };
                        if retire {
                            self.mark_closed(stream_id);
                            self.streams.remove(&stream_id);
                            return;
                        }
                        continue;
                    }
                    let available = self.conn_window.min(entry.send_window);
                    if available <= 0 {
                        return;
                    }
                    if drr && entry.deficit == 0 {
                        return;
                    }
                    let orig_amount = (data.len() as u64).min(available as u64);
                    let cap = if drr {
                        orig_amount.min(entry.deficit as u64)
                    } else {
                        orig_amount
                    };
                    let amount = cap.min(self.peer.max_frame_size as u64);
                    if amount == 0 {
                        return;
                    }
                    (amount as usize, orig_amount != amount)
                }
            };
            // Send `amount` bytes from the front chunk; the entry borrow
            // ends before we may remove the stream below.
            let (frame_end, all, chunk) = {
                let entry = self
                    .streams
                    .get_mut(&stream_id)
                    .expect("stream entry exists: lookup succeeded before pump");
                let (data, end_stream) = entry
                    .pending_data
                    .front_mut()
                    .expect("pending chunk exists: front checked before pump");
                let all = amount == data.len();
                let frame_end = *end_stream && all;
                let chunk = data.split_to(amount);
                entry.send_window -= amount as i64;
                if drr {
                    entry.deficit -= amount;
                }
                (frame_end, all, chunk)
            };
            self.writer
                .write_data(&mut self.out, stream_id, frame_end, &chunk);
            self.conn_window -= amount as i64;
            if all {
                // The chunk is fully consumed; pop it and, if it carried
                // END_STREAM and the task is gone, retire the stream.
                let retire = {
                    let entry = self
                        .streams
                        .get_mut(&stream_id)
                        .expect("invalid HTTP/2 streams state");
                    entry.pending_data.pop_front();
                    if frame_end {
                        entry.local_ended = true;
                        entry.task_done
                    } else {
                        false
                    }
                };
                if retire {
                    self.mark_closed(stream_id);
                    self.streams.remove(&stream_id);
                    return;
                }
            } else if !limited {
                // The tail waits for the window to open again.
                break;
            }
            if drr {
                // DRR: one frame per quantum.
                break;
            }
        }
    }

    /// Drains every stream task's outbound channel, turning messages
    /// into frames. Called after each read and whenever a wake fires.
    #[inline]
    pub(crate) fn drain_outbound(&mut self) {
        let mut ids = std::mem::take(&mut self.outbound_ids);
        ids.clear();
        for (id, entry) in self.streams.iter() {
            if !entry.msg_rx.is_empty() {
                ids.push(*id);
            }
        }
        let mut msgs = std::mem::take(&mut self.outbound_msgs);
        for stream_id in ids.iter() {
            // Leave flow-control-blocked streams in their channels so the
            // producer blocks (backpressure) instead of growing
            // `pending_data` without bound.
            if let Some(entry) = self
                .streams
                .get(stream_id)
                .filter(|e| !e.pending_data.is_empty())
            {
                // A reset does not wait for the window: what is queued goes.
                if entry.failed.load(Ordering::Relaxed) {
                    let error_code = Reason::InternalError.code();
                    self.handle_stream_msg(*stream_id, StreamMsg::Reset { error_code });
                }
                continue;
            }
            let drained = match self.streams.get_mut(stream_id) {
                Some(entry) => {
                    msgs.clear();
                    while let Ok(Some(msg)) = entry.msg_rx.try_recv() {
                        msgs.push(msg);
                    }
                    !msgs.is_empty()
                }
                // Removed while draining (e.g. reset by an earlier
                // message in this same drain).
                None => false,
            };
            if !drained {
                continue;
            }
            let mut msgs_iter = msgs.drain(..).peekable();
            while let Some(mut msg) = msgs_iter.next() {
                if let (
                    StreamMsg::Data { end_stream, .. },
                    Some(StreamMsg::Data {
                        data,
                        end_stream: true,
                    }),
                ) = (&mut msg, msgs_iter.peek())
                {
                    if data.is_empty() {
                        *end_stream = true;
                        msgs_iter.next(); // Discard the blank end_stream message
                    }
                }
                self.handle_stream_msg(*stream_id, msg);
            }
        }
        self.outbound_ids = ids;
        // `msgs` was fully drained above: empty, capacity kept.
        self.outbound_msgs = msgs;
    }

    /// One response-side message from a stream task.
    #[inline]
    pub(crate) fn handle_stream_msg(&mut self, stream_id: u32, msg: StreamMsg) {
        match msg {
            StreamMsg::Informational { parts, .. } => {
                self.encode_field_block(stream_id, false, parts.status, &parts.headers);
            }
            StreamMsg::Headers {
                parts, end_stream, ..
            } => {
                let entry = self.streams.get_mut(&stream_id);
                match entry {
                    None => {}
                    Some(entry) => {
                        if entry.local_ended {
                            // No double END_STREAM (the task's body
                            // continued after the trailer section).
                            return;
                        }
                        entry.local_ended = end_stream;
                        entry.response_started = true;
                    }
                }
                self.encode_field_block(stream_id, end_stream, parts.status, &parts.headers);
            }
            StreamMsg::Data {
                data, end_stream, ..
            } => {
                let Some(entry) = self.streams.get_mut(&stream_id) else {
                    return;
                };
                if entry.local_ended {
                    // No DATA after END_STREAM (the task's body
                    // continued after the trailer section).
                    return;
                }
                // Do not reset on queue depth: resetting slow consumers with
                // INTERNAL_ERROR breaks large (>=10MB) static file responses.
                entry.response_started = true;
                entry.pending_data.push_back((data, end_stream));
                self.pump_stream_data(stream_id);
            }
            StreamMsg::Trailers { trailers, .. } => {
                let entry = match self.streams.get_mut(&stream_id) {
                    Some(entry) => entry,
                    None => return,
                };
                if entry.local_ended {
                    return;
                }
                entry.local_ended = true;
                entry.response_started = true;
                self.frame_buffer.clear();
                let mut headers: SmallVec<HpackHeader, 8> = SmallVec::with_capacity(trailers.len());
                for (name, value) in trailers.iter() {
                    headers.push(HpackHeader::new(
                        Bytes::copy_from_slice(name.as_str().as_bytes()),
                        Bytes::copy_from_slice(value.as_bytes()),
                    ));
                }
                self.encoder.encode(&headers, &mut self.frame_buffer);
                self.writer
                    .write_field_block(&mut self.out, stream_id, true, &self.frame_buffer);
            }
            StreamMsg::Reset { error_code, .. } => {
                let reason_name = Reason::from_code(error_code)
                    .map(|reason| format!("{reason:?}"))
                    .unwrap_or_else(|| "Unknown".to_string());
                self.report_stream_error(
                    stream_id,
                    format!("reset with code {error_code:#x} ({reason_name})"),
                );
                self.writer
                    .write_reset(&mut self.out, stream_id, error_code);
                self.mark_closed(stream_id);
                self.streams.remove(&stream_id);
            }
            StreamMsg::Closed => {
                // The task ended permanently.
                let entry = match self.streams.get_mut(&stream_id) {
                    Some(entry) => entry,
                    None => return,
                };
                entry.task_done = true;
                if entry.local_ended {
                    self.mark_closed(stream_id);
                    self.streams.remove(&stream_id);
                }
            }
        }
    }

    /// Encodes a response (or interim) field block: a `:status` pseudo
    /// header followed by the response headers, skipping the
    /// connection-specific fields the codec would reject anyway.
    #[inline]
    pub(crate) fn encode_field_block(
        &mut self,
        stream_id: u32,
        end_stream: bool,
        status: StatusCode,
        headers: &http::HeaderMap,
    ) {
        // Fast 3-digit status without per-response `to_string` allocation.
        // Well-known codes reuse static bytes, skipping the 3-byte heap
        // copy entirely (every response pays this otherwise).
        let code = status.as_u16();
        let mut status_buf = [b'0'; 3];
        status_buf[0] = b'0' + (code / 100) as u8;
        status_buf[1] = b'0' + ((code / 10) % 10) as u8;
        status_buf[2] = b'0' + (code % 10) as u8;
        // Hmm... remove this?
        let status_value = match &status_buf {
            b"200" => Bytes::from_static(b"200"),
            b"201" => Bytes::from_static(b"201"),
            b"204" => Bytes::from_static(b"204"),
            b"301" => Bytes::from_static(b"301"),
            b"302" => Bytes::from_static(b"302"),
            b"304" => Bytes::from_static(b"304"),
            b"400" => Bytes::from_static(b"400"),
            b"401" => Bytes::from_static(b"401"),
            b"403" => Bytes::from_static(b"403"),
            b"404" => Bytes::from_static(b"404"),
            b"500" => Bytes::from_static(b"500"),
            b"502" => Bytes::from_static(b"502"),
            b"503" => Bytes::from_static(b"503"),
            _ => Bytes::copy_from_slice(&status_buf),
        };

        let mut fields: SmallVec<HpackHeader, 8> = SmallVec::with_capacity(headers.len() + 1);
        fields.push(HpackHeader::new(
            Bytes::from_static(b":status"),
            status_value,
        ));
        for (name, value) in headers.iter() {
            let name_bytes = name.as_str().as_bytes();
            if crate::request::is_invalid_field(name_bytes, value.as_bytes()) {
                continue;
            }
            fields.push(HpackHeader::new(
                Bytes::copy_from_slice(name_bytes),
                Bytes::copy_from_slice(value.as_bytes()),
            ));
        }

        self.frame_buffer.clear();
        self.encoder.encode(&fields, &mut self.frame_buffer);
        // Ensure `out` can hold the field block without growing.
        if self.out.capacity() - self.out.len() < self.frame_buffer.len() + 9 {
            self.out.reserve(self.frame_buffer.len() + 9);
        }
        self.writer
            .write_field_block(&mut self.out, stream_id, end_stream, &self.frame_buffer);
    }

    #[inline]
    pub(crate) async fn flush(&mut self) -> std::io::Result<()> {
        if !self.out.is_empty() {
            let mut written = self.written.take().unwrap_or(0);
            let (io, out) = (&mut self.io, &self.out);
            std::future::poll_fn(|cx| super::poll_flush(io, out, &mut written, cx)).await?;
            self.out.clear();
        }
        Ok(())
    }

    /// Writes what the peer takes at once; the drive loop does the rest.
    #[inline]
    pub(crate) async fn start_flush(&mut self) -> std::io::Result<()> {
        if self.out.is_empty() || self.written.is_some() {
            return Ok(());
        }
        let mut written = 0;
        let (io, out) = (&mut self.io, &self.out);
        let done = std::future::poll_fn(|cx| {
            Poll::Ready(match super::poll_flush(io, out, &mut written, cx) {
                Poll::Ready(result) => result.map(|()| true),
                Poll::Pending => Ok(false),
            })
        })
        .await?;
        if done {
            self.out.clear();
        } else {
            self.written = Some(written);
            self.read_until = self.out.len() + super::MAX_ANSWERS_WAITING;
        }
        Ok(())
    }

    /// Takes what the streams have to send, or has it wait until `out` is written.
    #[inline]
    pub(crate) fn queue_outbound(&mut self) {
        if self.written.is_some() {
            self.outbound_waits = true;
            self.reset_failed();
        } else {
            self.drain_outbound();
        }
    }

    /// Resets the streams whose response body failed, without what they have queued: the
    /// peer may take long to read what is written before it.
    fn reset_failed(&mut self) {
        let mut ids = std::mem::take(&mut self.outbound_ids);
        ids.clear();
        let failed = self
            .streams
            .iter()
            .filter(|(_, entry)| entry.response_started && entry.failed.load(Ordering::Relaxed));
        ids.extend(failed.map(|(id, _)| *id));
        for stream_id in &ids {
            let error_code = Reason::InternalError.code();
            self.handle_stream_msg(*stream_id, StreamMsg::Reset { error_code });
        }
        self.outbound_ids = ids;
    }
}

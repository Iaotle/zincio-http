//! The peer's flow-control windows, counted by a client that writes its own frames.

use std::collections::HashMap;

use http_body_util::BodyExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

use super::*;

const WINDOW: i64 = DEFAULT_CONNECTION_WINDOW_SIZE as i64;

struct Peer {
    io: DuplexStream,
    decoder: FrameDecoder,
    encoder: Encoder,
    connection: i64,
    streams: HashMap<u32, i64>,
    resets: HashMap<u32, u32>,
    goaway: Option<u32>,
    ended: Vec<u32>,
    next_id: u32,
    greeted: bool,
    initial: i64,
}

impl Peer {
    async fn read(&mut self) {
        let mut buf = [0; 4096];
        let read = zincio::time::timeout(Duration::from_secs(5), self.io.read(&mut buf));
        let n = read.await.expect("the server has nothing to say").unwrap();
        assert!(n > 0 || self.goaway.is_some(), "closed");
        self.decoder.extend(&buf[..n]);
        while let Some(frame) = self.decoder.next_frame().unwrap() {
            match frame {
                Frame::Settings {
                    ack: false,
                    settings,
                } => {
                    self.greeted = true;
                    let window = settings.iter().find(|setting| setting.id == 4);
                    if let Some(window) = window {
                        let window = i64::from(window.value);
                        for stream in self.streams.values_mut() {
                            *stream += window - self.initial;
                        }
                        self.initial = window;
                    }
                    let mut out = Vec::new();
                    FrameWriter::new(DEFAULT_MAX_FRAME_SIZE).write_settings_ack(&mut out);
                    self.io.write_all(&out).await.unwrap();
                }
                Frame::WindowUpdate {
                    stream_id: 0,
                    increment,
                } => self.connection += i64::from(increment),
                Frame::WindowUpdate {
                    stream_id,
                    increment,
                } => *self.streams.get_mut(&stream_id).unwrap() += i64::from(increment),
                Frame::Reset {
                    stream_id,
                    error_code,
                } => {
                    self.resets.insert(stream_id, error_code);
                }
                Frame::GoAway { error_code, .. } => self.goaway = Some(error_code),
                Frame::Headers {
                    stream_id,
                    end_stream: true,
                    ..
                } => self.ended.push(stream_id),
                _ => {}
            }
        }
    }

    async fn open(&mut self, path: &str, content_length: Option<&str>) -> u32 {
        let mut fields = vec![
            HpackHeader::new(":method", "POST"),
            HpackHeader::new(":scheme", "http"),
            HpackHeader::new(":path", path.to_owned()),
            HpackHeader::new(":authority", "x"),
        ];
        fields.extend(content_length.map(|n| HpackHeader::new("content-length", n.to_owned())));
        let mut block = Vec::new();
        self.encoder.encode(&fields, &mut block);
        let id = self.next_id;
        self.next_id += 2;
        self.streams.insert(id, self.initial);
        let mut out = Vec::new();
        FrameWriter::new(DEFAULT_MAX_FRAME_SIZE)
            .write_headers(&mut out, id, false, true, None, &block);
        self.io.write_all(&out).await.unwrap();
        id
    }

    /// A DATA frame with `padding` bytes besides its data, whatever the windows say.
    async fn push(&mut self, id: u32, len: usize, padding: usize, end: bool) {
        let mut out = Vec::new();
        let total = len + padding;
        out.extend_from_slice(&(total as u32).to_be_bytes()[1..]);
        out.push(0);
        out.push(u8::from(end) | if padding > 0 { 8 } else { 0 });
        out.extend_from_slice(&id.to_be_bytes());
        if padding > 0 {
            out.push((padding - 1) as u8);
        }
        out.resize(9 + total, 0);
        self.connection -= total as i64;
        *self.streams.get_mut(&id).unwrap() -= total as i64;
        self.io.write_all(&out).await.unwrap();
    }

    /// `frames` such frames, each once the windows allow it.
    async fn send(&mut self, id: u32, frames: usize, len: usize, padding: usize) {
        for _ in 0..frames {
            let total = (len + padding) as i64;
            while self.connection < total
                || (self.streams[&id] < total && !self.resets.contains_key(&id))
            {
                self.read().await;
            }
            self.push(id, len, padding, false).await;
        }
    }

    async fn frame(&mut self, write: impl FnOnce(&FrameWriter, &mut Vec<u8>)) {
        let mut out = Vec::new();
        write(&FrameWriter::new(DEFAULT_MAX_FRAME_SIZE), &mut out);
        self.io.write_all(&out).await.unwrap();
    }
}

fn with_peer<Fut: Future<Output = ()> + 'static>(
    connection_window: i64,
    test: impl FnOnce(Peer) -> Fut + 'static,
) {
    with_policy(connection_window, None, test);
}

fn with_policy<Fut: Future<Output = ()> + 'static>(
    connection_window: i64,
    policy: Option<Box<dyn crate::h2::ReceivePolicy>>,
    test: impl FnOnce(Peer) -> Fut + 'static,
) {
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (mut io, server) = tokio::io::duplex(1 << 18);
            zincio::spawn(async move {
                let options = ConnectionOptions {
                    initial_stream_window_size: WINDOW as u32,
                    initial_connection_window_size: connection_window as u32,
                    ..Default::default()
                };
                let mut connection = Connection::new(server, None, None);
                connection.receive_policy = policy;
                let _ = connection.handle(Arc::new(handler), options).await;
            });
            io.write_all(CLIENT_PREFACE).await.unwrap();
            io.write_all(&client_script(|_, _| {})).await.unwrap();
            let mut peer = Peer {
                io,
                decoder: FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE),
                encoder: Encoder::new(4096),
                connection: WINDOW,
                streams: HashMap::new(),
                resets: HashMap::new(),
                goaway: None,
                ended: Vec::new(),
                next_id: 1,
                greeted: false,
                initial: WINDOW,
            };
            while peer.connection < connection_window || !peer.greeted {
                peer.read().await;
            }
            test(peer).await;
        });
}

use super::tests::client_script;

async fn handler(
    request: Request<Incoming>,
) -> Result<Response<http_body_util::Full<Bytes>>, std::io::Error> {
    let path = request.uri().path().to_owned();
    let mut body = request.into_body();
    match path.as_str() {
        "/read" => while body.frame().await.is_some() {},
        "/part" => drop(body.frame().await),
        "/ignore" => {}
        "/large" => return Ok(Response::new(vec![0; 4 << 20].into())),
        _ => std::future::pending().await,
    }
    Ok(Response::new(Bytes::new().into()))
}

/// However a stream and its data end, the peer gets all of the connection's window back.
#[test]
fn no_way_to_end_a_stream_leaks_the_connection_window() {
    with_peer(WINDOW, |mut peer| async move {
        // Each round takes several windows' worth, so a leak would stop the client.
        for _ in 0..6 {
            // Read to its end, with and without padding, by DATA and by trailers.
            let id = peer.open("/read", None).await;
            peer.send(id, 8, 10_000, 0).await;
            peer.send(id, 40, 1, 256).await;
            peer.send(id, 40, 0, 256).await;
            peer.push(id, 0, 0, true).await;
            let id = peer.open("/read", None).await;
            peer.send(id, 2, 10_000, 100).await;
            let mut block = Vec::new();
            peer.encoder
                .encode(&[HpackHeader::new("x-end", "1")], &mut block);
            peer.frame(|w, out| w.write_headers(out, id, true, true, None, &block))
                .await;

            // Let go of by its handler, before or while it comes.
            for path in ["/ignore", "/part"] {
                let id = peer.open(path, None).await;
                while !peer.ended.contains(&id) {
                    peer.send(id, 1, 5_000, 7).await;
                    zincio::time::sleep(Duration::from_millis(1)).await;
                    if peer.streams[&id] < WINDOW / 2 {
                        peer.read().await;
                    }
                }
                peer.send(id, 2, 5_000, 7).await;
                peer.frame(|w, out| w.write_reset(out, id, Reason::Cancel.code()))
                    .await;
            }

            // Given up by the client while the handler does not read.
            let id = peer.open("/unread", None).await;
            peer.send(id, 3, 10_000, 9).await;
            peer.frame(|w, out| w.write_reset(out, id, Reason::Cancel.code()))
                .await;

            // Longer than it said, and going on after the server ended it.
            let id = peer.open("/unread", Some("15000")).await;
            peer.send(id, 2, 10_000, 9).await;
            while !peer.resets.contains_key(&id) {
                peer.read().await;
            }
            peer.send(id, 2, 10_000, 9).await;

            // Shorter than it said.
            let id = peer.open("/unread", Some("15000")).await;
            peer.send(id, 1, 10_000, 9).await;
            peer.push(id, 0, 0, true).await;
        }
        // All but the last steps too small for a WINDOW_UPDATE is there again.
        while peer.connection < WINDOW * 3 / 4 {
            peer.read().await;
        }
        assert_eq!(peer.goaway, None);
        assert!(peer.connection <= WINDOW, "more than there was");
    });
}

#[test]
fn an_unread_stream_uses_up_its_window_and_no_more() {
    with_peer(WINDOW, |mut peer| async move {
        let id = peer.open("/unread", None).await;
        peer.push(id, 16_000, 0, false).await;
        peer.frame(|w, out| w.write_ping(out, &[1; 8])).await;
        peer.read().await;
        zincio::time::sleep(Duration::from_millis(50)).await;
        peer.frame(|w, out| w.write_ping(out, &[2; 8])).await;
        peer.read().await;
        assert_eq!(peer.streams[&id], WINDOW - 16_000);
        assert_eq!(peer.connection, WINDOW - 16_000);
    });
}

#[test]
fn a_peer_that_ignores_its_windows_is_stopped() {
    with_peer(WINDOW, |mut peer| async move {
        let id = peer.open("/unread", None).await;
        for _ in 0..5 {
            peer.push(id, 16_000, 0, false).await;
        }
        while peer.goaway.is_none() {
            peer.read().await;
        }
        assert_eq!(peer.goaway, Some(Reason::FlowControlError.code()));
    });
    with_peer(4 * WINDOW, |mut peer| async move {
        let id = peer.open("/unread", None).await;
        for _ in 0..5 {
            peer.push(id, 16_000, 0, false).await;
        }
        while !peer.resets.contains_key(&id) {
            peer.read().await;
        }
        assert_eq!(peer.resets[&id], Reason::FlowControlError.code());
        assert_eq!(peer.goaway, None);
    });
}

/// Pays for what waits, and makes the streams' windows small once much does.
struct Counting {
    waiting: Arc<std::sync::atomic::AtomicUsize>,
    guard: Arc<()>,
}

impl crate::h2::ReceivePolicy for Counting {
    fn windows(&mut self, now: crate::h2::ReceiveState) -> crate::h2::ReceiveWindows {
        self.waiting
            .store(now.waiting, std::sync::atomic::Ordering::Relaxed);
        crate::h2::ReceiveWindows {
            connection: 100_000,
            stream: if now.waiting > 40_000 { 20_000 } else { 65_535 },
            beyond: 40_000,
        }
    }

    fn guard(&self) -> Arc<dyn std::any::Any + Send + Sync> {
        Arc::clone(&self.guard) as _
    }
}

#[test]
fn a_policy_holds_back_the_streams_that_are_not_read() {
    let waiting = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let guard = Arc::new(());
    let policy = Counting {
        waiting: Arc::clone(&waiting),
        guard: Arc::clone(&guard),
    };
    with_policy(WINDOW, Some(Box::new(policy)), |mut peer| async move {
        let unread = peer.open("/unread", None).await;
        peer.send(unread, 5, 10_000, 0).await;
        while peer.initial != 20_000 || peer.connection < 80_000 {
            peer.read().await;
        }
        assert_eq!(peer.streams[&unread], 20_000 - 50_000);
        // Another goes on beside it, whatever is lost to padding and resets.
        for _ in 0..20 {
            let id = peer.open("/read", None).await;
            assert_eq!(peer.streams[&id], 20_000);
            peer.send(id, 10, 10_000, 200).await;
            // Read, so it has more than the other gets.
            while peer.streams[&id] < 40_000 {
                peer.read().await;
            }
            // Its own part is counted as it is used, so for a moment it can have that twice.
            assert!(peer.streams[&id] <= 100_000);
            peer.push(id, 0, 0, true).await;
        }
        assert_eq!(peer.streams[&unread], 20_000 - 50_000);
        while waiting.load(std::sync::atomic::Ordering::Relaxed) != 50_000 {
            zincio::time::sleep(Duration::from_millis(1)).await;
        }
        // Past its smaller window, once it has acknowledged that.
        peer.push(unread, 1, 0, false).await;
        while !peer.resets.contains_key(&unread) {
            peer.read().await;
        }
        assert_eq!(peer.resets[&unread], Reason::FlowControlError.code());
        assert_eq!(peer.goaway, None);
        drop(peer);
        while Arc::strong_count(&guard) > 1 {
            zincio::time::sleep(Duration::from_millis(1)).await;
        }
    });
}

/// A client may have to finish a write before it reads, so a response that waits for the
/// client must not keep its data from being read.
#[test]
fn a_write_that_waits_for_the_peer_does_not_stop_reading() {
    with_peer(1 << 20, |mut peer| async move {
        let large = peer.open("/large", None).await;
        for stream in [0, large] {
            peer.frame(|w, out| w.write_window_update(out, stream, 8 << 20))
                .await;
        }
        zincio::time::sleep(Duration::from_millis(100)).await;
        let uploads = async {
            for _ in 0..15 {
                let id = peer.open("/read", None).await;
                peer.push(id, 16_000, 0, false).await;
                peer.push(id, 16_000, 0, false).await;
                peer.push(id, 16_000, 0, true).await;
            }
        };
        zincio::time::timeout(Duration::from_secs(5), uploads)
            .await
            .expect("the server reads");
        while !peer.ended.contains(&(large + 30)) {
            peer.read().await;
        }
    });
}

/// Gives small windows once 6,000 bytes are taken.
struct Shrinking(usize);

impl crate::h2::ReceivePolicy for Shrinking {
    fn windows(&mut self, now: crate::h2::ReceiveState) -> crate::h2::ReceiveWindows {
        self.0 += now.taken;
        crate::h2::ReceiveWindows {
            connection: 1 << 20,
            stream: if self.0 >= 6_000 { 5_000 } else { 65_535 },
            beyond: 0,
        }
    }

    fn guard(&self) -> Arc<dyn std::any::Any + Send + Sync> {
        Arc::new(())
    }
}

/// What was taken before the windows shrank was too little to say then.
#[test]
fn a_smaller_window_does_not_leave_credit_behind() {
    with_policy(
        WINDOW,
        Some(Box::new(Shrinking(0))),
        |mut peer| async move {
            let id = peer.open("/read", None).await;
            peer.send(id, 1, 6_000, 0).await;
            zincio::time::sleep(Duration::from_millis(20)).await;
            peer.open("/unread", None).await;
            while peer.initial != 5_000 {
                peer.read().await;
            }
            while peer.streams[&id] < 4_000 {
                peer.read().await;
            }
        },
    );
}

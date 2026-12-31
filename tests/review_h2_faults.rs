//! Faults found in the review of the edge's fork: each test fails on edge-2026-12-30b.

#![cfg(feature = "h2")]

use std::{convert::Infallible, pin::Pin, time::Duration};

use bytes::Bytes;
use http::{HeaderMap, Request, Response};
use http_body::Frame;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, StreamBody};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const GOAWAY: u8 = 7;
const WINDOW_UPDATE: u8 = 8;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;
/// GET, https, `:authority: a` without indexing, then `:path` of one letter.
const GET: &[u8] = b"\x82\x87\x01\x01a";

type Body = UnsyncBoxBody<Bytes, Infallible>;

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
    frame.extend([kind, flags]);
    frame.extend(stream.to_be_bytes());
    frame.extend(payload);
    frame
}

fn get(stream: u32, path: &str, rest: &[u8]) -> Vec<u8> {
    let path = [&[0x04, path.len() as u8], path.as_bytes()].concat();
    let block = [GET, &path, rest].concat();
    frame(HEADERS, END_HEADERS | END_STREAM, stream, &block)
}

/// `name: value`, put in the table.
fn indexed(name: &str, value: &str) -> Vec<u8> {
    let mut field = vec![0x40, name.len() as u8];
    field.extend(name.as_bytes());
    field.push(value.len() as u8);
    field.extend(value.as_bytes());
    field
}

fn full(data: impl Into<Bytes>) -> Body {
    Full::new(data.into()).boxed_unsync()
}

/// `/wait` never answers, `/trailers` has 100,000 bytes and a trailer, `/x` gives `x-a` back.
async fn handle(request: Request<Incoming>) -> Result<Response<Body>, std::io::Error> {
    Ok(Response::new(match request.uri().path() {
        "/wait" => std::future::pending().await,
        "/trailers" => {
            let mut trailers = HeaderMap::new();
            trailers.insert("x-end", "yes".parse().unwrap());
            let frames: [Result<_, Infallible>; 2] = [
                Ok(Frame::data(Bytes::from(vec![7; 100_000]))),
                Ok(Frame::trailers(trailers)),
            ];
            StreamBody::new(futures_util::stream::iter(frames)).boxed_unsync()
        }
        _ => full(
            request
                .headers()
                .get("x-a")
                .map_or(Bytes::from_static(b"none"), |v| {
                    Bytes::copy_from_slice(v.as_bytes())
                }),
        ),
    }))
}

struct Client {
    io: DuplexStream,
}

impl Client {
    async fn send(&mut self, frames: &[u8]) {
        self.io.write_all(frames).await.unwrap();
        zincio::time::sleep(Duration::from_millis(50)).await;
    }

    /// The next frame but SETTINGS: kind, flags, stream, payload. `None` after half a second.
    async fn next(&mut self) -> Option<(u8, u8, u32, Vec<u8>)> {
        loop {
            let mut head = [0; 9];
            zincio::time::timeout(Duration::from_millis(500), self.io.read_exact(&mut head))
                .await
                .ok()?
                .ok()?;
            let len = u32::from_be_bytes([0, head[0], head[1], head[2]]);
            let mut payload = vec![0; len as usize];
            self.io.read_exact(&mut payload).await.ok()?;
            let stream = u32::from_be_bytes([head[5], head[6], head[7], head[8]]);
            if head[3] != SETTINGS {
                return Some((head[3], head[4], stream, payload));
            }
        }
    }

    /// The DATA of `stream`, or what ended it or the connection instead.
    async fn answer(&mut self, stream: u32) -> Result<Vec<u8>, String> {
        let mut data = Vec::new();
        while let Some((kind, flags, on, payload)) = self.next().await {
            match kind {
                GOAWAY => {
                    let code = payload[7];
                    return Err(format!(
                        "GOAWAY {code}: {}",
                        String::from_utf8_lossy(&payload[8..])
                    ));
                }
                RST_STREAM if on == stream => return Err(format!("reset {}", payload[3])),
                DATA if on == stream => data.extend(payload),
                _ => {}
            }
            if on == stream && kind <= HEADERS && flags & END_STREAM != 0 {
                return Ok(data);
            }
        }
        Err("no answer".into())
    }
}

fn with_client<F>(options: Http2Options, test: impl FnOnce(Client) -> F + 'static)
where
    F: std::future::Future<Output = ()> + 'static,
{
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (io, server) = tokio::io::duplex(1 << 20);
            zincio::spawn(async move {
                let _ = Http2::new(server, options)
                    .handle(|request| {
                        Box::pin(handle(request)) as Pin<Box<dyn std::future::Future<Output = _>>>
                    })
                    .await;
            });
            let mut client = Client { io };
            let mut head = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
            head.extend(frame(SETTINGS, 0, 0, &[]));
            client.send(&head).await;
            test(client).await;
        });
}

/// `StreamMsg::Trailers` is written at once, ahead of the DATA that waits for the window.
#[test]
fn trailers_wait_for_the_data_before_them() {
    with_client(Http2Options::default(), |mut client| async move {
        client.send(&get(1, "/trailers", b"")).await;
        let (mut got, mut opened) = (0, false);
        while let Some((kind, flags, _, payload)) = client.next().await {
            if kind == DATA {
                got += payload.len();
            }
            if flags & END_STREAM != 0 && kind <= HEADERS {
                break;
            }
            if got == 65_535 && !opened {
                opened = true;
                let more = 1_000_000u32.to_be_bytes();
                let updates = [frame(WINDOW_UPDATE, 0, 0, &more), frame(WINDOW_UPDATE, 0, 1, &more)];
                client.send(&updates.concat()).await;
            }
        }
        assert_eq!(got, 100_000, "the response ended early");
    });
}

/// The block of a refused stream has to be decoded all the same (RFC 9113 Section 4.3).
#[test]
fn a_refused_stream_keeps_the_header_table_in_step() {
    with_client(
        Http2Options::default().max_concurrent_streams(1),
        |mut client| async move {
            let mut frames = get(1, "/wait", &indexed("x-a", "first"));
            frames.extend(get(3, "/x", &indexed("x-a", "second")));
            frames.extend(frame(RST_STREAM, 0, 1, &[0, 0, 0, 8]));
            client.send(&frames).await;
            // Entry 62: the last one put in the table.
            client.send(&get(5, "/x", &[0x80 | 62])).await;
            let answer = client.answer(5).await.map(|a| String::from_utf8(a).unwrap());
            assert_eq!(answer.as_deref(), Ok("second"));
        },
    );
}

/// The rest of a header list that is too large still goes into the table.
#[test]
fn a_header_list_that_is_too_large_keeps_the_table_in_step() {
    with_client(
        Http2Options::default().max_header_list_size(300),
        |mut client| async move {
            let long = "v".repeat(120);
            let mut rest = indexed("x-a", "first");
            for name in ["x-b", "x-c", "x-d"] {
                rest.extend(indexed(name, &long));
            }
            rest.extend(indexed("x-a", "second"));
            client.send(&get(1, "/x", &rest)).await;
            client.send(&get(3, "/x", &[0x80 | 62])).await;
            let answer = client.answer(3).await.map(|a| String::from_utf8(a).unwrap());
            assert_eq!(answer.as_deref(), Ok("second"));
        },
    );
}

/// 21 cancelled requests, then a quiet time in which the budget has refilled.
#[test]
fn the_reset_budget_refills_before_it_is_looked_at() {
    with_client(Http2Options::default(), |mut client| async move {
        let mut frames = Vec::new();
        for stream in (1..43).step_by(2) {
            frames.extend(get(stream, "/wait", b""));
            frames.extend(frame(RST_STREAM, 0, stream, &[0, 0, 0, 8]));
        }
        client.send(&frames).await;
        zincio::time::sleep(Duration::from_secs(2)).await;
        let mut frames = get(43, "/wait", b"");
        frames.extend(frame(RST_STREAM, 0, 43, &[0, 0, 0, 8]));
        frames.extend(get(45, "/x", b""));
        client.send(&frames).await;
        assert_eq!(client.answer(45).await, Ok(b"none".to_vec()));
    });
}

/// Trailers of an upload that was answered before it ended are no new stream.
#[test]
fn trailers_after_an_early_answer_leave_the_connection_open() {
    with_client(Http2Options::default(), |mut client| async move {
        // POST /x, answered without reading.
        let block = b"\x83\x87\x01\x01a\x04\x02/x";
        client.send(&frame(HEADERS, END_HEADERS, 1, block)).await;
        assert_eq!(client.answer(1).await, Ok(b"none".to_vec()));
        let trailers = b"\x00\x01t\x01v";
        let mut frames = frame(HEADERS, END_HEADERS | END_STREAM, 1, trailers);
        frames.extend(get(3, "/x", b""));
        client.send(&frames).await;
        assert_eq!(client.answer(3).await, Ok(b"none".to_vec()));
    });
}

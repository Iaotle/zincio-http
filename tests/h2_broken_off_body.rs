//! Only END_STREAM finishes a request body (RFC 9113 Section 8.1): one that breaks off
//! before it ends with an error.

#![cfg(feature = "h2")]

use std::{io::ErrorKind, time::Duration};

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::{BodyExt, Empty};
use tokio::io::AsyncWriteExt;
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;
const CANCEL: [u8; 4] = [0, 0, 0, 8];

fn frame(kind: u8, flags: u8, stream: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![0, 0, payload.len() as u8, kind, flags, 0, 0, 0, stream];
    frame.extend_from_slice(payload);
    frame
}

/// Sends a POST and `then`, one write each, and closes the connection at the end of them if
/// `close`. Gives back the bytes and trailer sections the handler read, and how the body ended.
fn upload(then: &[Vec<u8>], close: bool) -> (usize, usize, Result<(), ErrorKind>) {
    let then = then.to_vec();
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (mut client, server_io) = tokio::io::duplex(1 << 16);
            let (seen_tx, seen_rx) = kanal::bounded_async(1);
            zincio::spawn(async move {
                let _ = Http2::new(server_io, Http2Options::default())
                    .handle(move |request: Request<Incoming>| {
                        // Not in the handler, which a reset ends.
                        let seen_tx = seen_tx.clone();
                        zincio::spawn(async move {
                            let mut body = request.into_body();
                            let (mut bytes, mut trailers) = (0, 0);
                            let end = loop {
                                match body.frame().await {
                                    None => break Ok(()),
                                    Some(Err(e)) => break Err(e.kind()),
                                    Some(Ok(frame)) => match frame.into_data() {
                                        Ok(data) => bytes += data.len(),
                                        Err(_) => trailers += 1,
                                    },
                                }
                            };
                            assert!(body.frame().await.is_none(), "a frame after the end");
                            let _ = seen_tx.send((bytes, trailers, end)).await;
                        });
                        std::future::pending::<Result<Response<Empty<Bytes>>, std::io::Error>>()
                    })
                    .await;
            });

            let mut head = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
            head.extend(frame(SETTINGS, 0, 0, &[]));
            // POST, https, /, and `:authority: a`.
            head.extend(frame(HEADERS, END_HEADERS, 1, b"\x83\x87\x84\x41\x01a"));
            client.write_all(&head).await.unwrap();
            for frames in then {
                client.write_all(&frames).await.unwrap();
                zincio::time::sleep(Duration::from_millis(50)).await;
            }
            let client = (!close).then_some(client);
            let seen = zincio::time::timeout(Duration::from_secs(5), seen_rx.recv())
                .await
                .expect("the body ends")
                .unwrap();
            drop(client);
            seen
        })
}

const BROKEN_OFF: Result<(), ErrorKind> = Err(ErrorKind::UnexpectedEof);

#[test]
fn a_closed_connection_breaks_the_body_off() {
    let seen = upload(&[frame(DATA, 0, 1, b"half")], true);
    assert_eq!(seen, (4, 0, BROKEN_OFF));
}

#[test]
fn a_reset_right_after_data_breaks_the_body_off() {
    let frames = [frame(DATA, 0, 1, b"half"), frame(RST_STREAM, 0, 1, &CANCEL)].concat();
    assert_eq!(upload(&[frames], false), (4, 0, BROKEN_OFF));
}

#[test]
fn a_later_reset_breaks_the_body_off() {
    let frames = [frame(DATA, 0, 1, b"half"), frame(RST_STREAM, 0, 1, &CANCEL)];
    assert_eq!(upload(&frames, false), (4, 0, BROKEN_OFF));
}

#[test]
fn a_finished_body_ends_cleanly() {
    let frames = [
        frame(DATA, 0, 1, b"half"),
        frame(DATA, END_STREAM, 1, b"half"),
    ];
    assert_eq!(upload(&frames, true), (8, 0, Ok(())));
}

#[test]
fn a_reset_after_the_end_leaves_the_body_whole() {
    let frames = [
        frame(DATA, END_STREAM, 1, b"all"),
        frame(RST_STREAM, 0, 1, &CANCEL),
    ]
    .concat();
    assert_eq!(upload(&[frames], false), (3, 0, Ok(())));
}

#[test]
fn a_body_with_trailers_ends_cleanly() {
    let frames = [
        frame(DATA, 0, 1, b"all"),
        frame(HEADERS, END_HEADERS | END_STREAM, 1, b"\x00\x01t\x01v"),
    ];
    assert_eq!(upload(&frames, true), (3, 1, Ok(())));
}

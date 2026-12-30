//! Only END_STREAM ends the client's side of an extended CONNECT (RFC 9113 Section 8.5):
//! a tunnel that breaks off before it gives its reader an error.

#![cfg(feature = "h2")]

use std::{io::ErrorKind, time::Duration};

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Empty;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;
const CANCEL: [u8; 4] = [0, 0, 0, 8];

fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let stream = u8::from(kind != SETTINGS);
    let mut frame = vec![0, 0, payload.len() as u8, kind, flags, 0, 0, 0, stream];
    frame.extend_from_slice(payload);
    frame
}

/// Opens a tunnel, sends `then`, and closes the connection after it if `close`. Gives back what
/// the handler read, and how its reading ended. With `shut_first` it closes its own side before.
fn tunnel(then: &[u8], close: bool, shut_first: bool) -> (Vec<u8>, Result<(), ErrorKind>) {
    let then = then.to_vec();
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (mut client, server_io) = tokio::io::duplex(1 << 16);
            let (seen_tx, seen_rx) = kanal::bounded_async(1);
            zincio::spawn(async move {
                let options = Http2Options::default().enable_connect_protocol(true);
                let _ = Http2::new(server_io, options)
                    .handle(move |mut request: Request<Incoming>| {
                        let seen_tx = seen_tx.clone();
                        let upgrade = zincio_http::prepare_upgrade(&mut request).unwrap();
                        zincio::spawn(async move {
                            let mut tunnel = upgrade.await.unwrap();
                            if shut_first {
                                tunnel.shutdown().await.unwrap();
                            }
                            let (mut read, mut buf) = (Vec::new(), [0; 64]);
                            let end = loop {
                                match tunnel.read(&mut buf).await {
                                    Ok(0) => break Ok(()),
                                    Ok(n) => read.extend_from_slice(&buf[..n]),
                                    Err(e) => break Err(e.kind()),
                                }
                            };
                            let _ = seen_tx.send((read, end)).await;
                        });
                        let mut response = Response::new(Empty::<Bytes>::new());
                        *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
                        std::future::ready(Ok::<_, std::io::Error>(response))
                    })
                    .await;
            });

            let mut head = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
            head.extend(frame(SETTINGS, 0, &[]));
            // CONNECT with `:protocol: websocket`, https, / and `:authority: a`.
            let request = b"\x02\x07CONNECT\x00\x09:protocol\x09websocket\x87\x84\x41\x01a";
            head.extend(frame(HEADERS, END_HEADERS, request));
            client.write_all(&head).await.unwrap();
            zincio::time::sleep(Duration::from_millis(50)).await;
            client.write_all(&then).await.unwrap();
            zincio::time::sleep(Duration::from_millis(50)).await;
            let client = (!close).then_some(client);
            let seen = zincio::time::timeout(Duration::from_secs(5), seen_rx.recv())
                .await
                .expect("the tunnel ends")
                .unwrap();
            drop(client);
            seen
        })
}

const BROKEN_OFF: Result<(), ErrorKind> = Err(ErrorKind::ConnectionReset);

#[test]
fn a_reset_breaks_the_tunnel_off_after_its_data() {
    let frames = [frame(DATA, 0, b"last"), frame(RST_STREAM, 0, &CANCEL)].concat();
    assert_eq!(
        tunnel(&frames, false, false),
        (b"last".to_vec(), BROKEN_OFF)
    );
}

#[test]
fn a_closed_connection_breaks_the_tunnel_off() {
    let seen = tunnel(&frame(DATA, 0, b"last"), true, false);
    assert_eq!(seen, (b"last".to_vec(), BROKEN_OFF));
}

#[test]
fn a_tunnel_the_client_ends_ends_cleanly() {
    let frames = [
        frame(DATA, END_STREAM, b"last"),
        frame(RST_STREAM, 0, &CANCEL),
    ];
    assert_eq!(tunnel(&frames[0], false, false), (b"last".to_vec(), Ok(())));
    assert_eq!(
        tunnel(&frames.concat(), true, false),
        (b"last".to_vec(), Ok(()))
    );
}

#[test]
fn a_tunnel_the_server_ended_first_ends_cleanly() {
    assert_eq!(tunnel(&[], false, true), (Vec::new(), Ok(())));
}

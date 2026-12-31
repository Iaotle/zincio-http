use super::*;
use crate::h2::codec::Setting;
use crate::h2::error::Reason;
use crate::h2::hpack::{Encoder, Header as HpackHeader};
use crate::h2::stream::StreamMsg;

/// Runs a connection against a scripted peer over an in-memory
/// duplex stream and collects the server's reply bytes.
#[inline]
fn run_connection(
    preface: &[u8],
    frames: &[u8],
    preface_timeout: Option<Duration>,
    idle_timeout: Option<Duration>,
) -> Vec<u8> {
    run_connection_with(
        preface,
        frames,
        preface_timeout,
        ConnectionOptions {
            idle_timeout,
            ..Default::default()
        },
    )
}

/// Like [`run_connection`], with full control over connection options.
#[inline]
fn run_connection_with(
    preface: &[u8],
    frames: &[u8],
    preface_timeout: Option<Duration>,
    opts: ConnectionOptions,
) -> Vec<u8> {
    let script: Vec<u8> = [preface, frames].concat();
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (client_end, server_end) = tokio::io::duplex(1 << 16);
            let script = script;

            let server = zincio::spawn(async move {
                let conn = Connection::new(server_end, preface_timeout, None);
                let _ = conn
                    .handle(
                        Arc::new(|_| {
                            std::future::pending::<Result<Response<Incoming>, std::io::Error>>()
                        }),
                        opts,
                    )
                    .await;
            });

            let mut client = client_end;
            tokio::io::AsyncWriteExt::write_all(&mut client, &script)
                .await
                .expect("write script");
            zincio::time::sleep(Duration::from_millis(50)).await;

            let mut reply = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                // The server answers in one burst and then waits for
                // our EOF; give up after a short idle gap instead of
                // blocking on the half-open duplex.
                let read = zincio::time::timeout(
                    Duration::from_millis(100),
                    tokio::io::AsyncReadExt::read(&mut client, &mut buf),
                )
                .await;
                match read {
                    Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                    Ok(Ok(n)) => reply.extend_from_slice(&buf[..n]),
                }
            }
            // Close our half so the server sees EOF and exits.
            drop(client);
            zincio::time::timeout(Duration::from_secs(2), server)
                .await
                .expect("server did not finish");
            reply
        })
}

#[inline]
fn decode_frames(wire: &[u8]) -> Vec<Frame> {
    let mut decoder = FrameDecoder::new(DEFAULT_MAX_FRAME_SIZE);
    decoder.extend(wire);
    let mut frames = Vec::new();
    while let Some(frame) = decoder.next_frame().expect("reply decode") {
        frames.push(frame);
    }
    frames
}

#[inline]
pub(super) fn client_script(writer: impl FnOnce(&mut FrameWriter, &mut Vec<u8>)) -> Vec<u8> {
    let mut script = Vec::new();
    FrameWriter::new(DEFAULT_MAX_FRAME_SIZE).write_settings(&mut script, &[]);
    writer(&mut FrameWriter::new(DEFAULT_MAX_FRAME_SIZE), &mut script);
    script
}

#[test]
fn valid_preface_completes_handshake() {
    let reply = run_connection(
        CLIENT_PREFACE,
        &client_script(|_, _| {}),
        Some(Duration::from_secs(5)),
        None,
    );
    let decoded = decode_frames(&reply);

    // The server's connection preface: its own SETTINGS.
    assert!(matches!(
        decoded.first(),
        Some(Frame::Settings { ack: false, .. })
    ));
    // The client's SETTINGS is acknowledged.
    assert!(decoded
        .iter()
        .any(|f| matches!(f, Frame::Settings { ack: true, .. })));
}

#[test]
fn invalid_preface_answers_goaway_protocol_error() {
    let reply = run_connection(
        b"INVALID CONNECTION PREFACE!!",
        &[],
        Some(Duration::from_secs(5)),
        None,
    );
    let decoded = decode_frames(&reply);
    assert_eq!(decoded.len(), 1);
    assert!(matches!(
        &decoded[0],
        Frame::GoAway {
            error_code: 0x01,
            ..
        }
    ));
}

#[test]
fn settings_are_applied_and_acked() {
    let reply = run_connection(
        CLIENT_PREFACE,
        &client_script(|writer, script| {
            writer.write_settings(
                script,
                &[
                    Setting {
                        id: 0x01,
                        value: 16_384,
                    },
                    Setting { id: 0x02, value: 0 },
                    Setting {
                        id: 0x04,
                        value: 1_048_576,
                    },
                    Setting {
                        id: 0x05,
                        value: 32_768,
                    },
                    Setting {
                        id: 0x06,
                        value: 65_536,
                    },
                    Setting { id: 0x63, value: 7 }, // unknown: ignored
                ],
            );
        }),
        Some(Duration::from_secs(5)),
        None,
    );
    let decoded = decode_frames(&reply);
    // One ACK per non-ACK SETTINGS frame, in order.
    let acks: Vec<&Frame> = decoded
        .iter()
        .filter(|f| matches!(f, Frame::Settings { ack: true, .. }))
        .collect();
    assert_eq!(acks.len(), 2);
}

#[test]
fn settings_ack_with_payload_is_connection_error() {
    let bad = [
        0x00, 0x00, 0x06, 0x04, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00,
    ];
    let mut frames = client_script(|_, _| {});
    frames.extend_from_slice(&bad);
    let reply = run_connection(CLIENT_PREFACE, &frames, Some(Duration::from_secs(5)), None);
    let decoded = decode_frames(&reply);
    // Invalid SETTINGS frame: reject with GOAWAY.
    assert!(matches!(
        decoded.last().and_then(|f| match f {
            Frame::GoAway { error_code, .. } => Some(*error_code),
            _ => None,
        }),
        Some(0x06) // FRAME_SIZE_ERROR
    ));
}

#[test]
fn ping_is_echoed() {
    let reply = run_connection(
        CLIENT_PREFACE,
        &client_script(|writer, script| {
            writer.write_ping(script, &[1, 2, 3, 4, 5, 6, 7, 8]);
        }),
        Some(Duration::from_secs(5)),
        None,
    );
    let decoded = decode_frames(&reply);
    assert!(decoded.iter().any(|f| matches!(
        f,
        Frame::Ping { ack: true, payload } if *payload == [1, 2, 3, 4, 5, 6, 7, 8]
    )));
}

#[test]
fn goaway_from_peer_ends_connection() {
    let mut script = client_script(|_, _| {});
    FrameWriter::new(DEFAULT_MAX_FRAME_SIZE).write_goaway(&mut script, 0, 0x00, b"bye");

    let reply = run_connection(CLIENT_PREFACE, &script, Some(Duration::from_secs(5)), None);
    let decoded = decode_frames(&reply);
    // The peer's GOAWAY draws no reply beyond the SETTINGS
    // exchange; the server closes quietly.
    assert!(!decoded.iter().any(|f| matches!(f, Frame::GoAway { .. })));
}

#[test]
fn idle_timeout_closes_connection() {
    let reply = run_connection(
        CLIENT_PREFACE,
        &client_script(|_, _| {}),
        Some(Duration::from_secs(5)),
        Some(Duration::from_millis(30)),
    );
    let decoded = decode_frames(&reply);

    // The idle timeout sends GOAWAY.
    assert!(decoded.iter().any(|f| matches!(f, Frame::GoAway { .. })));
}

#[test]
fn window_update_overflow_is_connection_error() {
    // A WINDOW_UPDATE that pushes the connection window past 2^31-1
    // is a FLOW_CONTROL_ERROR connection error (RFC 9113 6.9.1).
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.handle_window_update(0, 0x7fff_ffff);
    let decoded = decode_frames(&conn.out);
    assert!(decoded.iter().any(|f| matches!(
        f,
        Frame::GoAway { error_code, .. } if *error_code == Reason::FlowControlError.code()
    )));
}

#[test]
fn stream_window_update_overflow_is_stream_error() {
    // A WINDOW_UPDATE that overflows a single stream's window is a
    // RST_STREAM with FLOW_CONTROL_ERROR (RFC 9113 6.9.1).
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    // Open a stream so it has a flow-control window.
    let (reset_tx, _) = kanal::bounded_async::<u32>(1);
    let (_, msg_rx) = kanal::bounded_async::<StreamMsg>(1);
    conn.streams
        .insert(1, StreamEntry::new(reset_tx, msg_rx, None));
    conn.handle_window_update(1, 0x7fff_ffff);
    let decoded = decode_frames(&conn.out);
    assert!(decoded.iter().any(|f| matches!(
            f,
            Frame::Reset { stream_id, error_code } if *stream_id == 1 && *error_code == Reason::FlowControlError.code()
        )));
}

#[test]
fn graceful_shutdown_queues_goaway() {
    // Cancelling the shutdown token sends GOAWAY (NO_ERROR) and the
    // connection drains in-flight streams before the final GOAWAY.
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async {
            let (_client, server) = tokio::io::duplex(1 << 16);
            let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
            conn.begin_graceful_shutdown();
            assert!(conn.graceful);
            conn.finish_graceful_shutdown();
            let decoded = decode_frames(&conn.out);
            let codes: Vec<u32> = decoded
                .iter()
                .filter_map(|f| match f {
                    Frame::GoAway { error_code, .. } => Some(*error_code),
                    _ => None,
                })
                .collect();
            assert_eq!(codes, vec![Reason::NoError.code(), Reason::NoError.code()]);
        });
}

/// A header block carrying only `:method`: decodes fine but fails
/// request parsing, so the server answers with RST_STREAM
/// PROTOCOL_ERROR (RFC 9113 Section 8.1.1).
#[inline]
fn malformed_request_block() -> Vec<u8> {
    let mut encoder = Encoder::new(4096);
    let mut block = Vec::new();
    encoder.encode(&[HpackHeader::new(":method", "GET")], &mut block);
    block
}

#[test]
fn local_reset_budget_closes_with_enhance_your_calm() {
    // A peer whose protocol errors would force more RST_STREAM frames
    // than the budget allows must cost the connection: GOAWAY with
    // ENHANCE_YOUR_CALM (RFC 9113 Section 10.5.2).
    let block = malformed_request_block();
    let script = [client_script(|w, out| {
        for id in [1u32, 3, 5, 7] {
            w.write_headers(out, id, false, true, None, &block);
        }
    })]
    .concat();
    let reply = run_connection_with(
        CLIENT_PREFACE,
        &script,
        Some(Duration::from_secs(5)),
        ConnectionOptions {
            max_local_error_reset_streams: Some(2),
            ..Default::default()
        },
    );
    let decoded = decode_frames(&reply);
    let count = |pred: fn(&Frame) -> bool| decoded.iter().filter(|f| pred(f)).count();
    // Two resets fit the budget; the third error closes the connection.
    assert_eq!(count(|f| matches!(f, Frame::Reset { .. })), 2);
    assert_eq!(
        count(|f| matches!(
            f,
            Frame::GoAway { error_code, .. } if *error_code == Reason::EnhanceYourCalm.code()
        )),
        1,
        "expected ENHANCE_YOUR_CALM GOAWAY, got {decoded:?}"
    );
}

#[test]
fn local_reset_budget_can_be_disabled() {
    // With the budget disabled, protocol errors only ever cost their
    // own streams: one RST_STREAM per error, no GOAWAY.
    let block = malformed_request_block();
    let script = [client_script(|w, out| {
        for id in [1u32, 3, 5, 7, 9] {
            w.write_headers(out, id, false, true, None, &block);
        }
    })]
    .concat();
    let reply = run_connection_with(
        CLIENT_PREFACE,
        &script,
        Some(Duration::from_secs(5)),
        ConnectionOptions {
            max_local_error_reset_streams: None,
            ..Default::default()
        },
    );
    let decoded = decode_frames(&reply);
    assert!(
        decoded.iter().all(|f| !matches!(f, Frame::GoAway { .. })),
        "no GOAWAY expected, got {decoded:?}"
    );
    assert!(matches!(
        decoded.last(),
        Some(Frame::Reset { stream_id: 9, .. })
    ));
}

/// Injects a stream entry that is open but not yet dispatched (the
/// peer's HEADERS arrived but the request was not accepted), the state
/// a pending-accept reset arrives in.
#[inline]
fn inject_pending_stream(conn: &mut Connection<tokio::io::DuplexStream>, id: u32) {
    let (reset_tx, _) = kanal::bounded_async::<u32>(1);
    let (_, msg_rx) = kanal::bounded_async::<StreamMsg>(1);
    conn.streams
        .insert(id, StreamEntry::new(reset_tx, msg_rx, None));
}

#[test]
fn pending_accept_reset_budget_closes_with_enhance_your_calm() {
    // A peer that opens streams and resets them before their request
    // was dispatched churns through the pending-accept budget (RFC
    // 9113 Section 10.5.2): on exceeding it the connection closes
    // with ENHANCE_YOUR_CALM.
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_pending_accept_reset_streams = Some(2);
    for id in [1u32, 3, 5, 7] {
        inject_pending_stream(&mut conn, id);
        conn.handle_reset_frame(id, Reason::Cancel.code());
    }
    let decoded = decode_frames(&conn.out);
    assert!(
        decoded.iter().any(|f| matches!(
            f,
            Frame::GoAway { error_code, .. } if *error_code == Reason::EnhanceYourCalm.code()
        )),
        "expected ENHANCE_YOUR_CALM GOAWAY, got {decoded:?}"
    );
    // The two in-budget resets were handled normally; the third must
    // not have reset anything further.
    assert_eq!(count_resets(&decoded), 0);
}

#[test]
fn pending_accept_reset_budget_refills_before_it_is_compared() {
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_pending_accept_reset_streams = Some(2);
    // A burst that used up the budget, ten seconds ago.
    conn.pending_accept_resets = 2.0;
    conn.pending_accept_since = std::time::Instant::now()
        .checked_sub(Duration::from_secs(10))
        .expect("the clock is older than ten seconds");
    inject_pending_stream(&mut conn, 1);
    conn.handle_reset_frame(1, Reason::Cancel.code());
    assert!(!conn.closing, "{:?}", conn.connection_error);
    assert_eq!(conn.pending_accept_resets, 1.0);
}

#[test]
fn pending_accept_reset_budget_can_be_disabled() {
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_pending_accept_reset_streams = None;
    for id in [1u32, 3, 5, 7, 9] {
        inject_pending_stream(&mut conn, id);
        conn.handle_reset_frame(id, Reason::Cancel.code());
    }
    let decoded = decode_frames(&conn.out);
    assert!(
        decoded.iter().all(|f| !matches!(f, Frame::GoAway { .. })),
        "no GOAWAY expected, got {decoded:?}"
    );
}

#[inline]
fn count_resets(decoded: &[Frame]) -> usize {
    decoded
        .iter()
        .filter(|f| matches!(f, Frame::Reset { .. }))
        .count()
}

/// A minimal valid GET field block (dispatches instead of resetting).
#[inline]
fn valid_get_block() -> Vec<u8> {
    let mut encoder = Encoder::new(4096);
    let mut block = Vec::new();
    encoder.encode(
        &[
            HpackHeader::new(":method", "GET"),
            HpackHeader::new(":scheme", "http"),
            HpackHeader::new(":path", "/"),
            HpackHeader::new(":authority", "x"),
        ],
        &mut block,
    );
    block
}

/// Injects a dispatched-but-unresponded stream (the rapid-reset state:
/// request accepted and task spawned, no final response yet).
#[inline]
fn inject_dispatched_stream(conn: &mut Connection<tokio::io::DuplexStream>, id: u32) {
    inject_pending_stream(conn, id);
    if let Some(entry) = conn.streams.get_mut(&id) {
        entry.request_started = true;
        // response_started stays false: the handler has not responded.
    }
}

/// Injects a stream whose final response already started.
#[inline]
fn inject_responded_stream(conn: &mut Connection<tokio::io::DuplexStream>, id: u32) {
    inject_pending_stream(conn, id);
    if let Some(entry) = conn.streams.get_mut(&id) {
        entry.request_started = true;
        entry.response_started = true;
    }
}

#[test]
fn rapid_reset_after_dispatch_hits_budget() {
    let block = valid_get_block();
    let mut script = client_script(|_, _| {});
    {
        let writer = FrameWriter::new(DEFAULT_MAX_FRAME_SIZE);
        for id in [1u32, 3, 5, 7] {
            writer.write_headers(&mut script, id, true, true, None, &block);
            writer.write_reset(&mut script, id, Reason::Cancel.code());
        }
    }
    let reply = run_connection_with(
        CLIENT_PREFACE,
        &script,
        Some(Duration::from_secs(5)),
        ConnectionOptions {
            max_pending_accept_reset_streams: Some(2),
            ..Default::default()
        },
    );
    let decoded = decode_frames(&reply);
    assert!(
        decoded.iter().any(|f| matches!(
            f,
            Frame::GoAway { error_code, .. } if *error_code == Reason::EnhanceYourCalm.code()
        )),
        "expected ENHANCE_YOUR_CALM GOAWAY for rapid reset, got {decoded:?}"
    );
}

#[test]
fn dispatched_unresponded_reset_hits_budget_unit() {
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_pending_accept_reset_streams = Some(2);
    for id in [1u32, 3, 5, 7] {
        inject_dispatched_stream(&mut conn, id);
        conn.handle_reset_frame(id, Reason::Cancel.code());
    }
    let decoded = decode_frames(&conn.out);
    assert!(
        decoded.iter().any(|f| matches!(
            f,
            Frame::GoAway { error_code, .. } if *error_code == Reason::EnhanceYourCalm.code()
        )),
        "expected ENHANCE_YOUR_CALM GOAWAY, got {decoded:?}"
    );
}

#[test]
fn reset_after_response_started_does_not_hit_budget() {
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_pending_accept_reset_streams = Some(2);
    for id in [1u32, 3, 5, 7, 9] {
        inject_responded_stream(&mut conn, id);
        conn.handle_reset_frame(id, Reason::Cancel.code());
    }
    let decoded = decode_frames(&conn.out);
    assert!(
        decoded.iter().all(|f| !matches!(f, Frame::GoAway { .. })),
        "no GOAWAY expected for post-response resets, got {decoded:?}"
    );
    assert_eq!(conn.pending_accept_resets, 0.0);
}

#[test]
fn continuation_flood_is_reset_without_closing_connection() {
    let limit = 3usize;
    let writer = FrameWriter::new(DEFAULT_MAX_FRAME_SIZE);
    let mut script = Vec::new();
    writer.write_settings(&mut script, &[]);
    writer.write_headers(&mut script, 1, false, false, None, &[0x82]);

    // Two CONTINUATION frames stay within the budget (frames #2, #3).
    for _ in 0..2 {
        writer.write_continuation(&mut script, 1, false, &[0x82]);
    }

    // The third CONTINUATION exceeds the limit and triggers the reset.
    writer.write_continuation(&mut script, 1, false, &[0x82]);
    let reply = run_connection_with(
        CLIENT_PREFACE,
        &script,
        Some(Duration::from_secs(5)),
        ConnectionOptions {
            max_continuation_frames: limit,
            ..Default::default()
        },
    );

    let decoded = decode_frames(&reply);
    assert!(
        decoded.iter().any(|f| matches!(
            f,
            Frame::Reset {
                stream_id: 1,
                error_code,
            } if *error_code == Reason::ProtocolError.code()
        )),
        "expected RST_STREAM PROTOCOL_ERROR on the flooded stream, got {decoded:?}"
    );
    assert!(
        decoded.iter().all(|f| !matches!(f, Frame::GoAway { .. })),
        "connection must survive a single-stream flood, got {decoded:?}"
    );
}

#[test]
fn stream_error_callback_reports_malformed_request() {
    // A request that decodes but fails validation is a stream error
    // (RST_STREAM PROTOCOL_ERROR): the callback must observe it with the
    // stream id, while the connection itself stays open.
    let errors: std::sync::Arc<std::sync::Mutex<Vec<String>>> =
        std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let errors_clone = std::sync::Arc::clone(&errors);
    let block = malformed_request_block();
    let script: Vec<u8> = [
        CLIENT_PREFACE,
        &client_script(|w, out| {
            w.write_headers(out, 1, false, true, None, &block);
        }),
    ]
    .concat();
    let reply = zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (client_end, server_end) = tokio::io::duplex(1 << 16);
            let server = zincio::spawn(async move {
                let conn = Connection::new(server_end, Some(Duration::from_secs(5)), None)
                    .with_stream_error_callback(std::sync::Arc::new(
                        move |error: std::io::Error| {
                            errors_clone.lock().unwrap().push(error.to_string());
                        },
                    ));
                let _ = conn
                    .handle(
                        Arc::new(|_| {
                            std::future::pending::<Result<Response<Incoming>, std::io::Error>>()
                        }),
                        ConnectionOptions::default(),
                    )
                    .await;
            });

            let mut client = client_end;
            tokio::io::AsyncWriteExt::write_all(&mut client, &script)
                .await
                .expect("write script");
            zincio::time::sleep(Duration::from_millis(50)).await;

            let mut reply = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let read = zincio::time::timeout(
                    Duration::from_millis(100),
                    tokio::io::AsyncReadExt::read(&mut client, &mut buf),
                )
                .await;
                match read {
                    Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                    Ok(Ok(n)) => reply.extend_from_slice(&buf[..n]),
                }
            }
            drop(client);
            zincio::time::timeout(Duration::from_secs(2), server)
                .await
                .expect("server did not finish");
            reply
        });
    let decoded = decode_frames(&reply);
    assert!(
        decoded
            .iter()
            .any(|f| matches!(f, Frame::Reset { stream_id: 1, .. })),
        "expected RST_STREAM for stream 1, got {decoded:?}"
    );
    let errors = errors.lock().unwrap();
    assert_eq!(errors.len(), 1, "expected one stream error, got {errors:?}");
    assert!(
        errors[0].contains("stream 1"),
        "error must name the stream, got: {}",
        errors[0]
    );
}

#[test]
fn connection_error_is_returned_as_err() {
    // Invalid SETTINGS frame.
    let bad = [
        0x00, 0x00, 0x06, 0x04, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00,
    ];

    let mut frames = client_script(|_, _| {});
    frames.extend_from_slice(&bad);
    let script: Vec<u8> = [CLIENT_PREFACE, &frames].concat();
    let result = zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (client_end, server_end) = tokio::io::duplex(1 << 16);
            let server = zincio::spawn(async move {
                let conn = Connection::new(server_end, Some(Duration::from_secs(5)), None);
                conn.handle(
                    Arc::new(|_| {
                        std::future::pending::<Result<Response<Incoming>, std::io::Error>>()
                    }),
                    ConnectionOptions::default(),
                )
                .await
            });
            let mut client = client_end;
            tokio::io::AsyncWriteExt::write_all(&mut client, &script)
                .await
                .expect("write script");
            zincio::time::sleep(Duration::from_millis(50)).await;
            drop(client);
            zincio::time::timeout(Duration::from_secs(2), server)
                .await
                .expect("server did not finish")
        });
    let error = result.expect_err("expected a connection error, got Ok");
    assert!(
        error.to_string().contains("HTTP/2 connection error"),
        "got: {error}"
    );
}

#[test]
fn invalid_preface_is_returned_as_err() {
    let script: Vec<u8> = b"INVALID CONNECTION PREFACE!!".to_vec();
    let result = zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (client_end, server_end) = tokio::io::duplex(1 << 16);
            let server = zincio::spawn(async move {
                let conn = Connection::new(server_end, Some(Duration::from_secs(5)), None);
                conn.handle(
                    Arc::new(|_| {
                        std::future::pending::<Result<Response<Incoming>, std::io::Error>>()
                    }),
                    ConnectionOptions::default(),
                )
                .await
            });
            let mut client = client_end;
            tokio::io::AsyncWriteExt::write_all(&mut client, &script)
                .await
                .expect("write script");
            zincio::time::sleep(Duration::from_millis(50)).await;
            drop(client);
            zincio::time::timeout(Duration::from_secs(2), server)
                .await
                .expect("server did not finish")
        });
    let error = result.expect_err("expected a connection error, got Ok");
    assert!(
        error.to_string().contains("invalid connection preface"),
        "got: {error}"
    );
}

#[test]
fn complete_field_block_within_limit_is_not_reset() {
    // A normally-packed, bounded header block that spans several
    // CONTINUATION frames but stays under the limit must not be reset.
    let limit = 32usize;
    let mut encoder = Encoder::new(4096);
    let mut block = Vec::new();
    let fields = [
        HpackHeader::new(b":method".to_vec(), b"GET".to_vec()),
        HpackHeader::new(b":scheme".to_vec(), b"https".to_vec()),
        HpackHeader::new(b":authority".to_vec(), b"example.com".to_vec()),
        HpackHeader::new(b":path".to_vec(), b"/".to_vec()),
    ];
    encoder.encode(&fields, &mut block);

    let writer = FrameWriter::new(DEFAULT_MAX_FRAME_SIZE);
    let mut script = Vec::new();
    writer.write_settings(&mut script, &[]);
    let capacity = 3;
    let first = &block[..capacity.min(block.len())];
    writer.write_headers(&mut script, 1, false, false, None, first);
    let mut rest = &block[capacity.min(block.len())..];
    while rest.len() > capacity {
        writer.write_continuation(&mut script, 1, false, &rest[..capacity]);
        rest = &rest[capacity..];
    }
    writer.write_continuation(&mut script, 1, true, rest);
    let reply = run_connection_with(
        CLIENT_PREFACE,
        &script,
        Some(Duration::from_secs(5)),
        ConnectionOptions {
            max_continuation_frames: limit,
            ..Default::default()
        },
    );
    let decoded = decode_frames(&reply);
    assert!(
        decoded
            .iter()
            .all(|f| !matches!(f, Frame::Reset { stream_id: 1, .. })),
        "a bounded field block must not be reset, got {decoded:?}"
    );
}

#[test]
fn a_stream_closed_inside_its_trailers_leaves_the_connection_open() {
    // The answer ends the stream between the HEADERS frame of the trailers and
    // their CONTINUATION frame.
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    let trailers = b"\x40\x03x-t\x05value";
    inject_dispatched_stream(&mut conn, 1);
    conn.highest_stream_id = 1;

    // Through the codec, which knows that the block is open.
    let mut wire = Vec::new();
    let writer = FrameWriter::new(DEFAULT_MAX_FRAME_SIZE);
    writer.write_headers(&mut wire, 1, true, false, None, &trailers[..4]);
    conn.decoder.extend(&wire);
    conn.decoder.next_frame().expect("a valid frame");
    conn.handle_headers_frame(1, true, false, &trailers[..4]);

    conn.mark_closed(1);
    conn.streams.remove(&1);
    conn.handle_continuation(1, true, &trailers[4..]);
    assert!(!conn.closing, "{:?}", conn.connection_error);
    assert_eq!(newest_table_value(&mut conn), b"value");
}

#[test]
fn headers_on_a_closed_stream_whose_request_had_ended_are_a_connection_error() {
    // RFC 9113 Section 5.1.1: the peer uses a stream id a second time.
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    inject_dispatched_stream(&mut conn, 1);
    conn.highest_stream_id = 1;
    conn.streams.get_mut(&1).expect("stream 1").remote_ended = true;
    conn.mark_closed(1);
    conn.streams.remove(&1);
    conn.handle_headers_frame(1, true, true, &valid_get_block());
    assert!(conn.closing);
}

#[test]
fn frames_after_a_peer_goaway_are_answered_before_closing() {
    // RFC 9113 Section 6.8: a GOAWAY stops new streams, not the connection.
    let mut script = client_script(|_, _| {});
    let writer = FrameWriter::new(DEFAULT_MAX_FRAME_SIZE);
    writer.write_goaway(&mut script, 0, 0x00, b"bye");
    writer.write_ping(&mut script, b"h2spec  ");

    let reply = run_connection(CLIENT_PREFACE, &script, Some(Duration::from_secs(5)), None);
    let decoded = decode_frames(&reply);
    assert!(
        decoded.iter().any(|f| matches!(
            f,
            Frame::Ping { ack: true, payload } if payload == b"h2spec  "
        )),
        "{decoded:?}"
    );
}

#[test]
fn data_past_the_content_length_is_a_stream_error_at_once() {
    // RFC 9113 Section 8.1.1: the DATA frames must add up to `content-length`.
    let mut encoder = Encoder::new(4096);
    let mut block = Vec::new();
    encoder.encode(
        &[
            HpackHeader::new(":method", "POST"),
            HpackHeader::new(":scheme", "http"),
            HpackHeader::new(":path", "/"),
            HpackHeader::new(":authority", "x"),
            HpackHeader::new("content-length", "4"),
        ],
        &mut block,
    );
    let script = client_script(|writer, out| {
        writer.write_headers(out, 1, false, true, None, &block);
        writer.write_data(out, 1, false, b"test");
        writer.write_data(out, 1, false, b"test");
    });
    let reply = run_connection(CLIENT_PREFACE, &script, Some(Duration::from_secs(5)), None);
    let decoded = decode_frames(&reply);
    assert!(
        decoded.iter().any(|f| matches!(
            f,
            Frame::Reset { stream_id: 1, error_code } if *error_code == Reason::ProtocolError.code()
        )),
        "{decoded:?}"
    );
}

/// A POST whose handler answers 200 without reading the body, then what the server
/// wrote back.
fn answered_without_reading(script: &[u8]) -> Vec<Frame> {
    let script: Vec<u8> = [CLIENT_PREFACE, script].concat();
    let reply = zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (mut client, server_end) = tokio::io::duplex(1 << 16);
            let server = zincio::spawn(async move {
                let conn = Connection::new(server_end, Some(Duration::from_secs(5)), None);
                let _ = conn
                    .handle(
                        Arc::new(|request: Request<Incoming>| async move {
                            drop(request);
                            Ok::<_, std::io::Error>(Response::new(
                                http_body_util::Empty::<Bytes>::new(),
                            ))
                        }),
                        ConnectionOptions::default(),
                    )
                    .await;
            });
            tokio::io::AsyncWriteExt::write_all(&mut client, &script)
                .await
                .expect("write script");
            let mut reply = Vec::new();
            let mut buf = [0u8; 4096];
            while let Ok(Ok(n @ 1..)) = zincio::time::timeout(
                Duration::from_millis(100),
                tokio::io::AsyncReadExt::read(&mut client, &mut buf),
            )
            .await
            {
                reply.extend_from_slice(&buf[..n]);
            }
            drop(client);
            zincio::time::timeout(Duration::from_secs(2), server)
                .await
                .expect("server did not finish");
            reply
        });
    decode_frames(&reply)
}

fn post_block() -> Vec<u8> {
    let mut block = Vec::new();
    Encoder::new(4096).encode(
        &[
            HpackHeader::new(":method", "POST"),
            HpackHeader::new(":scheme", "http"),
            HpackHeader::new(":path", "/"),
            HpackHeader::new(":authority", "x"),
        ],
        &mut block,
    );
    block
}

/// Whether the reply has the response head for stream 1 and no reset of it.
fn answered(decoded: &[Frame]) -> bool {
    decoded.iter().any(|f| {
        matches!(
            f,
            Frame::Headers {
                stream_id: 1,
                end_stream: true,
                ..
            }
        )
    }) && !decoded
        .iter()
        .any(|f| matches!(f, Frame::Reset { stream_id: 1, .. }))
}

#[test]
fn a_body_the_handler_does_not_read_keeps_its_response() {
    // More DATA frames in one read than the body channel holds: the connection waits on
    // the ninth, the handler answers and drops the body, and the response is still to
    // be written when that send fails.
    let block = post_block();
    let script = client_script(|writer, out| {
        writer.write_headers(out, 1, false, true, None, &block);
        for _ in 0..40 {
            writer.write_data(out, 1, false, b"some of the body");
        }
        writer.write_data(out, 1, true, b"");
    });
    let decoded = answered_without_reading(&script);
    assert!(answered(&decoded), "{decoded:?}");
}

#[test]
fn trailers_the_handler_does_not_read_keep_their_response() {
    let block = post_block();
    let mut trailers = Vec::new();
    Encoder::new(4096).encode(&[HpackHeader::new("x-sum", "1")], &mut trailers);
    let script = client_script(|writer, out| {
        writer.write_headers(out, 1, false, true, None, &block);
        for _ in 0..8 {
            writer.write_data(out, 1, false, b"some of the body");
        }
        writer.write_headers(out, 1, true, true, None, &trailers);
    });
    let decoded = answered_without_reading(&script);
    assert!(answered(&decoded), "{decoded:?}");
}

#[test]
fn a_frame_the_body_gives_while_the_connection_writes_is_sent() {
    // The peer pings, in one read, more than the pipe back to it has room for (1 KiB, with
    // the start of the response in it), so the connection waits to
    // write. The body gives its last frame meanwhile and says nothing more: it has to go
    // out once the peer reads, with no other event to bring it along.
    let mut block = Vec::new();
    Encoder::new(4096).encode(
        &[
            HpackHeader::new(":method", "GET"),
            HpackHeader::new(":scheme", "http"),
            HpackHeader::new(":path", "/"),
            HpackHeader::new(":authority", "x"),
        ],
        &mut block,
    );
    let ask = client_script(|writer, out| writer.write_headers(out, 1, true, true, None, &block));
    let pings = {
        let mut out = Vec::new();
        for _ in 0..60 {
            FrameWriter::new(DEFAULT_MAX_FRAME_SIZE).write_ping(&mut out, b"are you?");
        }
        out
    };
    let reply = zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (mut client, server_end) = tokio::io::duplex(1 << 10);
            let (frames, body) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
            let body = std::sync::Mutex::new(Some(body));
            let server = zincio::spawn(async move {
                let conn = Connection::new(server_end, Some(Duration::from_secs(5)), None);
                let _ = conn
                    .handle(
                        Arc::new(move |_| {
                            let body = body.lock().unwrap().take().unwrap();
                            let body = futures_util::stream::unfold(body, |mut body| async {
                                let data = body.recv().await?;
                                Some((Ok::<_, std::io::Error>(http_body::Frame::data(data)), body))
                            });
                            let body = http_body_util::StreamBody::new(Box::pin(body));
                            std::future::ready(Ok::<_, std::io::Error>(Response::new(body)))
                        }),
                        ConnectionOptions::default(),
                    )
                    .await;
            });
            let pause = || zincio::time::sleep(Duration::from_millis(50));
            tokio::io::AsyncWriteExt::write_all(&mut client, &[CLIENT_PREFACE, &ask].concat())
                .await
                .expect("write request");
            frames.send(Bytes::from_static(b"first")).unwrap();
            pause().await;
            zincio::time::timeout(
                Duration::from_secs(2),
                tokio::io::AsyncWriteExt::write_all(&mut client, &pings),
            )
            .await
            .expect("the pings do not fit")
            .expect("write pings");
            pause().await;
            frames.send(Bytes::from_static(b"last")).unwrap();
            pause().await;
            let mut reply = Vec::new();
            let mut buf = [0u8; 4096];
            while let Ok(Ok(n @ 1..)) = zincio::time::timeout(
                Duration::from_millis(200),
                tokio::io::AsyncReadExt::read(&mut client, &mut buf),
            )
            .await
            {
                reply.extend_from_slice(&buf[..n]);
            }
            drop((client, frames));
            zincio::time::timeout(Duration::from_secs(2), server)
                .await
                .expect("server did not finish");
            reply
        });
    let decoded = decode_frames(&reply);
    let sent = |wanted: &[u8]| {
        decoded
            .iter()
            .any(|f| matches!(f, Frame::Data { data, .. } if data == wanted))
    };
    assert!(sent(b"first") && sent(b"last"), "{decoded:?}");
}

#[test]
fn a_body_that_ends_with_its_channel_full_is_sent() {
    // The head, the frames and the end of the body, all ready at once: for one of these
    // counts they fill the stream's channel, and the task's last message has to wait.
    let mut block = Vec::new();
    Encoder::new(4096).encode(
        &[
            HpackHeader::new(":method", "GET"),
            HpackHeader::new(":scheme", "http"),
            HpackHeader::new(":path", "/"),
            HpackHeader::new(":authority", "x"),
        ],
        &mut block,
    );
    let ask = client_script(|writer, out| writer.write_headers(out, 1, true, true, None, &block));
    let script: Vec<u8> = [CLIENT_PREFACE, &ask].concat();
    for count in 1..20 {
        let script = script.clone();
        let reply = zincio::RuntimeBuilder::new()
            .enable_timer(true)
            .build()
            .unwrap()
            .block_on(async move {
                let (mut client, server_end) = tokio::io::duplex(1 << 16);
                let server = zincio::spawn(async move {
                    let conn = Connection::new(server_end, Some(Duration::from_secs(5)), None);
                    let _ = conn
                        .handle(
                            Arc::new(move |_| {
                                let frames = (0..count).map(|_| {
                                    let data = Bytes::from_static(b"frame");
                                    Ok::<_, std::io::Error>(http_body::Frame::data(data))
                                });
                                let body = http_body_util::StreamBody::new(
                                    futures_util::stream::iter(frames),
                                );
                                std::future::ready(Ok::<_, std::io::Error>(Response::new(body)))
                            }),
                            ConnectionOptions::default(),
                        )
                        .await;
                });
                tokio::io::AsyncWriteExt::write_all(&mut client, &script)
                    .await
                    .expect("write request");
                let mut reply = Vec::new();
                let mut buf = [0u8; 4096];
                while let Ok(Ok(n @ 1..)) = zincio::time::timeout(
                    Duration::from_millis(100),
                    tokio::io::AsyncReadExt::read(&mut client, &mut buf),
                )
                .await
                {
                    reply.extend_from_slice(&buf[..n]);
                }
                drop(client);
                zincio::time::timeout(Duration::from_secs(2), server)
                    .await
                    .expect("server did not finish");
                reply
            });
        let decoded = decode_frames(&reply);
        let (mut bytes, mut ended) = (0, false);
        for frame in &decoded {
            if let Frame::Data {
                data, end_stream, ..
            } = frame
            {
                bytes += data.len();
                ended |= end_stream;
            }
        }
        assert!(
            bytes == count * b"frame".len() && ended,
            "a body of {count} frames: {decoded:?}"
        );
    }
}

/// `GET_WITHOUT_INDEXING`, then `name: value` put in the dynamic table.
fn get_block_indexing(name: &str, value: &str) -> Vec<u8> {
    let mut block = GET_WITHOUT_INDEXING.to_vec();
    block.extend([0x40, name.len() as u8]);
    block.extend(name.as_bytes());
    block.push(value.len() as u8);
    block.extend(value.as_bytes());
    block
}

/// GET, http, /, and `:authority: x` that stays out of the dynamic table.
const GET_WITHOUT_INDEXING: &[u8] = &[0x82, 0x86, 0x84, 0x01, 0x01, b'x'];

/// The value of the newest entry of the table for the peer's field blocks.
fn newest_table_value(conn: &mut Connection<tokio::io::DuplexStream>) -> Vec<u8> {
    let headers = conn
        .request_decoder
        .decode(&[0x80 | 62], &mut 0)
        .expect("the dynamic table has an entry");
    headers[0].value().to_vec()
}

#[test]
fn the_block_of_a_refused_stream_reaches_the_hpack_table() {
    // RFC 9113 Section 4.3: a field block is decoded even when it is discarded.
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_concurrent_streams = 1;
    inject_pending_stream(&mut conn, 1);
    conn.highest_stream_id = 1;

    conn.handle_headers_frame(3, true, true, &get_block_indexing("x-a", "whole"));
    assert_eq!(newest_table_value(&mut conn), b"whole");

    // The same with the block split over HEADERS and CONTINUATION frames.
    let block = get_block_indexing("x-a", "split");
    conn.handle_headers_frame(5, true, false, &block[..8]);
    conn.handle_continuation(5, false, &block[8..10]);
    conn.handle_continuation(5, true, &block[10..]);
    assert_eq!(newest_table_value(&mut conn), b"split");

    assert!(!conn.closing, "{:?}", conn.connection_error);
    let refused: Vec<u32> = decode_frames(&conn.out)
        .iter()
        .filter_map(|f| match f {
            Frame::Reset {
                stream_id,
                error_code,
            } if *error_code == Reason::RefusedStream.code() => Some(*stream_id),
            _ => None,
        })
        .collect();
    assert_eq!(refused, [3, 5]);
}

#[test]
fn a_continuation_flood_on_a_refused_stream_closes_the_connection() {
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    conn.opts.max_concurrent_streams = 0;
    conn.max_continuation_frames = 3;
    conn.handle_headers_frame(1, true, false, &[0x82]);
    conn.handle_continuation(1, false, &[0x82]);
    conn.handle_continuation(1, false, &[0x82]);
    assert!(!conn.closing, "{:?}", conn.connection_error);
    conn.handle_continuation(1, false, &[0x82]);
    assert!(decode_frames(&conn.out).iter().any(|f| matches!(
        f,
        Frame::GoAway { error_code, .. } if *error_code == Reason::EnhanceYourCalm.code()
    )));
}

#[test]
fn the_block_of_headers_after_the_requests_end_reaches_the_hpack_table() {
    // A stream error (RFC 9113 Section 5.1): the connection goes on.
    let (_client, server) = tokio::io::duplex(1 << 16);
    let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
    let block = get_block_indexing("x-a", "late");
    inject_dispatched_stream(&mut conn, 1);
    conn.streams.get_mut(&1).expect("stream 1").remote_ended = true;
    conn.handle_headers_frame(1, true, false, &block[..8]);
    conn.handle_continuation(1, true, &block[8..]);
    assert!(!conn.closing, "{:?}", conn.connection_error);
    assert!(!conn.streams.contains_key(&1));
    assert_eq!(newest_table_value(&mut conn), b"late");
}

#[test]
fn a_header_list_over_the_limit_leaves_the_hpack_table_in_step() {
    // Stream 1 is over the limit at `x-big`; `x-after` follows it into the table.
    let big = "a".repeat(120);
    let mut first = get_block_indexing("x-big", &big);
    first.extend_from_slice(b"\x40\x07x-after\x01v");
    // Stream 3 names the newest entry of the peer's table, `x-after: v`.
    let mut second = GET_WITHOUT_INDEXING.to_vec();
    second.push(0x80 | 62);

    let script = client_script(|writer, out| {
        writer.write_headers(out, 1, true, true, None, &first);
        writer.write_headers(out, 3, true, true, None, &second);
    });
    let reply = run_connection_with(
        CLIENT_PREFACE,
        &script,
        Some(Duration::from_secs(5)),
        ConnectionOptions {
            // The request alone is 166 octets, with `x-big` 323, with `x-after` 206.
            max_header_list_size: 300,
            ..Default::default()
        },
    );
    let decoded = decode_frames(&reply);
    assert!(
        decoded
            .iter()
            .any(|f| matches!(f, Frame::Reset { stream_id: 1, .. })),
        "stream 1 is over the limit: {decoded:?}"
    );
    assert!(
        decoded
            .iter()
            .all(|f| !matches!(f, Frame::Reset { stream_id: 3, .. } | Frame::GoAway { .. })),
        "stream 3 is valid and within the limit: {decoded:?}"
    );
}

#[test]
fn a_request_that_crossed_the_goaway_does_not_end_the_connection() {
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async {
            let (_client, server) = tokio::io::duplex(1 << 16);
            let mut conn = Connection::new(server, Some(Duration::from_secs(5)), None);
            // A stream in flight when the shutdown starts.
            inject_pending_stream(&mut conn, 1);
            conn.highest_stream_id = 1;
            conn.begin_graceful_shutdown();

            // What the peer had sent before it read the GOAWAY: a POST with
            // trailers, a request it cancelled, and one with a split block.
            let block = get_block_indexing("x-a", "crossed");
            conn.handle_headers_frame(3, false, true, &block);
            conn.handle_window_update(3, 1000);
            conn.handle_data_frame(3, false, Bytes::from_static(b"test"), 4);
            conn.handle_headers_frame(3, true, true, b"\x00\x01t\x01v");
            conn.handle_headers_frame(5, true, true, &valid_get_block());
            conn.handle_reset_frame(5, Reason::Cancel.code());
            conn.handle_headers_frame(7, true, false, &block[..8]);
            conn.handle_continuation(7, true, &block[8..]);

            assert!(
                !conn.closing && conn.connection_error.is_none(),
                "the connection was ended: {:?}",
                conn.connection_error
            );
            assert!(
                conn.streams.contains_key(&1),
                "the stream in flight is gone"
            );
            assert_eq!(newest_table_value(&mut conn), b"crossed");
            let refused: Vec<u32> = decode_frames(&conn.out)
                .iter()
                .filter_map(|f| match f {
                    Frame::Reset {
                        stream_id,
                        error_code,
                    } if *error_code == Reason::RefusedStream.code() => Some(*stream_id),
                    _ => None,
                })
                .collect();
            assert_eq!(refused, [3, 5, 7], "each is refused once");
        });
}

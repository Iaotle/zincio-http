//! An HTTP/2 upload whose handler does not read holds back only itself: the other
//! requests on its connection are answered, and tunnels that are full both ways go on.

#![cfg(feature = "h2")]

use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

const LIMIT: Duration = Duration::from_secs(10);
const STREAM_WINDOW: u32 = 1 << 20;

fn options() -> Http2Options {
    Http2Options::default()
        .enable_connect_protocol(true)
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(4 * STREAM_WINDOW)
}

/// Keeps the body of `/unread` without reading it, echoes a tunnel, and answers the rest.
async fn handle(mut request: Request<Incoming>) -> Result<Response<Full<Bytes>>, std::io::Error> {
    if request.uri().path() == "/unread" {
        let _body = request.into_body();
        return std::future::pending().await;
    }
    if request.method() == Method::CONNECT {
        let upgrade = zincio_http::prepare_upgrade(&mut request).expect("a tunnel");
        zincio::spawn(async move {
            let (mut reader, mut writer) = tokio::io::split(upgrade.await.expect("upgraded"));
            let mut buf = vec![0; 1 << 14];
            while let Ok(n @ 1..) = reader.read(&mut buf).await {
                writer.write_all(&buf[..n]).await.expect("echoed");
            }
        });
        let mut response = Response::new(Full::default());
        *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
        return Ok(response);
    }
    Ok(Response::new(Full::from("ok")))
}

fn with_client<Fut>(test: impl FnOnce(h2::client::SendRequest<Bytes>) -> Fut + 'static)
where
    Fut: std::future::Future<Output = ()> + 'static,
{
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async move {
            let (client_io, server_io) = tokio::io::duplex(1 << 16);
            zincio::spawn(async move { Http2::new(server_io, options()).handle(handle).await });
            let (client, connection) = h2::client::Builder::new()
                .initial_window_size(STREAM_WINDOW)
                .initial_connection_window_size(4 * STREAM_WINDOW)
                .handshake::<_, Bytes>(client_io)
                .await
                .unwrap();
            zincio::spawn(async move {
                let _ = connection.await;
            });
            // The server's SETTINGS come after the handshake future resolves.
            while !client.is_extended_connect_protocol_enabled() {
                zincio::time::sleep(Duration::from_millis(5)).await;
            }
            test(client).await;
        });
}

/// Sends up to `len` bytes, for as long as the window opens within a moment.
async fn fill(up: &mut h2::SendStream<Bytes>, len: usize) -> usize {
    let mut sent = 0;
    while sent < len {
        up.reserve_capacity((len - sent).min(1 << 14));
        let capacity = std::future::poll_fn(|cx| up.poll_capacity(cx));
        let Ok(capacity) = zincio::time::timeout(Duration::from_millis(500), capacity).await else {
            break;
        };
        let capacity = capacity.expect("open").unwrap();
        up.send_data(Bytes::from(vec![b'u'; capacity]), false)
            .unwrap();
        sent += capacity;
    }
    sent
}

#[test]
fn an_unread_upload_holds_back_only_itself() {
    with_client(|client| async move {
        let mut uploads = Vec::new();
        for _ in 0..2 {
            let mut client = client.clone().ready().await.unwrap();
            let request = Request::post("https://example.com/unread").body(());
            let (response, mut up) = client.send_request(request.unwrap(), false).unwrap();
            let sent = fill(&mut up, 2 * STREAM_WINDOW as usize).await;
            uploads.push((response, up, sent));
        }
        let mut client = client.ready().await.unwrap();
        let request = Request::get("https://example.com/").body(()).unwrap();
        let (response, _) = client.send_request(request, true).unwrap();
        let response = zincio::time::timeout(LIMIT, response)
            .await
            .expect("answered beside the uploads")
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        for (_, _, sent) in uploads {
            assert_eq!(sent, STREAM_WINDOW as usize, "what its window allows");
        }
    });
}

#[test]
fn tunnels_full_both_ways_go_on() {
    with_client(|client| async move {
        const LEN: usize = 8 << 20;
        let mut tunnels = Vec::new();
        for _ in 0..4 {
            let client = client.clone();
            tunnels.push(async move {
                let mut request = Request::connect("https://example.com/echo")
                    .body(())
                    .unwrap();
                let websocket = h2::ext::Protocol::from_static("websocket");
                request.extensions_mut().insert(websocket);
                let mut client = client.ready().await.unwrap();
                let (response, mut up) = client.send_request(request, false).unwrap();
                let mut down = response.await.unwrap().into_body();
                let echoed = async {
                    let mut got = 0;
                    while got < LEN {
                        let data = down.data().await.expect("open").unwrap();
                        down.flow_control().release_capacity(data.len()).unwrap();
                        got += data.len();
                    }
                };
                // Nothing is read until no more can be sent.
                let sent = fill(&mut up, LEN).await;
                futures_util::join!(fill(&mut up, LEN - sent), echoed);
            });
        }
        zincio::time::timeout(3 * LIMIT, futures_util::future::join_all(tunnels))
            .await
            .expect("the echoes come back whole");
    });
}

//! A response body that fails while its DATA waits for the client's window resets the
//! stream at once and lets go of that DATA, whether or not the client reads on.

#![cfg(feature = "h2")]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response};
use http_body::Frame;
use tokio::sync::{mpsc, Mutex};
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

/// Bytes that are counted by their `Arc` until they are dropped.
struct Counted(Vec<u8>, #[allow(dead_code)] Arc<()>);

impl AsRef<[u8]> for Counted {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

type Part = std::io::Result<Frame<Bytes>>;

#[test]
fn a_failed_body_does_not_wait_for_the_window() {
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async {
            let (client_io, server_io) = tokio::io::duplex(1 << 20);
            let (parts, body) = mpsc::unbounded_channel::<Part>();
            let body = Arc::new(Mutex::new(Some(body)));
            zincio::spawn(async move {
                Http2::new(server_io, Http2Options::default())
                    .handle(move |_request: Request<Incoming>| {
                        let body = Arc::clone(&body);
                        async move {
                            let parts = body.lock().await.take().unwrap();
                            let parts = futures_util::stream::unfold(parts, |mut parts| async {
                                parts.recv().await.map(|part| (part, parts))
                            });
                            let body = http_body_util::StreamBody::new(Box::pin(parts));
                            Ok::<_, std::io::Error>(Response::new(body))
                        }
                    })
                    .await
            });

            let (client, connection) = h2::client::handshake(client_io).await.unwrap();
            zincio::spawn(async move {
                let _ = connection.await;
            });
            let mut client = client.ready().await.unwrap();
            let request = Request::get("https://example.com/").body(()).unwrap();
            let (response, _) = client.send_request(request, true).unwrap();

            // More than the client's window, which it never raises.
            let held = Arc::new(());
            for _ in 0..4 {
                let data = Counted(vec![7; 50_000], Arc::clone(&held));
                parts
                    .send(Ok(Frame::data(Bytes::from_owner(data))))
                    .unwrap();
            }
            let mut body = within(response).await.unwrap().into_body();
            zincio::time::sleep(Duration::from_millis(100)).await;
            assert!(Arc::strong_count(&held) > 2, "nothing waits");

            parts
                .send(Err(std::io::Error::other("broken off")))
                .unwrap();
            let mut got = 0;
            let error = loop {
                match within(body.data()).await.expect("no clean end") {
                    Ok(data) => got += data.len(),
                    Err(error) => break error,
                }
            };
            assert_eq!(error.reason(), Some(h2::Reason::INTERNAL_ERROR));
            assert!(got <= 65_535, "{got}");
            zincio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(Arc::strong_count(&held), 1, "what was queued is kept");
        });
}

/// The same when the client reads nothing at all, so that the connection's own write waits.
#[test]
fn a_failed_body_does_not_wait_for_the_connection() {
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async {
            let (client_io, server_io) = tokio::io::duplex(1 << 14);
            let (parts, body) = mpsc::unbounded_channel::<Part>();
            let body = Arc::new(Mutex::new(Some(body)));
            zincio::spawn(async move {
                Http2::new(server_io, Http2Options::default())
                    .handle(move |_request: Request<Incoming>| {
                        let body = Arc::clone(&body);
                        async move {
                            let parts = body.lock().await.take().unwrap();
                            let parts = futures_util::stream::unfold(parts, |mut parts| async {
                                parts.recv().await.map(|part| (part, parts))
                            });
                            let body = http_body_util::StreamBody::new(Box::pin(parts));
                            Ok::<_, std::io::Error>(Response::new(body))
                        }
                    })
                    .await
            });

            let (client, mut connection) = h2::client::Builder::new()
                .initial_window_size(1 << 20)
                .initial_connection_window_size(1 << 20)
                .handshake::<_, Bytes>(client_io)
                .await
                .unwrap();
            let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
            let (go, gone) = tokio::sync::oneshot::channel::<()>();
            zincio::spawn(async move {
                tokio::select! {
                    _ = &mut connection => return,
                    _ = &mut stopped => {}
                }
                gone.await.unwrap();
                let _ = connection.await;
            });
            let mut client = client.ready().await.unwrap();
            let request = Request::get("https://example.com/").body(()).unwrap();
            let (response, _) = client.send_request(request, true).unwrap();
            let first = Bytes::from_static(b"first");
            parts.send(Ok(Frame::data(first))).unwrap();
            let mut body = within(response).await.unwrap().into_body();
            assert_eq!(within(body.data()).await.unwrap().unwrap(), "first");

            stop.send(()).unwrap();
            let held = Arc::new(());
            for _ in 0..6 {
                let data = Counted(vec![7; 50_000], Arc::clone(&held));
                parts
                    .send(Ok(Frame::data(Bytes::from_owner(data))))
                    .unwrap();
                zincio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(Arc::strong_count(&held) > 2, "nothing waits");
            parts
                .send(Err(std::io::Error::other("broken off")))
                .unwrap();
            zincio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(Arc::strong_count(&held), 1, "what was queued is kept");

            go.send(()).unwrap();
            let error = loop {
                if let Err(error) = within(body.data()).await.expect("no clean end") {
                    break error;
                }
            };
            assert_eq!(error.reason(), Some(h2::Reason::INTERNAL_ERROR));
        });
}

async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    zincio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("the client waits")
}

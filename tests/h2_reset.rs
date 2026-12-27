//! A stream reset by the client drops the handler that was answering it.

#![cfg(feature = "h2")]

use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response};
use tokio_util::sync::CancellationToken;
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

#[test]
fn a_reset_drops_a_handler_that_is_still_waiting() {
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async {
            let (client_io, server_io) = tokio::io::duplex(1 << 16);
            let started = CancellationToken::new();
            let dropped = CancellationToken::new();
            let _server = zincio::spawn({
                let (started, dropped) = (started.clone(), dropped.clone());
                async move {
                    Http2::new(server_io, Http2Options::default())
                        .handle(move |_request: Request<Incoming>| {
                            let (started, dropped) = (started.clone(), dropped.clone());
                            async move {
                                let _guard = dropped.drop_guard();
                                started.cancel();
                                std::future::pending::<
                                    Result<Response<http_body_util::Empty<Bytes>>, std::io::Error>,
                                >()
                                .await
                            }
                        })
                        .await
                }
            });

            let (client, connection) = h2::client::handshake(client_io).await.unwrap();
            zincio::spawn(async move {
                let _ = connection.await;
            });
            let mut client = client.ready().await.unwrap();
            let request = Request::get("https://example.com/").body(()).unwrap();
            let (_response, mut stream) = client.send_request(request, true).unwrap();
            started.cancelled().await;

            stream.send_reset(h2::Reason::CANCEL);
            zincio::time::timeout(Duration::from_secs(5), dropped.cancelled())
                .await
                .expect("the handler is dropped");
        });
}

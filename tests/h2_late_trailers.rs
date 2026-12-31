//! The trailers of a request that was answered before it ended are no new stream: the
//! connection serves on, with its header table in step.

#![cfg(feature = "h2")]

use std::{convert::Infallible, time::Duration};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Request, Response};
use http_body_util::Full;
use zincio_http::{Http2, Http2Options, HttpProtocol, Incoming};

#[test]
fn trailers_after_an_early_answer_leave_the_connection_open() {
    zincio::RuntimeBuilder::new()
        .enable_timer(true)
        .build()
        .unwrap()
        .block_on(async {
            let (client_io, server_io) = tokio::io::duplex(1 << 16);
            zincio::spawn(async move {
                let _ = Http2::new(server_io, Http2Options::default())
                    // Answers at once with the request's `x-a`, its body unread.
                    .handle(|request: Request<Incoming>| async move {
                        let value = request.headers().get("x-a").cloned();
                        let value = value.unwrap_or(HeaderValue::from_static("none"));
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::copy_from_slice(
                            value.as_bytes(),
                        ))))
                    })
                    .await;
            });

            let (client, connection) = h2::client::handshake(client_io).await.unwrap();
            zincio::spawn(async move {
                let _ = connection.await;
            });
            let mut client = client.ready().await.unwrap();
            let request = || Request::post("https://example.com/");

            let (answer, mut upload) = client
                .send_request(request().body(()).unwrap(), false)
                .unwrap();
            assert_eq!(read(answer).await, "none");
            // Time for the server to let go of the stream it has answered.
            zincio::time::sleep(Duration::from_millis(100)).await;
            let mut trailers = HeaderMap::new();
            trailers.insert("x-a", HeaderValue::from_static("from the trailers"));
            upload.send_trailers(trailers).expect("send trailers");

            // The client names the field by its place in the table, where the
            // trailers put it.
            let mut client = client.ready().await.unwrap();
            let next = request().header("x-a", "from the trailers");
            let (answer, _) = client.send_request(next.body(()).unwrap(), true).unwrap();
            assert_eq!(read(answer).await, "from the trailers");
        });
}

async fn read(answer: h2::client::ResponseFuture) -> String {
    let read = async {
        let mut body = answer.await.expect("an answer").into_body();
        let mut bytes = Vec::new();
        while let Some(data) = body.data().await {
            bytes.extend_from_slice(&data.expect("the answer's body"));
        }
        String::from_utf8(bytes).unwrap()
    };
    zincio::time::timeout(Duration::from_secs(5), read)
        .await
        .expect("answered in time")
}

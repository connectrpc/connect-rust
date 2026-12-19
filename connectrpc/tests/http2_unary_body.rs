#![cfg(all(feature = "server", feature = "client"))]

use std::{net::SocketAddr, time::Duration};

use buffa::Message as _;
use buffa_types::{Empty, google::protobuf::StringValue};
use bytes::Bytes;
use connectrpc::{RequestContext, Response, Router, handler_fn, server::Server};
use futures::future::join_all;
use http::{Request, header};
use http_body_util::{BodyExt as _, Empty as EmptyBody};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

const MESSAGE: &str = "abcdefghijklmnopqrstuvwxyz0123";
const TIMEOUT: Duration = Duration::from_secs(10);

async fn server() -> (SocketAddr, JoinHandle<()>) {
    let router = Router::new()
        .route(
            "svc",
            "Small",
            handler_fn(|_: RequestContext, _: Empty| async {
                Response::ok(StringValue::from(MESSAGE))
            }),
        )
        .route(
            "svc",
            "Empty",
            handler_fn(|_: RequestContext, _: Empty| async { Response::ok(Empty::default()) }),
        );
    let server = Server::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    let task = tokio::spawn(async move { server.serve(router).await.unwrap() });
    (addr, task)
}

fn request<B>(addr: SocketAddr, method: &str, body: B) -> Request<B> {
    Request::post(format!("http://{addr}/svc/{method}"))
        .header(header::CONTENT_TYPE, "application/proto")
        .body(body)
        .unwrap()
}

#[tokio::test]
async fn http2_unary_body_concurrent_small_responses_complete() {
    let (addr, server) = server().await;
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (client, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .adaptive_window(true)
        .handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    let conn = tokio::spawn(conn);
    let expected = StringValue::from(MESSAGE).encode_to_vec();
    let results = tokio::time::timeout(TIMEOUT, async {
        let heads = (0..200).map(|_| {
            let mut client = client.clone();
            async move {
                client.ready().await?;
                client
                    .send_request(request(addr, "Small", EmptyBody::<Bytes>::new()))
                    .await
            }
        });
        // Let all response heads arrive before reading payloads. This models a
        // burst that can fill h2's budget for buffered, non-final small frames.
        let responses = join_all(heads).await;
        join_all(responses.into_iter().map(|response| async {
            let response = response?;
            assert_eq!(response.status(), http::StatusCode::OK);
            let bytes = response.into_body().collect().await?.to_bytes();
            assert_eq!(bytes.as_ref(), expected);
            Ok::<_, hyper::Error>(())
        }))
        .await
    })
    .await
    .unwrap();
    let successes = results.iter().filter(|result| result.is_ok()).count();
    let first_error = results.iter().find_map(|result| result.as_ref().err());
    assert_eq!(successes, results.len(), "first failure: {first_error:?}");
    conn.abort();
    server.abort();
}

async fn wire_response(
    method: &str,
) -> (
    http::Response<h2::RecvStream>,
    JoinHandle<()>,
    JoinHandle<Result<(), h2::Error>>,
) {
    let (addr, server) = server().await;
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut client, conn) = h2::client::handshake(tcp).await.unwrap();
    let conn = tokio::spawn(conn);
    let (response, _) = client
        .send_request(request(addr, method, ()), true)
        .unwrap();
    let response = tokio::time::timeout(TIMEOUT, response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    (response, server, conn)
}

#[tokio::test]
async fn http2_unary_body_has_content_length() {
    let (response, server, conn) = wire_response("Small").await;
    let expected = StringValue::from(MESSAGE).encode_to_vec();
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        expected.len().to_string()
    );
    let mut body = response.into_body();
    let data = tokio::time::timeout(TIMEOUT, body.data())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(data.as_ref(), expected);
    assert!(body.is_end_stream(), "payload DATA did not end the stream");
    conn.abort();
    server.abort();
}

#[tokio::test]
async fn http2_unary_body_empty_response_ends_at_headers() {
    let (response, server, conn) = wire_response("Empty").await;
    let mut body = response.into_body();
    assert!(body.is_end_stream(), "empty RPC required a DATA frame");
    assert!(body.data().await.is_none());
    conn.abort();
    server.abort();
}

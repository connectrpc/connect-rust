//! Checks that an interceptor reading requests with
//! `RequestContext::reflect_request` adds no decodes, because generated
//! handlers reuse the view it decoded. Covers every kind of method through
//! both the generated routes and `EchoServiceServer`.

use std::sync::{Arc, Mutex};

use buffa::Message as _;
use bytes::Bytes;
use connectrpc::envelope::Envelope;
use connectrpc::interceptor::{
    Interceptor, Next, NextStream, PayloadStream, StreamRequest, StreamResponse, UnaryRequest,
    UnaryResponse,
};
use connectrpc::reflect::Reflected;
use connectrpc::{
    ConnectError, ConnectRpcService, Dispatcher, Encodable, InboundStream, RequestContext,
    Response, Router, ServiceRequest, ServiceResult, ServiceStream,
};
use futures::StreamExt as _;
use http_body_util::{BodyExt as _, Full};
use reflect_test::connect::test::reflect::v1::{EchoService, EchoServiceServer};
use reflect_test::proto::test::reflect::v1::{EchoRequest, EchoResponse};
use tower::ServiceExt as _;

struct Echo;

fn reply(text: &str) -> EchoResponse {
    EchoResponse {
        text: text.to_owned(),
        ..Default::default()
    }
}

impl EchoService for Echo {
    fn echo<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, EchoRequest>,
    ) -> impl Future<Output = ServiceResult<impl Encodable<EchoResponse> + Send + use<'a>>> + Send
    {
        std::future::ready(Response::ok(reply(request.text)))
    }

    fn server_stream(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, EchoRequest>,
    ) -> impl Future<
        Output = ServiceResult<ServiceStream<impl Encodable<EchoResponse> + Send + use<>>>,
    > + Send {
        let replies: ServiceStream<EchoResponse> =
            Box::pin(futures::stream::iter([Ok(reply(request.text))]));
        std::future::ready(Response::ok(replies))
    }

    async fn client_stream(
        &self,
        _ctx: RequestContext,
        mut requests: InboundStream<EchoRequest>,
    ) -> ServiceResult<impl Encodable<EchoResponse> + Send> {
        let mut texts = Vec::new();
        while let Some(request) = requests.next().await {
            texts.push(request?.to_owned_message().text);
        }
        Response::ok(reply(&texts.join(" ")))
    }

    fn bidi(
        &self,
        _ctx: RequestContext,
        requests: InboundStream<EchoRequest>,
    ) -> impl Future<
        Output = ServiceResult<ServiceStream<impl Encodable<EchoResponse> + Send + use<>>>,
    > + Send {
        let replies: ServiceStream<EchoResponse> = Box::pin(
            requests.map(|request| request.map(|request| reply(&request.to_owned_message().text))),
        );
        std::future::ready(Response::ok(replies))
    }
}

/// Reads each request with `reflect_request` and records its type.
struct ReflectRequests(Arc<Mutex<Vec<String>>>);

fn record(seen: &Mutex<Vec<String>>, reflected: Option<Result<Reflected<'_>, ConnectError>>) {
    let result = match reflected {
        None => "none".to_owned(),
        Some(Ok(message)) => message.message_descriptor().full_name().to_owned(),
        Some(Err(error)) => format!("error: {}", error.code.as_str()),
    };
    seen.lock().unwrap().push(result);
}

#[connectrpc::async_trait]
impl Interceptor for ReflectRequests {
    async fn intercept_unary(
        &self,
        req: UnaryRequest,
        next: Next<'_>,
    ) -> Result<UnaryResponse, ConnectError> {
        record(&self.0, req.ctx.reflect_request(&req.payload));
        next.run(req).await
    }

    async fn intercept_streaming(
        &self,
        req: StreamRequest,
        inbound: PayloadStream,
        next: NextStream<'_>,
    ) -> Result<StreamResponse, ConnectError> {
        let (seen, spec) = (Arc::clone(&self.0), req.ctx.spec());
        let inbound = inbound.map(move |payload| {
            if let Ok(payload) = &payload {
                record(&seen, spec.and_then(|spec| spec.reflect_request(payload)));
            }
            payload
        });
        next.run(req, Box::pin(inbound)).await
    }
}

/// Reads each response with `reflect_response` and records its type.
struct ReflectResponses(Arc<Mutex<Vec<String>>>);

fn record_response(
    seen: &Mutex<Vec<String>>,
    reflected: Option<Result<Reflected<'_>, ConnectError>>,
) {
    let result = match reflected {
        None => "none".to_owned(),
        Some(Ok(message)) => message.message_descriptor().full_name().to_owned(),
        Some(Err(error)) => format!("error: {}", error.code.as_str()),
    };
    seen.lock().unwrap().push(result);
}

#[connectrpc::async_trait]
impl Interceptor for ReflectResponses {
    async fn intercept_unary(
        &self,
        req: UnaryRequest,
        next: Next<'_>,
    ) -> Result<UnaryResponse, ConnectError> {
        let spec = req.ctx.spec();
        let response = next.run(req).await?;
        record_response(
            &self.0,
            spec.and_then(|spec| spec.reflect_response(&response.body)),
        );
        Ok(response)
    }

    async fn intercept_streaming(
        &self,
        req: StreamRequest,
        inbound: PayloadStream,
        next: NextStream<'_>,
    ) -> Result<StreamResponse, ConnectError> {
        let (seen, spec) = (Arc::clone(&self.0), req.ctx.spec());
        let response = next.run(req, inbound).await?;
        Ok(response.map_body(|outbound| -> PayloadStream {
            Box::pin(outbound.map(move |payload| {
                if let Ok(payload) = &payload {
                    record_response(&seen, spec.and_then(|spec| spec.reflect_response(payload)));
                }
                payload
            }))
        }))
    }
}

fn router() -> Router {
    Router::new().add_service(Arc::new(Echo))
}

fn server() -> EchoServiceServer<Echo> {
    EchoServiceServer::new(Echo)
}

fn message() -> Bytes {
    EchoRequest {
        text: "hi".into(),
        ..Default::default()
    }
    .encode_to_vec()
    .into()
}

fn messages(count: usize) -> Bytes {
    let mut body = Vec::new();
    for _ in 0..count {
        body.extend_from_slice(&Envelope::data(message()).encode());
    }
    body.into()
}

/// What one call did: how many times messages were parsed, and what the
/// interceptor read, if there was one.
#[derive(Debug, PartialEq)]
struct Call {
    decodes: usize,
    seen: Vec<String>,
}

/// Sends `body` to the `method` of `dispatcher`, with an interceptor that
/// reads requests if `reflect` is set.
async fn call<D>(
    dispatcher: D,
    reflect: bool,
    method: &str,
    content_type: &str,
    body: Bytes,
) -> Call
where
    D: Dispatcher + 'static,
{
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut service = ConnectRpcService::new(dispatcher);
    if reflect {
        service = service.with_interceptor(ReflectRequests(Arc::clone(&seen)));
    }
    let request = http::Request::post(format!("/test.reflect.v1.EchoService/{method}"))
        .header(http::header::CONTENT_TYPE, content_type)
        .body(Full::new(body))
        .unwrap();
    connectrpc::__decode_count::reset();
    let response = service.oneshot(request).await.unwrap();
    assert_eq!(response.status(), http::StatusCode::OK, "{method}");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(
        !String::from_utf8_lossy(&body).contains("\"error\""),
        "{method} failed: {body:?}"
    );
    let seen = seen.lock().unwrap().clone();
    Call {
        decodes: connectrpc::__decode_count::get(),
        seen,
    }
}

/// Checks that each of the `requests` messages in `body` is decoded once, with
/// or without a reflecting interceptor.
async fn decodes_once<D>(
    dispatcher: fn() -> D,
    method: &str,
    content_type: &str,
    body: Bytes,
    requests: usize,
) where
    D: Dispatcher + 'static,
{
    let plain = call(dispatcher(), false, method, content_type, body.clone()).await;
    assert_eq!(
        plain,
        Call {
            decodes: requests,
            seen: vec![]
        },
        "{method}"
    );
    let reflected = call(dispatcher(), true, method, content_type, body).await;
    let seen = vec!["test.reflect.v1.EchoRequest".to_owned(); requests];
    assert_eq!(
        reflected,
        Call {
            decodes: requests,
            seen
        },
        "{method}"
    );
}

#[tokio::test]
async fn unary() {
    decodes_once(router, "Echo", "application/proto", message(), 1).await;
    decodes_once(server, "Echo", "application/proto", message(), 1).await;
    let json = Bytes::from_static(br#"{"text":"hi"}"#);
    decodes_once(router, "Echo", "application/json", json.clone(), 1).await;
    decodes_once(server, "Echo", "application/json", json, 1).await;
}

#[tokio::test]
async fn server_streaming() {
    let content_type = "application/connect+proto";
    decodes_once(router, "ServerStream", content_type, messages(1), 1).await;
    decodes_once(server, "ServerStream", content_type, messages(1), 1).await;
}

#[tokio::test]
async fn client_streaming() {
    let content_type = "application/connect+proto";
    decodes_once(router, "ClientStream", content_type, messages(2), 2).await;
    decodes_once(server, "ClientStream", content_type, messages(2), 2).await;
}

#[tokio::test]
async fn bidi_streaming() {
    let content_type = "application/connect+proto";
    decodes_once(router, "Bidi", content_type, messages(2), 2).await;
    decodes_once(server, "Bidi", content_type, messages(2), 2).await;
}

/// The response types a reflecting interceptor reads from `method`.
async fn responses_seen<D>(
    dispatcher: fn() -> D,
    method: &str,
    content_type: &str,
    body: Bytes,
) -> Vec<String>
where
    D: Dispatcher + 'static,
{
    let seen = Arc::new(Mutex::new(Vec::new()));
    let service =
        ConnectRpcService::new(dispatcher()).with_interceptor(ReflectResponses(Arc::clone(&seen)));
    let request = http::Request::post(format!("/test.reflect.v1.EchoService/{method}"))
        .header(http::header::CONTENT_TYPE, content_type)
        .body(Full::new(body))
        .unwrap();
    let response = service.oneshot(request).await.unwrap();
    response.into_body().collect().await.unwrap();
    seen.lock().unwrap().clone()
}

#[tokio::test]
async fn responses_carry_their_type() {
    let response = "test.reflect.v1.EchoResponse".to_owned();
    let streaming = "application/connect+proto";
    for (method, content_type, body, responses) in [
        ("Echo", "application/proto", message(), 1),
        ("ServerStream", streaming, messages(1), 1),
        ("ClientStream", streaming, messages(2), 1),
        ("Bidi", streaming, messages(2), 2),
    ] {
        let expected = vec![response.clone(); responses];
        let seen = responses_seen(router, method, content_type, body.clone()).await;
        assert_eq!(seen, expected, "router {method}");
        let seen = responses_seen(server, method, content_type, body).await;
        assert_eq!(seen, expected, "server {method}");
    }
}

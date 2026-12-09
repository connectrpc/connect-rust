//! The `connectrpc-build` layout records the types it generates with vtable
//! reflection, without `reflect_all_message_types`.

use buffa::Message as _;
use connectrpc::{CodecFormat, Payload, RequestContext};
use reflect_test::unified::test::reflect::v1::{
    ECHO_SERVICE_BIDI_SPEC, ECHO_SERVICE_CLIENT_STREAM_SPEC, ECHO_SERVICE_ECHO_SPEC,
    ECHO_SERVICE_SERVER_STREAM_SPEC, EchoRequest, EchoResponse,
};

#[test]
fn every_spec_records_its_types() {
    for spec in [
        ECHO_SERVICE_ECHO_SPEC,
        ECHO_SERVICE_SERVER_STREAM_SPEC,
        ECHO_SERVICE_CLIENT_STREAM_SPEC,
        ECHO_SERVICE_BIDI_SPEC,
    ] {
        let request = spec.request_type().expect("request type");
        assert_eq!(
            request.full_name(),
            "test.reflect.v1.EchoRequest",
            "{spec:?}"
        );
        let response = spec.response_type().expect("response type");
        assert_eq!(
            response.full_name(),
            "test.reflect.v1.EchoResponse",
            "{spec:?}"
        );
    }
}

#[test]
fn reflects_requests_and_responses() {
    let ctx = RequestContext::new(http::HeaderMap::new()).with_spec(Some(ECHO_SERVICE_ECHO_SPEC));

    let request = EchoRequest {
        text: "hi".into(),
        ..Default::default()
    };
    let request = Payload::new(request.encode_to_vec().into(), CodecFormat::Proto);
    let message = ctx
        .reflect_request(&request)
        .expect("recorded")
        .expect("decodes");
    assert_eq!(
        message.message_descriptor().full_name(),
        "test.reflect.v1.EchoRequest"
    );

    let response = Payload::new(
        EchoResponse::default().encode_to_vec().into(),
        CodecFormat::Proto,
    );
    let message = ctx
        .reflect_response(&response)
        .expect("recorded")
        .expect("decodes");
    assert_eq!(
        message.message_descriptor().full_name(),
        "test.reflect.v1.EchoResponse"
    );
}

//! Read request and response messages through buffa reflection, with the
//! `reflect` feature.
//!
//! Generated `*_SPEC` constants record request and response [`MessageType`]s
//! even without the feature, so generated code compiles either way. With it,
//! interceptors read a `Payload` as the method's type with
//! `Spec::reflect_request` and `reflect_response`.

use buffa::view::ViewReborrow;

use crate::codec::JsonDeserialize;
#[cfg(feature = "reflect")]
use crate::error::ConnectError;
#[cfg(feature = "reflect")]
use crate::payload::Payload;

/// Re-export of buffa's [`ReflectMessage`], the trait behind [`Reflected`], so
/// interceptors can use it without a direct `buffa-descriptor` dependency.
#[cfg(feature = "reflect")]
#[cfg_attr(docsrs, doc(cfg(feature = "reflect")))]
pub use buffa_descriptor::reflect::ReflectMessage;

/// A message read through reflection, returned by
/// [`Spec::reflect_request`](crate::Spec::reflect_request) and
/// `reflect_response`. It can be held across an `.await`.
#[cfg(feature = "reflect")]
#[cfg_attr(docsrs, doc(cfg(feature = "reflect")))]
pub type Reflected<'a> = &'a (dyn ReflectMessage + Send + Sync);

/// Whether a payload carries a request or a response.
#[cfg(feature = "reflect")]
#[derive(Clone, Copy, Debug)]
pub(crate) enum Direction {
    Request,
    Response,
}

/// A method's request or response message type, recorded on its
/// [`Spec`](crate::Spec) so that interceptors can read messages with
/// `Spec::reflect_request` and `reflect_response`.
///
/// Generated code creates one per message type with [`MessageType::of`].
#[derive(Clone, Copy)]
pub struct MessageType {
    #[cfg(feature = "reflect")]
    full_name: &'static str,
    #[cfg(feature = "reflect")]
    reflect: for<'a> fn(&'a Payload, Direction) -> Result<Reflected<'a>, ConnectError>,
}

impl MessageType {
    /// Construct the `MessageType` for `M`. Its view must implement buffa's
    /// `ReflectMessage`, which views generated with vtable reflection do.
    #[cfg(feature = "reflect")]
    #[must_use]
    pub const fn of<M>() -> Self
    where
        M: buffa::HasMessageView + buffa::MessageName + JsonDeserialize + 'static,
        M::View<'static>: ViewReborrow + 'static,
        for<'b> <M::View<'static> as ViewReborrow>::Reborrowed<'b>: ReflectMessage + Send + Sync,
    {
        Self {
            full_name: M::FULL_NAME,
            reflect: reflect_as::<M>,
        }
    }

    /// Construct the `MessageType` for `M`. Implement `ReflectMessage` for `M`'s
    /// view even without the `reflect` feature, since another crate in the build
    /// can enable it.
    #[cfg(not(feature = "reflect"))]
    #[must_use]
    pub const fn of<M>() -> Self
    where
        M: buffa::HasMessageView + buffa::MessageName + JsonDeserialize + 'static,
        M::View<'static>: ViewReborrow + 'static,
    {
        Self {}
    }

    /// The fully-qualified protobuf name of the message type, such as
    /// `"acme.v1.GetUserRequest"`.
    #[cfg(feature = "reflect")]
    #[cfg_attr(docsrs, doc(cfg(feature = "reflect")))]
    #[must_use]
    pub const fn full_name(&self) -> &'static str {
        self.full_name
    }

    #[cfg(feature = "reflect")]
    pub(crate) fn reflect<'a>(
        &self,
        payload: &'a Payload,
        direction: Direction,
    ) -> Result<Reflected<'a>, ConnectError> {
        (self.reflect)(payload, direction)
    }
}

impl std::fmt::Debug for MessageType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("MessageType");
        #[cfg(feature = "reflect")]
        s.field("full_name", &self.full_name);
        s.finish_non_exhaustive()
    }
}

/// Decodes `payload` as the view of `M`, caching it for the handler, and
/// returns its reflection.
#[cfg(feature = "reflect")]
fn reflect_as<M>(payload: &Payload, direction: Direction) -> Result<Reflected<'_>, ConnectError>
where
    M: buffa::HasMessageView + JsonDeserialize + 'static,
    M::View<'static>: ViewReborrow + 'static,
    for<'b> <M::View<'static> as ViewReborrow>::Reborrowed<'b>: ReflectMessage + Send + Sync,
{
    let view = payload.cached_view::<M::View<'static>>(direction)?;
    Ok(view.reborrow())
}

#[cfg(all(test, feature = "reflect"))]
mod tests {
    use super::*;
    use crate::{CodecFormat, ErrorCode, RequestContext, Spec, StreamType};
    use buffa::Message as _;
    use buffa_types::google::protobuf::__buffa::view::{DurationView, TimestampView, ValueView};
    use buffa_types::google::protobuf::{Duration, ListValue, StringValue, Value};
    use bytes::Bytes;

    const SPEC: Spec = Spec::server("/pkg.Svc/Method", StreamType::Unary)
        .with_request_type(MessageType::of::<Duration>())
        .with_response_type(MessageType::of::<Duration>());

    fn payload() -> Payload {
        let duration = Duration {
            seconds: 5,
            ..Default::default()
        };
        Payload::new(duration.encode_to_vec().into(), CodecFormat::Proto)
    }

    fn malformed() -> Payload {
        Payload::new(vec![0xff].into(), CodecFormat::Proto)
    }

    fn context(spec: Spec) -> RequestContext {
        RequestContext::new(http::HeaderMap::new()).with_spec(Some(spec))
    }

    fn code<T>(result: Option<Result<T, ConnectError>>) -> ErrorCode {
        result.unwrap().err().unwrap().code
    }

    #[test]
    fn reflects_and_caches_the_message() {
        let payload = payload();
        let message = context(SPEC).reflect_request(&payload).unwrap().unwrap();
        assert_eq!(
            message.message_descriptor().full_name(),
            "google.protobuf.Duration"
        );
        // The view is cached for the handler.
        let view = payload.take_view::<DurationView<'static>>().unwrap();
        assert_eq!(view.reborrow().seconds, 5);
    }

    #[test]
    fn reflected_message_can_be_held_across_await() {
        fn assert_send<T: Send>(_: &T) {}
        let (payload, context) = (payload(), context(SPEC));
        let future = async {
            let message = context.reflect_request(&payload).unwrap().unwrap();
            std::future::ready(()).await;
            message.message_descriptor().full_name().len()
        };
        assert_send(&future);
    }

    #[test]
    fn unrecorded_type_is_none() {
        let untyped = context(Spec::server("/pkg.Svc/Method", StreamType::Unary));
        assert!(untyped.reflect_request(&payload()).is_none());
        assert!(untyped.reflect_response(&payload()).is_none());
        let without_spec = RequestContext::new(http::HeaderMap::new());
        assert!(without_spec.reflect_request(&payload()).is_none());
    }

    #[test]
    fn full_name() {
        assert_eq!(
            MessageType::of::<Duration>().full_name(),
            "google.protobuf.Duration"
        );
    }

    #[test]
    fn malformed_request_is_invalid_argument() {
        let payload = malformed();
        let result = context(SPEC).reflect_request(&payload);
        assert_eq!(code(result), ErrorCode::InvalidArgument);
    }

    #[test]
    fn malformed_response_is_internal() {
        let payload = malformed();
        let result = context(SPEC).reflect_response(&payload);
        assert_eq!(code(result), ErrorCode::Internal);
    }

    #[test]
    fn responses_skip_the_size_limits() {
        let spec = Spec::server("/pkg.Svc/Method", StreamType::Unary)
            .with_request_type(MessageType::of::<StringValue>())
            .with_response_type(MessageType::of::<StringValue>());
        let bytes = crate::request::tests::unknown_field_overflow_body();
        let request = Payload::new(bytes.clone(), CodecFormat::Proto);
        let result = context(spec).reflect_request(&request);
        assert_eq!(code(result), ErrorCode::InvalidArgument);
        let response = Payload::new(bytes, CodecFormat::Proto);
        assert!(context(spec).reflect_response(&response).unwrap().is_ok());
    }

    #[test]
    fn responses_keep_the_recursion_limit() {
        let spec = Spec::server("/pkg.Svc/Method", StreamType::Unary)
            .with_response_type(MessageType::of::<Value>());
        let bytes = nested_value(200).encode_to_vec();
        let response = Payload::new(bytes.into(), CodecFormat::Proto);
        let result = context(spec).reflect_response(&response);
        assert_eq!(code(result), ErrorCode::Internal);
    }

    #[test]
    fn replacements_skip_the_wire_limits() {
        let spec = Spec::server("/pkg.Svc/Method", StreamType::Unary)
            .with_request_type(MessageType::of::<Value>());
        let replaced = |depth| {
            let options = buffa::DecodeOptions::new().with_recursion_limit(1);
            let mut request =
                Payload::new(Bytes::new(), CodecFormat::Proto).with_decode_options(options);
            request.set_message(nested_value(depth));
            request
        };
        assert!(context(spec).reflect_request(&replaced(2)).unwrap().is_ok());
        // The handler decodes it the same way without reflection.
        assert!(replaced(2).take_view::<ValueView<'static>>().is_ok());
        // buffa's default recursion limit still applies, and the error is
        // Internal.
        assert_eq!(
            code(context(spec).reflect_request(&replaced(200))),
            ErrorCode::Internal
        );
        let error = replaced(200).take_view::<ValueView<'static>>().unwrap_err();
        assert_eq!(error.code, ErrorCode::Internal);
    }

    /// A `Value` nested `depth` lists deep.
    fn nested_value(depth: usize) -> Value {
        let mut value = Value::default();
        for _ in 0..depth {
            let list = ListValue {
                values: vec![value],
                ..Default::default()
            };
            value = Value {
                kind: Some(list.into()),
                ..Default::default()
            };
        }
        value
    }

    #[test]
    fn payload_viewed_as_another_type_is_internal() {
        let payload = payload();
        payload
            .cached_view::<TimestampView<'static>>(Direction::Request)
            .unwrap();
        assert_eq!(
            code(context(SPEC).reflect_request(&payload)),
            ErrorCode::Internal
        );
    }
}

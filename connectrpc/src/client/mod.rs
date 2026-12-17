//! Tower-based HTTP client transports for ConnectRPC.
//!
//! Generated `FooServiceClient<T>` structs are generic over
//! `T: `[`ClientTransport`] — any tower-compatible HTTP client works. This
//! module provides two concrete transports:
//!
//! | Transport | Protocol | Use when |
//! |---|---|---|
//! | [`SharedHttp2Connection`] | HTTP/2 only | **Default for gRPC.** One multiplexed connection with automatic reconnect; honest `poll_ready`, composes with `tower::balance`. |
//! | [`HttpClient`] | HTTP/1.1 + HTTP/2 (ALPN) | Connect protocol over h/1.1, or you genuinely don't know which protocol the server speaks. |
//!
//! # For gRPC: `SharedHttp2Connection`
//!
//! gRPC mandates HTTP/2. Use [`Http2Connection`] (or its `Clone`-able
//! [`SharedHttp2Connection`] wrapper), which holds a single raw h2 connection
//! with a reconnect state machine and *honest* readiness reporting:
//!
//! ```rust,ignore
//! use connectrpc::client::{Http2Connection, ClientConfig};
//! use connectrpc::Protocol;
//!
//! let uri: http::Uri = "http://localhost:8080".parse()?;
//! let conn = Http2Connection::connect_plaintext(uri.clone()).await?.shared(1024);
//! let config = ClientConfig::new(uri).with_protocol(Protocol::Grpc);
//!
//! // Generated clients take any T: ClientTransport — shared handle is cheap to clone.
//! let greet = GreetServiceClient::new(conn.clone(), config.clone());
//! let math  = MathServiceClient::new(conn.clone(), config.clone());
//!
//! let response = greet.greet(GreetRequest { name: "World".into() }).await?;
//! ```
//!
//! ## Scaling past single-connection contention
//!
//! A single HTTP/2 connection has a throughput ceiling set by `h2`'s internal
//! `Mutex<Inner>` ([h2 #531]) — typically ~30–40k req/s regardless of handler
//! work. To scale past that, spread load across N connections:
//!
//! ```rust,ignore
//! // Simple static round-robin: worker i uses connection i % N.
//! let conns: Vec<_> = futures::future::try_join_all(
//!     (0..8).map(|_| Http2Connection::connect_plaintext(uri.clone()))
//! ).await?
//!  .into_iter().map(|c| c.shared(1024)).collect();
//!
//! // Or: tower::balance::p2c::Balance + tower::load::PendingRequests
//! // for dynamic load-aware routing. See the http2 module docs.
//! ```
//!
//! Because `poll_ready` on both `Http2Connection` and its shared handle
//! reflects connection state (pending while connecting; a failed connect is
//! reported by the next call instead of hanging, and retried on the next
//! `poll_ready`), `tower::balance` keeps steering by load around a connection
//! that is down and p2c can make useful decisions.
//!
//! # For Connect over HTTP/1.1: `HttpClient`
//!
//! The Connect protocol works over both HTTP/1.1 and HTTP/2. If you need
//! HTTP/1.1 (older reverse proxies, edge environments without h2c) or
//! ALPN-based protocol negotiation for TLS connections, use [`HttpClient`]:
//!
//! ```rust,ignore
//! use connectrpc::client::{HttpClient, ClientConfig};
//!
//! // Auto-negotiates HTTP/1.1 or HTTP/2 via ALPN (for https://) or uses
//! // HTTP/1.1 by default for cleartext http://.
//! let http = HttpClient::plaintext();
//! let config = ClientConfig::new("http://localhost:8080".parse()?);
//!
//! let greet = GreetServiceClient::new(http.clone(), config);
//! ```
//!
//! ## Caveats for `HttpClient` with `tower::balance`
//!
//! `HttpClient` wraps `hyper_util::client::legacy::Client`, whose `poll_ready`
//! is **always `Ready(Ok)`** (it manages queueing and connection reuse
//! internally). This means `tower::balance::p2c` has no real load signal and
//! degrades to ~random selection. For HTTP/1.1 this is usually fine — the
//! internal pool already load-balances across idle connections — but for
//! HTTP/2 it pins all requests to a single shared connection with no way for
//! balance to spread load. Prefer [`SharedHttp2Connection`] for that.
//!
//! # Tower middleware
//!
//! Both transports are `tower::Service`s, so standard layers compose:
//!
//! ```rust,ignore
//! use tower::ServiceBuilder;
//! use tower_http::timeout::TimeoutLayer;
//!
//! let conn = Http2Connection::connect_plaintext(uri).await?.shared(1024);
//! let stacked = ServiceBuilder::new()
//!     .layer(TimeoutLayer::new(Duration::from_secs(30)))
//!     .service(conn);
//!
//! let client = GreetServiceClient::new(
//!     connectrpc::client::ServiceTransport::new(stacked),
//!     config,
//! );
//! ```
//!
//! [h2 #531]: https://github.com/hyperium/h2/issues/531

use std::collections::HashMap;
use std::marker::PhantomData;
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use bytes::BytesMut;
use http::Request;
use http::Response;
use http::Uri;
use http_body::Body;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::combinators::BoxBody;

use buffa::view::HasMessageView;
use buffa::view::MessageView;
use buffa::view::OwnedView;
use buffa::view::ViewReborrow;
/// Re-export of [`futures::Stream`] (the `futures` 0.3 / `futures-core` 0.3
/// trait), which [`ClientRequestStream`] builds on. Re-exported so generic
/// code can name the trait without a direct `futures` dependency.
pub use futures::Stream;
/// Re-export of [`futures::stream::iter`]: adapts a collection that is
/// already in hand into a request stream for a client-streaming call,
/// without a direct `futures` dependency.
pub use futures::stream::iter as stream_iter;

mod sealed {
    pub trait Sealed {}
    impl<S> Sealed for S where S: super::Stream + Send + 'static {}
}

/// The request-stream bound for client-streaming calls.
///
/// Implemented automatically for every `Stream<Item = Req> + Send + 'static`
/// — it cannot (and never needs to) be implemented by hand. The trait exists
/// so the compiler can point at the two usual fixes when the bound is not
/// met: wrap a ready collection with [`stream_iter`], and make a borrowing
/// stream yield owned messages (the stream backs the request body, which can
/// outlive the call frame and move across threads — hence `Send + 'static`).
///
/// Not to be confused with the server-side
/// [`dispatcher::RequestStream`](crate::dispatcher::RequestStream), a boxed
/// stream of raw request bytes.
///
/// # Panics in `poll_next`
///
/// The stream backs the request body, so it is polled on the task driving
/// the HTTP request rather than on the caller's. A panic in `poll_next`
/// therefore does not propagate to the caller: it surfaces as a generic
/// transport error, and where that driver task is shared between calls
/// (such as [`SharedHttp2Connection`]) it can fault every RPC on that
/// connection, not just this one. The stream yields `Req`, not a
/// `Result`, so it has no channel for reporting its own failure: end the
/// stream early instead of panicking, and surface the reason through your
/// own application protocol.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as the request stream of a client-streaming call",
    label = "expected an async `Stream<Item = {Req}> + Send + 'static`",
    note = "for a collection that is already in hand, wrap it with `connectrpc::stream_iter(...)`",
    note = "the stream backs the request body, so it must be `Send + 'static`: yield owned messages (no borrows of local data) or feed the call from a channel-backed stream"
)]
pub trait ClientRequestStream<Req>: sealed::Sealed + Stream<Item = Req> + Send + 'static {}

impl<S, Req> ClientRequestStream<Req> for S where S: Stream<Item = Req> + Send + 'static {}

use crate::codec::CodecFormat;
use crate::codec::content_type;
use crate::codec::encode_json;
use crate::codec::has_unsupported_charset;
use crate::codec::header as connect_header;
use crate::compression::CompressionPolicy;
use crate::compression::CompressionRegistry;
use crate::envelope::Envelope;
use crate::envelope::EnvelopeAssembler;
use crate::error::ConnectError;
use crate::error::ErrorCode;
use crate::error::ErrorDetail;
use crate::protocol::Protocol;
use crate::protocol::hdr;
use crate::spec::{Spec, SpecOrigin, StreamType};

/// Type alias for a boxed future, used in service implementations.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The erased request body type accepted by [`ClientTransport::send`].
///
/// Non-streaming call sites construct this via [`full_body`]. Bidi streaming
/// uses a channel-backed body so the request can be sent incrementally.
pub type ClientBody = BoxBody<Bytes, ConnectError>;

/// Wrap a fully-known buffer in a [`ClientBody`].
///
/// Used by unary and server-streaming calls where the complete request body
/// is available before sending.
#[inline]
pub fn full_body(b: Bytes) -> ClientBody {
    Full::new(b).map_err(|never| match never {}).boxed()
}

/// Walk an error's `source()` chain looking for a [`ConnectError`].
///
/// A plain `downcast_ref` at each link is exhaustive as long as no link is a
/// sized smart-pointer wrapper: `Box<dyn Error>` does not itself implement
/// `Error` (the blanket impl requires a sized type), so a boxed cause is
/// stored and walked as the concrete type behind it. `ConnectError`'s own
/// `Arc`'d source is surfaced by dereferencing (`&**arc`), so that link too
/// carries the wrapped type's vtable rather than `Arc`'s.
fn find_connect_error_in_chain(
    mut err: &(dyn std::error::Error + 'static),
) -> Option<ConnectError> {
    loop {
        if let Some(connect_err) = err.downcast_ref::<ConnectError>() {
            return Some(connect_err.clone());
        }
        err = err.source()?;
    }
}

/// Map a [`ClientTransport::send`] failure into the error surfaced to the
/// caller.
///
/// Policy: a [`ConnectError`] found anywhere in the transport error's source
/// chain is returned verbatim (preserving its code, message, details, and
/// attached metadata; any outer wrappers' `Display` context is dropped).
/// Both built-in transports already produce classified `ConnectError`s
/// directly, so for them `context` never appears in the surfaced error.
/// Errors with no `ConnectError` in their chain are wrapped as `unavailable`
/// with the `context` prefix; the original error is retained as the
/// returned `ConnectError`'s `source()` so its cause (DNS failure,
/// connection reset, timeout, ...) isn't lost.
fn map_transport_send_error<E>(err: E, context: &str) -> ConnectError
where
    E: std::error::Error + Send + Sync + 'static,
{
    find_connect_error_in_chain(&err)
        .unwrap_or_else(|| ConnectError::unavailable_from_transport(context, err))
}

/// Extra slack added to client-side response buffer caps beyond the message
/// size itself, to accommodate gRPC-Web trailer frames (which arrive as a
/// separate 0x80-flagged body frame, not a standard envelope). 64 KiB is
/// generous: the gRPC best-practices guide recommends keeping metadata
/// under 8 KiB per header set.
const RESPONSE_BUFFER_TRAILER_SLACK: usize = 64 * 1024;

/// Largest gRPC-Web trailer frame payload the client accepts. Caps what a
/// malicious server can make the client allocate for trailer metadata; 1 MiB
/// is generous for a trailer block. Distinct from
/// [`RESPONSE_BUFFER_TRAILER_SLACK`], which only sizes the unary buffer.
const MAX_GRPC_WEB_TRAILER_SIZE: usize = 1024 * 1024;

/// The trailers of a gRPC Trailers-Only reply: its one header block, less
/// `content-type` (as in connect-go).
fn trailers_only_metadata(headers: &http::HeaderMap) -> http::HeaderMap {
    let mut trailers = headers.clone();
    trailers.remove(http::header::CONTENT_TYPE);
    trailers
}

/// The envelope assembler for a streaming response body.
fn response_assembler(protocol: Protocol, max_message_size: usize) -> EnvelopeAssembler {
    let assembler = EnvelopeAssembler::new(max_message_size);
    match protocol {
        // The trailer frame is metadata, bounded by the trailer parser's own
        // limit rather than the message size.
        Protocol::GrpcWeb => assembler.with_grpc_web_trailer_limit(MAX_GRPC_WEB_TRAILER_SIZE),
        _ => assembler,
    }
}

/// Return the end offset of a complete gRPC-Web trailer frame, if present.
fn grpc_web_trailer_frame_end(data: &[u8]) -> Option<usize> {
    let mut offset = 0;

    while data.len().saturating_sub(offset) >= crate::envelope::HEADER_SIZE {
        let length = u32::from_be_bytes([
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
            data[offset + 4],
        ]) as usize;
        let frame_end = offset
            .checked_add(crate::envelope::HEADER_SIZE)?
            .checked_add(length)?;
        if frame_end > data.len() {
            return None;
        }
        if data[offset] & crate::envelope::flags::GRPC_WEB_TRAILER != 0 {
            return Some(frame_end);
        }
        offset = frame_end;
    }

    None
}

/// Trait for types that can be used as ConnectRPC client transports.
///
/// This is automatically implemented for any `tower::Service` that handles
/// HTTP requests with compatible body types.
pub trait ClientTransport: Clone + Send + Sync + 'static {
    /// The response body type.
    ///
    /// The call functions and the generated clients additionally require
    /// its [`Body::Error`] to convert into
    /// `Box<dyn std::error::Error + Send + Sync>`, so a failure while
    /// reading the body is retained as the surfaced [`ConnectError`]'s
    /// [source](ConnectError::with_source) rather than only stringified
    /// into its message. Any `std::error::Error + Send + Sync + 'static`
    /// type qualifies, as does that boxed type itself: `hyper::body::Incoming`
    /// (`hyper::Error`), `http_body_util`'s `Full` and `Empty`
    /// (`Infallible`), `Limited` and `Either` (boxed), and `BoxBody` /
    /// `MapErr` when their error parameter does. A `Display`-only error type
    /// does not; implement `Error` for it or adapt the body with
    /// `http_body_util::BodyExt::map_err`. `Send + Sync` is required because
    /// `ConnectError` holds its source as `Arc<dyn Error + Send + Sync>`; a
    /// body error holding a non-`Send` handle must be stringified first, as
    /// `examples/wasm-client` does with `JsValue`.
    ///
    /// Unlike [`Error`](Self::Error), a `ConnectError` the body reports is
    /// not surfaced verbatim: it is attached as the source of the
    /// `internal` (or, past the deadline, `deadline_exceeded`) error the
    /// call path builds for the read failure.
    type ResponseBody: Body<Data = Bytes> + Send + 'static;
    /// The error type.
    ///
    /// If a [`ConnectError`] appears anywhere in this error's `source()`
    /// chain (or is the error itself), the client call paths surface it to
    /// the caller verbatim — code, message, details, and attached metadata —
    /// discarding any outer wrappers' `Display` context. A transport can use
    /// this to control the surfaced error classification, for example
    /// returning `deadline_exceeded` from a timeout middleware. Errors with
    /// no `ConnectError` in their chain are wrapped as `unavailable` with the
    /// original retained as the [source](ConnectError::with_source); a
    /// transport that builds its own `ConnectError` for such a failure can
    /// use [`ConnectError::unavailable_from_transport`] to match.
    ///
    /// One exception: an `unavailable` error that arrives after the call's
    /// deadline has passed is surfaced as `deadline_exceeded`, with the
    /// `unavailable` error as its source.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Send an HTTP request and receive a response.
    fn send(
        &self,
        request: Request<ClientBody>,
    ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>>;
}

/// Wrapper that implements `ClientTransport` for any compatible tower service.
#[derive(Clone)]
pub struct ServiceTransport<S> {
    service: S,
}

impl<S> ServiceTransport<S> {
    /// Create a new service transport.
    pub fn new(service: S) -> Self {
        Self { service }
    }

    /// Get a reference to the inner service.
    pub fn inner(&self) -> &S {
        &self.service
    }

    /// Get a mutable reference to the inner service.
    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.service
    }

    /// Consume this transport and return the inner service.
    pub fn into_inner(self) -> S {
        self.service
    }
}

impl<S, ResBody> ClientTransport for ServiceTransport<S>
where
    S: tower::Service<Request<ClientBody>, Response = Response<ResBody>>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Error: std::error::Error + Send + Sync + 'static,
    S::Future: Send + 'static,
    ResBody: Body<Data = Bytes> + Send + 'static,
    ResBody::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type ResponseBody = ResBody;
    type Error = S::Error;

    fn send(
        &self,
        request: Request<ClientBody>,
    ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
        // Use ServiceExt::oneshot to satisfy the tower contract: poll_ready()
        // must return Ready(Ok(())) before call(). Many services (buffered,
        // rate-limited, concurrency-limited) panic or deadlock if call() is
        // invoked without readiness. oneshot handles this handshake correctly.
        use tower::ServiceExt;
        let service = self.service.clone();
        Box::pin(service.oneshot(request))
    }
}

// Raw HTTP/2 connection transport — see module docs for when to use vs HttpClient.
#[cfg(feature = "client")]
mod http2;
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub use http2::Http2Connection;
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub use http2::Http2ConnectionBuilder;
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub use http2::SharedHttp2Connection;
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub use http2::{DEFAULT_ESTABLISHMENT_TIMEOUT, DEFAULT_TCP_CONNECT_TIMEOUT};

/// General-purpose HTTP client supporting both HTTP/1.1 and HTTP/2.
///
/// This wraps `hyper_util::client::legacy::Client` with sensible defaults.
/// It auto-negotiates HTTP/1.1 vs HTTP/2 via ALPN (for `https://`) or
/// defaults to HTTP/1.1 for cleartext `http://`.
///
/// # When to use this
///
/// - **Connect protocol over HTTP/1.1** (the main use case)
/// - You genuinely don't know whether the server speaks h/1.1 or h/2
/// - You want ALPN-based protocol negotiation for TLS
///
/// # When NOT to use this
///
/// For **gRPC** (which mandates HTTP/2), prefer [`SharedHttp2Connection`]:
///
/// - `HttpClient`'s `poll_ready` is always `Ready` (internal pool/queue) —
///   `tower::balance` degrades to random selection.
/// - For HTTP/2, the internal pool holds exactly ONE shared connection —
///   all requests contend on a single h2 `Mutex<Inner>`, creating a
///   throughput ceiling at ~30–40k req/s.
///
/// [`Http2Connection`] has honest `poll_ready` and is a single connection
/// by design, so you can create N of them and balance across them properly.
///
/// Available when the `client` feature is enabled.
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
#[derive(Clone)]
pub struct HttpClient {
    inner: HttpClientInner,
}

// Manual impl: hyper's `Client` doesn't impl `Debug`. Print the mode so
// tests can identify which transport variant unexpectedly succeeded.
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mode = match self.inner {
            HttpClientInner::Plain(_) => "plaintext",
            #[cfg(feature = "client-tls")]
            HttpClientInner::Tls(_) => "tls",
        };
        f.debug_struct("HttpClient").field("mode", &mode).finish()
    }
}

/// Inner hyper client, parameterized over connector type via an enum.
///
/// Both connectors are wrapped in [`TimeoutConnector`] so an optional
/// `establishment_timeout` can bound the whole connector establishment. When no
/// timeout is set the wrapper forwards each connect unchanged (a single boxed
/// future per *connection*, not per request — negligible).
#[cfg(feature = "client")]
#[derive(Clone)]
enum HttpClientInner {
    /// Plaintext HTTP (http:// only). Rejects https:// at send-time.
    Plain(
        hyper_util::client::legacy::Client<
            TimeoutConnector<hyper_util::client::legacy::connect::HttpConnector<DnsResolver>>,
            ClientBody,
        >,
    ),
    /// TLS HTTP (https:// only). hyper-rustls's https_only mode rejects
    /// http:// at the connector level.
    #[cfg(feature = "client-tls")]
    Tls(
        hyper_util::client::legacy::Client<
            TimeoutConnector<
                hyper_rustls::HttpsConnector<
                    hyper_util::client::legacy::connect::HttpConnector<DnsResolver>,
                >,
            >,
            ClientBody,
        >,
    ),
}

/// Host-name resolution for the built-in connector of [`HttpClient`] and
/// [`Http2Connection`].
///
/// Install one with [`HttpClientBuilder::dns_resolver`] or
/// [`Http2ConnectionBuilder::dns_resolver`] to replace the system resolver:
/// to cache answers, coalesce concurrent lookups, use an async DNS client, or
/// pin names in tests.
///
/// The resolver chooses only the addresses that the connector dials. The TLS
/// server name, certificate verification and the request's authority still
/// use the host in the URI.
///
/// # Examples
///
/// ```rust
/// use std::collections::HashMap;
/// use std::net::IpAddr;
/// use std::sync::Arc;
///
/// use connectrpc::client::{HttpClient, Resolve, Resolving};
///
/// /// Answers from a fixed table.
/// struct Table(HashMap<String, Vec<IpAddr>>);
///
/// impl Resolve for Table {
///     fn resolve(&self, host: &str) -> Resolving {
///         // `host` keeps the URI's case. The future is `'static`, so it owns
///         // its copy of `host` and of the answer.
///         let host = host.to_ascii_lowercase();
///         let ips = self.0.get(&host).cloned();
///         Box::pin(async move {
///             let ips = ips.ok_or_else(|| format!("{host} is not in the table"))?;
///             Ok(ips.into_iter().map(|ip| (ip, 0).into()).collect())
///         })
///     }
/// }
///
/// let table = HashMap::from([(
///     "api.example.com".to_owned(),
///     vec![IpAddr::from([192, 0, 2, 10])],
/// )]);
/// let http = HttpClient::builder()
///     .dns_resolver(Arc::new(Table(table)))
///     .plaintext();
/// # let _ = http;
/// ```
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub trait Resolve: Send + Sync + 'static {
    /// Resolve `host` to the addresses to dial.
    ///
    /// The connector calls this once per connection attempt, and calls for the
    /// same host can overlap. `host` is the host of the URI that the connector
    /// connects to: the request URI for [`HttpClient`], and the URI given to
    /// the `lazy_*` / `connect_*` terminal for [`Http2Connection`]. It is passed
    /// as written in the URI, so an implementation that compares names must
    /// normalise the case itself. A host that is an IP literal is dialled
    /// directly and does not reach the resolver.
    ///
    /// `resolve` and its future run on the task that opens the connection, so
    /// they must not block: run a blocking lookup with
    /// `tokio::task::spawn_blocking`.
    ///
    /// The future can be dropped at any `.await`: when
    /// [`establishment_timeout`](HttpClientBuilder::establishment_timeout)
    /// expires, and on [`HttpClient`] when the caller drops the request. Work
    /// that the implementation started elsewhere, such as a spawned task,
    /// continues unless the implementation stops it on drop. That timeout is
    /// the only bound on the lookup, so a resolver used with
    /// `no_establishment_timeout` must bound itself.
    ///
    /// # Returned addresses
    ///
    /// - **Order.** The connector dials the addresses of the first address's
    ///   family in the returned order. It starts the other family's addresses
    ///   after hyper's Happy Eyeballs delay, or as soon as the first family
    ///   fails. With
    ///   [`local_address`](Http2ConnectionBuilder::local_address) set, it dials
    ///   only the addresses of that address's family.
    /// - **Count.** A long list leaves each address a short timeout, because
    ///   [`tcp_connect_timeout`](HttpClientBuilder::tcp_connect_timeout) is
    ///   divided across the addresses.
    /// - **Port.** With port `0`, the connector dials the URI's port, or the
    ///   scheme's default port when the URI has none. A non-zero port is
    ///   dialled only when the URI has no explicit port. An explicit URI port
    ///   replaces it.
    ///
    /// # Errors
    ///
    /// Return `Err` when `host` has no addresses. The connector treats an empty
    /// `Vec` as that error. Either one fails the connection attempt:
    ///
    /// - [`HttpClient`] and the `connect_*` terminals of [`Http2Connection`]
    ///   return [`ErrorCode::Unavailable`], whatever the resolver's error is.
    /// - [`SharedHttp2Connection`] returns [`ErrorCode::Unavailable`] too, unless
    ///   the resolver's error is a [`ConnectError`] or has one in its `source()`
    ///   chain. It returns that `ConnectError` as is, with its own code.
    /// - An [`Http2Connection`] used directly as a `tower::Service` returns
    ///   hyper's `dns error` from the next `call`.
    ///
    /// Except for that `ConnectError`, the returned error has the resolver's
    /// error in its `source()` chain and omits it from its message (for example
    /// `h2 connect failed: dns error`), so walk `source()` to log the cause.
    ///
    /// # Panics
    ///
    /// An implementation must not panic: return `Err` instead. A panic in
    /// `resolve` or in its future unwinds the task that opens the connection.
    /// An [`Http2Connection`] keeps the panicked attempt and polls it again, so
    /// the connection does not recover. Each later `poll_ready` panics, and each
    /// later call on a [`SharedHttp2Connection`] or its clones fails with
    /// [`ErrorCode::Internal`].
    fn resolve(&self, host: &str) -> Resolving;
}

/// The future returned by [`Resolve::resolve`].
///
/// It is `'static`, so it cannot borrow from `self` or from `host`.
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub type Resolving =
    BoxFuture<'static, Result<Vec<std::net::SocketAddr>, Box<dyn std::error::Error + Send + Sync>>>;

/// The resolver inside the built-in connector, type-erased so [`HttpClient`]
/// and [`Http2Connection`] stay single concrete types whichever resolver they
/// were built with.
#[cfg(feature = "client")]
#[derive(Clone)]
enum DnsResolver {
    /// hyper's `getaddrinfo`-on-the-blocking-pool resolver (the default).
    System(hyper_util::client::legacy::connect::dns::GaiResolver),
    Custom(std::sync::Arc<dyn Resolve>),
}

#[cfg(feature = "client")]
impl Default for DnsResolver {
    fn default() -> Self {
        Self::System(hyper_util::client::legacy::connect::dns::GaiResolver::new())
    }
}

#[cfg(feature = "client")]
impl std::fmt::Debug for DnsResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::System(_) => "System",
            Self::Custom(_) => "Custom",
        })
    }
}

// Keeps `HttpClientBuilder` `UnwindSafe`: a `dyn Resolve` field drops that
// auto trait. The builder only stores and clones the `Arc`, so there is no
// broken invariant for an unwind to expose.
#[cfg(feature = "client")]
impl std::panic::UnwindSafe for DnsResolver {}
#[cfg(feature = "client")]
impl std::panic::RefUnwindSafe for DnsResolver {}

#[cfg(feature = "client")]
impl tower::Service<hyper_util::client::legacy::connect::dns::Name> for DnsResolver {
    type Response = std::vec::IntoIter<std::net::SocketAddr>;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: hyper_util::client::legacy::connect::dns::Name) -> Self::Future {
        match self {
            Self::System(gai) => {
                // The boxed future owns the `GaiFuture`, whose drop aborts a
                // lookup that the blocking pool has not started.
                let fut = gai.call(name);
                Box::pin(async move { Ok(fut.await?.collect::<Vec<_>>().into_iter()) })
            }
            Self::Custom(resolver) => {
                let fut = resolver.resolve(name.as_str());
                Box::pin(async move {
                    let addrs = fut.await?;
                    // hyper reports an empty list as a "tcp connect error" with
                    // the source "Network unreachable", which hides that the
                    // lookup failed.
                    if addrs.is_empty() {
                        return Err(format!("resolver returned no addresses for {name}").into());
                    }
                    Ok(addrs.into_iter())
                })
            }
        }
    }
}

/// A `tower::Service<Uri>` connector wrapper that bounds connection
/// establishment with an optional timeout.
///
/// Wraps the built-in `HttpConnector` (plaintext) or hyper-rustls's
/// `HttpsConnector` (TLS). When `timeout` is `Some`, a connect that doesn't
/// resolve in time is cancelled (dropping the in-flight TCP/TLS work) and
/// surfaced as an `unavailable` error. When `None`, the inner connector's
/// future is awaited unchanged.
#[cfg(feature = "client")]
#[derive(Clone)]
struct TimeoutConnector<C> {
    inner: C,
    timeout: Option<Duration>,
}

#[cfg(feature = "client")]
impl<C> tower::Service<Uri> for TimeoutConnector<C>
where
    C: tower::Service<Uri>,
    C::Error: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
    C::Future: Send + 'static,
    C::Response: Send + 'static,
{
    type Response = C::Response;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = BoxFuture<'static, Result<C::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let fut = self.inner.call(uri);
        let timeout = self.timeout;
        Box::pin(http2::run_establishment(fut, timeout))
    }
}

#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
impl HttpClient {
    /// Returns a builder for configuring connector-level options before
    /// choosing a transport flavour.
    ///
    /// `HttpClient::plaintext()` is equivalent to
    /// `HttpClient::builder().plaintext()`, and likewise for the other
    /// constructors.
    pub fn builder() -> HttpClientBuilder {
        HttpClientBuilder::default()
    }

    /// Create a **plaintext** HTTP client. Only for `http://` URIs.
    ///
    /// Errors at send-time if given an `https://` URI — use
    /// [`with_tls`](Self::with_tls) for TLS.
    ///
    /// The client uses connection pooling and supports HTTP/1.1 and HTTP/2
    /// over cleartext. TCP_NODELAY is enabled to avoid Nagle + delayed ACK
    /// latency on small messages.
    ///
    /// Connection establishment is bounded by [`DEFAULT_ESTABLISHMENT_TIMEOUT`]
    /// (and [`DEFAULT_TCP_CONNECT_TIMEOUT`] per address); use
    /// [`builder()`](Self::builder) to adjust or opt out.
    pub fn plaintext() -> Self {
        Self::builder().plaintext()
    }

    /// Create a **plaintext** HTTP client with HTTP/2 prior-knowledge (h2c) only.
    ///
    /// Only for `http://` URIs. Errors at send-time on `https://`.
    /// For **TLS + HTTP/2-only** (e.g. gRPC over TLS), use
    /// [`Http2Connection::connect_tls`] instead — there is no TLS equivalent
    /// of this constructor.
    ///
    /// Uses HTTP/2 prior knowledge for cleartext connections. Required for
    /// gRPC over cleartext (gRPC mandates HTTP/2).
    ///
    /// **Note:** For gRPC, prefer [`SharedHttp2Connection`] over this —
    /// it has honest `poll_ready` and composes with `tower::balance`. This
    /// method pins you to one connection per host with no way to scale out.
    ///
    /// Connection establishment is bounded by [`DEFAULT_ESTABLISHMENT_TIMEOUT`]
    /// (and [`DEFAULT_TCP_CONNECT_TIMEOUT`] per address); use
    /// [`builder()`](Self::builder) to adjust or opt out.
    pub fn plaintext_http2_only() -> Self {
        Self::builder().plaintext_http2_only()
    }

    /// Create a **TLS** HTTP client. Only for `https://` URIs.
    ///
    /// Errors at send-time if given an `http://` URI — use
    /// [`plaintext`](Self::plaintext) for cleartext.
    ///
    /// ALPN is set to `["h2", "http/1.1"]` for HTTP/2-with-fallback
    /// auto-negotiation. TCP_NODELAY is enabled.
    ///
    /// # Certificate rotation
    ///
    /// The config may contain a custom `ResolvesClientCert` for dynamic
    /// cert rotation. `rustls::ClientConfig` stores the resolver as
    /// `Arc<dyn ResolvesClientCert>`, so when this function clones the
    /// config to set ALPN, the **same** resolver instance is shared — a
    /// background rotation task holding its own `Arc` continues working.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use connectrpc::client::HttpClient;
    /// use connectrpc::rustls;
    /// use std::sync::Arc;
    ///
    /// let tls_config = Arc::new(
    ///     rustls::ClientConfig::builder()
    ///         .with_root_certificates(roots)
    ///         .with_no_client_auth(),
    /// );
    ///
    /// let http = HttpClient::with_tls(tls_config);
    /// let client = GreetServiceClient::new(http, config);
    /// ```
    ///
    /// Connection establishment is bounded by [`DEFAULT_ESTABLISHMENT_TIMEOUT`]
    /// (and [`DEFAULT_TCP_CONNECT_TIMEOUT`] per address); use
    /// [`builder()`](Self::builder) to adjust or opt out.
    #[cfg(feature = "client-tls")]
    #[cfg_attr(docsrs, doc(cfg(feature = "client-tls")))]
    pub fn with_tls(tls_config: std::sync::Arc<rustls::ClientConfig>) -> Self {
        Self::builder().with_tls(tls_config)
    }
}

/// Builder for [`HttpClient`] connector-level options.
///
/// Use [`HttpClient::builder`] to obtain one. The terminal methods mirror the
/// associated constructors on `HttpClient`; the existing constructors delegate
/// here, so `HttpClient::plaintext()` is exactly `HttpClient::builder().plaintext()`.
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
#[derive(Debug, Clone)]
#[must_use = "call a terminal (plaintext / plaintext_http2_only / with_tls) to build the client"]
pub struct HttpClientBuilder {
    tcp_connect_timeout: Option<Duration>,
    establishment_timeout: Option<Duration>,
    dns_resolver: DnsResolver,
}

#[cfg(feature = "client")]
impl Default for HttpClientBuilder {
    /// A fresh builder with [`DEFAULT_ESTABLISHMENT_TIMEOUT`] /
    /// [`DEFAULT_TCP_CONNECT_TIMEOUT`] applied, so a hung server cannot stall
    /// connection establishment indefinitely. Use
    /// [`no_establishment_timeout`](HttpClientBuilder::no_establishment_timeout) /
    /// [`no_tcp_connect_timeout`](HttpClientBuilder::no_tcp_connect_timeout) to
    /// opt out.
    fn default() -> Self {
        Self {
            tcp_connect_timeout: Some(DEFAULT_TCP_CONNECT_TIMEOUT),
            establishment_timeout: Some(DEFAULT_ESTABLISHMENT_TIMEOUT),
            dns_resolver: DnsResolver::default(),
        }
    }
}

#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
impl HttpClientBuilder {
    /// Bound the TCP connect phase.
    ///
    /// This is hyper's [`HttpConnector::set_connect_timeout`][hyper-ct],
    /// applied to the inner connector for all three transport flavours. It
    /// covers only the TCP `connect(2)` call (per resolved address — hyper
    /// divides the timeout evenly across the addresses of each family). It does
    /// **not** cover DNS resolution or, for [`with_tls`](Self::with_tls), the TLS
    /// handshake — set [`establishment_timeout`](Self::establishment_timeout) too to
    /// bound those. Use a per-request timeout (e.g.
    /// [`CallOptions::with_timeout`]) to bound DNS+connect+TLS+request as a
    /// whole.
    ///
    /// Defaults to [`DEFAULT_TCP_CONNECT_TIMEOUT`]. To disable, use
    /// [`no_tcp_connect_timeout`](Self::no_tcp_connect_timeout). Passing
    /// `Duration::ZERO` causes every per-address connect to fail immediately.
    ///
    /// [hyper-ct]: hyper_util::client::legacy::connect::HttpConnector::set_connect_timeout
    #[doc(alias = "connect_timeout")]
    pub fn tcp_connect_timeout(mut self, dur: Duration) -> Self {
        self.tcp_connect_timeout = http2::finite(dur);
        self
    }

    /// Alias for [`tcp_connect_timeout`](Self::tcp_connect_timeout).
    pub fn connect_timeout(self, dur: Duration) -> Self {
        self.tcp_connect_timeout(dur)
    }

    /// Disable the per-address TCP connect bound (the
    /// [`DEFAULT_TCP_CONNECT_TIMEOUT`] default). The whole-connector
    /// [`establishment_timeout`](Self::establishment_timeout) still applies.
    pub fn no_tcp_connect_timeout(mut self) -> Self {
        self.tcp_connect_timeout = None;
        self
    }

    /// Bound the whole connector establishment: DNS resolution, the TCP connect,
    /// and, for [`with_tls`](Self::with_tls), the TLS handshake.
    ///
    /// Unlike [`tcp_connect_timeout`](Self::tcp_connect_timeout) (which bounds only the
    /// per-address TCP `connect(2)` call), this is a single wall-clock bound on
    /// everything the connector does to produce a usable stream — so on the TLS
    /// transport the two bounds overlap on the TCP phase.
    ///
    /// # What it does and does not cover
    ///
    /// Because `HttpClient` pools connections through hyper's legacy client, the
    /// HTTP/2 preface runs *inside* the pool and is not separately observable
    /// here — this bound covers **DNS, TCP and TLS, not the h2 preface**.
    /// [`Http2Connection`]'s handshake bound additionally covers the h2
    /// preface. Use a per-request timeout (e.g.
    /// [`CallOptions::with_timeout`]) for a true end-to-end bound. For a
    /// transport that bounds the h2 preface too, use [`Http2Connection`].
    ///
    /// Exceeding this bound surfaces as a [`ConnectError`] with
    /// [`ErrorCode::Unavailable`] (the connect is retryable); the message names
    /// the establishment phase.
    ///
    /// Defaults to [`DEFAULT_ESTABLISHMENT_TIMEOUT`]. To disable, use
    /// [`no_establishment_timeout`](Self::no_establishment_timeout). Passing
    /// `Duration::ZERO` causes every establishment to fail immediately.
    pub fn establishment_timeout(mut self, dur: Duration) -> Self {
        self.establishment_timeout = http2::finite(dur);
        self
    }

    /// Disable the wall-clock connector-establishment bound (the
    /// [`DEFAULT_ESTABLISHMENT_TIMEOUT`] default). With both this and
    /// [`no_tcp_connect_timeout`](Self::no_tcp_connect_timeout), a hung server
    /// can stall connection establishment indefinitely — the pre-0.8.0
    /// behaviour.
    pub fn no_establishment_timeout(mut self) -> Self {
        self.establishment_timeout = None;
        self
    }

    /// Resolve host names with `resolver` instead of the system resolver.
    ///
    /// The default, hyper's [`GaiResolver`][hyper-gai], runs one uncached
    /// `getaddrinfo` on tokio's blocking pool for **every new connection**, so
    /// a burst of new connections is a burst of blocking jobs.
    ///
    /// Applies to all three transport flavours. The lookup counts against
    /// [`establishment_timeout`](Self::establishment_timeout).
    /// [`Resolve::resolve`] says when the connector calls the resolver, how it
    /// uses the addresses, and how a resolver error reaches the caller.
    ///
    /// [hyper-gai]: hyper_util::client::legacy::connect::dns::GaiResolver
    pub fn dns_resolver(mut self, resolver: std::sync::Arc<dyn Resolve>) -> Self {
        self.dns_resolver = DnsResolver::Custom(resolver);
        self
    }

    fn http_connector(&self) -> hyper_util::client::legacy::connect::HttpConnector<DnsResolver> {
        let mut connector = hyper_util::client::legacy::connect::HttpConnector::new_with_resolver(
            self.dns_resolver.clone(),
        );
        connector.set_nodelay(true);
        connector.set_connect_timeout(self.tcp_connect_timeout);
        connector
    }

    /// Wrap a connector so `establishment_timeout` (if set) bounds its establishment.
    fn wrap<C>(&self, connector: C) -> TimeoutConnector<C> {
        TimeoutConnector {
            inner: connector,
            timeout: self.establishment_timeout,
        }
    }

    /// Finish building as a plaintext client. See [`HttpClient::plaintext`].
    #[must_use]
    pub fn plaintext(self) -> HttpClient {
        use hyper_util::client::legacy::Client;
        use hyper_util::rt::TokioExecutor;

        let connector = self.wrap(self.http_connector());
        let client = Client::builder(TokioExecutor::new()).build(connector);
        HttpClient {
            inner: HttpClientInner::Plain(client),
        }
    }

    /// Finish building as an h2c-only plaintext client. See
    /// [`HttpClient::plaintext_http2_only`].
    #[must_use]
    pub fn plaintext_http2_only(self) -> HttpClient {
        use hyper_util::client::legacy::Client;
        use hyper_util::rt::TokioExecutor;

        let connector = self.wrap(self.http_connector());
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build(connector);
        HttpClient {
            inner: HttpClientInner::Plain(client),
        }
    }

    /// Finish building as a TLS client. See [`HttpClient::with_tls`].
    #[cfg(feature = "client-tls")]
    #[cfg_attr(docsrs, doc(cfg(feature = "client-tls")))]
    #[must_use]
    pub fn with_tls(self, tls_config: std::sync::Arc<rustls::ClientConfig>) -> HttpClient {
        use hyper_util::client::legacy::Client;
        use hyper_util::rt::TokioExecutor;

        let mut http = self.http_connector();
        // HttpConnector rejects https:// by default; disable so the scheme
        // passes through to the HttpsConnector for TLS handling.
        http.enforce_http(false);

        // Clone config to set ALPN. The inner Arc<dyn ResolvesClientCert>
        // is shared through the clone — cert rotation is unaffected.
        // hyper-rustls's builder requires alpn_protocols to be EMPTY on
        // input (it sets them based on enable_http1/enable_http2), so if
        // the caller already set ALPN, clear it first.
        let mut cfg = (*tls_config).clone();
        cfg.alpn_protocols.clear();

        // Builder in https_only mode rejects http:// at the connector level
        // (force_https = true), backing up our send()-time scheme check.
        // enable_all_versions sets ALPN = [h2, http/1.1].
        let https = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(cfg)
            .https_only()
            .enable_all_versions()
            .wrap_connector(http);

        let connector = self.wrap(https);
        let client = Client::builder(TokioExecutor::new()).build(connector);
        HttpClient {
            inner: HttpClientInner::Tls(client),
        }
    }
}

// No `Default` impl for HttpClient — there's no sensible default when the
// choice between plaintext and TLS is security-relevant. Users must
// explicitly choose plaintext() or with_tls().

#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
impl ClientTransport for HttpClient {
    type ResponseBody = hyper::body::Incoming;
    type Error = ConnectError;

    fn send(
        &self,
        request: Request<ClientBody>,
    ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
        let scheme = request.uri().scheme_str();

        match &self.inner {
            HttpClientInner::Plain(client) => {
                // Plaintext variant: reject https:// to prevent accidental
                // cleartext connections to TLS endpoints.
                if scheme == Some("https") {
                    return Box::pin(async {
                        Err(ConnectError::invalid_argument(
                            "HttpClient::plaintext() received https:// URI; \
                             use HttpClient::with_tls for TLS",
                        ))
                    });
                }
                let client = client.clone();
                Box::pin(async move {
                    client.request(request).await.map_err(|e| {
                        ConnectError::unavailable_from_transport("HTTP request failed", e)
                    })
                })
            }
            #[cfg(feature = "client-tls")]
            HttpClientInner::Tls(client) => {
                // TLS variant: reject http:// — user explicitly chose TLS,
                // silently falling back to cleartext is a security footgun.
                if scheme == Some("http") {
                    return Box::pin(async {
                        Err(ConnectError::invalid_argument(
                            "HttpClient::with_tls() received http:// URI; \
                             use HttpClient::plaintext for cleartext",
                        ))
                    });
                }
                let client = client.clone();
                Box::pin(async move {
                    client.request(request).await.map_err(|e| {
                        ConnectError::unavailable_from_transport("HTTPS request failed", e)
                    })
                })
            }
        }
    }
}

/// Configuration for a ConnectRPC client.
///
/// Construct with [`ClientConfig::new`] and the `with_*` builder methods,
/// then read settings back through the accessor methods of the same name:
///
/// ```rust
/// use connectrpc::client::ClientConfig;
/// use connectrpc::Protocol;
///
/// let config = ClientConfig::new("http://localhost:8080".parse().unwrap())
///     .with_protocol(Protocol::Grpc);
/// assert_eq!(config.protocol(), Protocol::Grpc);
/// ```
///
/// `ClientConfig` is `#[non_exhaustive]`: new fields may be added in minor
/// releases. Struct-literal and functional-update construction are not
/// available outside the crate; use the builder methods.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ClientConfig {
    pub(crate) base_uri: Uri,
    pub(crate) protocol: Protocol,
    pub(crate) codec_format: CodecFormat,
    pub(crate) compression: CompressionRegistry,
    pub(crate) request_compression: Option<String>,
    pub(crate) compression_policy: CompressionPolicy,
    pub(crate) default_timeout: Option<Duration>,
    pub(crate) default_max_message_size: Option<usize>,
    pub(crate) default_element_memory_limit: Option<usize>,
    pub(crate) default_headers: http::HeaderMap,
}

impl ClientConfig {
    /// Create a new client configuration with the given base URI.
    ///
    /// Uses Connect protocol with protobuf encoding by default. Request
    /// URIs are the base's scheme, authority and path prefix (trailing
    /// slash trimmed) followed by the method's `/package.Service/Method`;
    /// a query string on the base URI is not carried over.
    pub fn new(base_uri: Uri) -> Self {
        Self {
            base_uri,
            protocol: Protocol::Connect,
            codec_format: CodecFormat::Proto,
            compression: CompressionRegistry::default(),
            request_compression: None,
            compression_policy: CompressionPolicy::default(),
            default_timeout: None,
            default_max_message_size: None,
            default_element_memory_limit: None,
            default_headers: http::HeaderMap::new(),
        }
    }

    // ---- builders ---------------------------------------------------------

    /// Set the wire protocol (Connect, gRPC, or gRPC-Web).
    ///
    /// Read via [`Self::protocol`].
    #[must_use]
    pub fn with_protocol(mut self, protocol: Protocol) -> Self {
        self.protocol = protocol;
        self
    }

    /// Set the codec format (proto or json).
    ///
    /// Read via [`Self::codec_format`].
    ///
    /// In a proto-only build (the `json` feature disabled) selecting
    /// [`CodecFormat::Json`] produces a client whose every RPC returns
    /// [`Unimplemented`](crate::ErrorCode::Unimplemented) before any
    /// network I/O — the JSON codec is not compiled in. Prefer the default
    /// [`CodecFormat::Proto`]; the [`json`](Self::json) shorthand is removed
    /// from the API entirely in that build.
    #[must_use]
    pub fn with_codec_format(mut self, format: CodecFormat) -> Self {
        self.codec_format = format;
        self
    }

    /// Use JSON encoding. Shorthand for `with_codec_format(CodecFormat::Json)`.
    ///
    /// Only available when the `json` feature is enabled; a proto-only build
    /// omits it so JSON cannot be selected through this shorthand.
    #[cfg(feature = "json")]
    #[cfg_attr(docsrs, doc(cfg(feature = "json")))]
    #[must_use]
    pub fn json(mut self) -> Self {
        self.codec_format = CodecFormat::Json;
        self
    }

    /// Use protobuf encoding. Shorthand for `with_codec_format(CodecFormat::Proto)`.
    #[must_use]
    pub fn proto(mut self) -> Self {
        self.codec_format = CodecFormat::Proto;
        self
    }

    /// Set the compression registry.
    ///
    /// The registry's encodings are what the client accepts in responses,
    /// listed in the `accept-encoding` / `grpc-accept-encoding` request
    /// header sorted by name, so a server that supports both picks `gzip`
    /// over `zstd`. To prefer another one while still accepting both, use
    /// [`CompressionRegistry::with_preference`].
    ///
    /// Read via [`Self::compression`].
    #[must_use]
    pub fn with_compression(mut self, registry: CompressionRegistry) -> Self {
        self.compression = registry;
        self
    }

    /// Enable request compression with the specified encoding.
    ///
    /// Read via [`Self::request_compression`].
    #[must_use]
    pub fn compress_requests(mut self, encoding: impl Into<String>) -> Self {
        self.request_compression = Some(encoding.into());
        self
    }

    /// Set the compression policy.
    ///
    /// Read via [`Self::compression_policy`].
    #[must_use]
    pub fn with_compression_policy(mut self, policy: CompressionPolicy) -> Self {
        self.compression_policy = policy;
        self
    }

    /// Set a default request timeout for all calls through this config.
    ///
    /// Read via [`Self::default_timeout`]. Per-call
    /// [`CallOptions::with_timeout`] overrides this.
    #[must_use]
    pub fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = Some(timeout);
        self
    }

    /// Set a default maximum decompressed response message size.
    ///
    /// This bounds decompressed bytes, not element footprint. A response of
    /// very many small elements can sit inside this limit and still exhaust
    /// memory; that is what
    /// [`Self::with_default_element_memory_limit`] defends against, and
    /// raising this one will not help with it.
    ///
    /// Read via [`Self::default_max_message_size`]. Per-call
    /// [`CallOptions::with_max_message_size`] overrides this.
    #[must_use]
    pub fn with_default_max_message_size(mut self, size: usize) -> Self {
        self.default_max_message_size = Some(size);
        self
    }

    /// Set a default budget for the memory a response decode may commit to
    /// repeated, map, string and bytes elements.
    ///
    /// Distinct from [`Self::with_default_max_message_size`], which bounds
    /// decompressed bytes: this bounds the in-memory footprint those bytes
    /// ask for. A response of very many small elements can be well inside
    /// the size limit and still expand by orders of magnitude, which is the
    /// amplification this defends against. Unset means buffa's 32 MiB
    /// default; raise it for a server that legitimately returns such
    /// responses.
    ///
    ///
    /// Set on both codecs, but it defends less on JSON. A JSON response is
    /// parsed by `serde_json` into an owned message first, and that parse is
    /// bounded only by `max_message_size` — the amplification has already
    /// happened by the time the budget is checked on the view decode. On
    /// JSON the budget therefore bounds the second materialization and makes
    /// the knob behave the same way it does on proto; it is not an
    /// equivalent defence.
    ///
    /// Read via [`Self::default_element_memory_limit`]. Per-call
    /// [`CallOptions::with_element_memory_limit`] overrides this.
    #[must_use]
    pub fn with_default_element_memory_limit(mut self, bytes: usize) -> Self {
        self.default_element_memory_limit = Some(bytes);
        self
    }

    /// Add a default header applied to every request through this config.
    ///
    /// If the name or value cannot be converted to valid HTTP header components,
    /// the header is silently ignored. Per-call [`CallOptions::with_header`]
    /// entries with the same name **replace** this value (options win over
    /// config defaults).
    ///
    /// Read via [`Self::default_headers`].
    #[must_use]
    pub fn with_default_header(
        mut self,
        name: impl TryInto<http::header::HeaderName>,
        value: impl TryInto<http::header::HeaderValue>,
    ) -> Self {
        if let (Ok(name), Ok(value)) = (name.try_into(), value.try_into()) {
            self.default_headers.append(name, value);
        }
        self
    }

    /// Set all default headers at once (replaces any prior default headers).
    ///
    /// Read via [`Self::default_headers`].
    #[must_use]
    pub fn with_default_headers(mut self, headers: http::HeaderMap) -> Self {
        self.default_headers = headers;
        self
    }

    // ---- accessors --------------------------------------------------------

    /// The base URI for the service (e.g., `http://localhost:8080`).
    ///
    /// Set via [`Self::new`].
    pub fn base_uri(&self) -> &Uri {
        &self.base_uri
    }

    /// The wire protocol (Connect, gRPC, or gRPC-Web).
    ///
    /// Set via [`Self::with_protocol`].
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    /// The codec format (proto or json).
    ///
    /// Set via [`Self::with_codec_format`], [`Self::json`], or [`Self::proto`].
    pub fn codec_format(&self) -> CodecFormat {
        self.codec_format
    }

    /// The compression registry used for request/response compression.
    ///
    /// Set via [`Self::with_compression`].
    pub fn compression(&self) -> &CompressionRegistry {
        &self.compression
    }

    /// The request compression encoding (e.g., `"gzip"`), if enabled.
    ///
    /// Set via [`Self::compress_requests`].
    pub fn request_compression(&self) -> Option<&str> {
        self.request_compression.as_deref()
    }

    /// The compression policy controlling when messages are compressed.
    ///
    /// Set via [`Self::with_compression_policy`].
    pub fn compression_policy(&self) -> CompressionPolicy {
        self.compression_policy
    }

    /// The default request timeout for all calls through this config, if set.
    ///
    /// Set via [`Self::with_default_timeout`]. Per-call
    /// [`CallOptions::with_timeout`] overrides this when set.
    pub fn default_timeout(&self) -> Option<Duration> {
        self.default_timeout
    }

    /// The default maximum decompressed response message size, if set.
    ///
    /// Set via [`Self::with_default_max_message_size`]. Per-call
    /// [`CallOptions::with_max_message_size`] overrides this when set.
    pub fn default_max_message_size(&self) -> Option<usize> {
        self.default_max_message_size
    }

    /// The default response element-memory budget, if set.
    ///
    /// Set via [`Self::with_default_element_memory_limit`]. Per-call
    /// [`CallOptions::with_element_memory_limit`] overrides this when set.
    pub fn default_element_memory_limit(&self) -> Option<usize> {
        self.default_element_memory_limit
    }

    /// The headers applied to every request through this config.
    ///
    /// Useful for auth tokens, user-agent, tracing context.
    /// Per-call [`CallOptions::with_header`] entries with the same name
    /// **replace** these (options win over config defaults).
    ///
    /// Set via [`Self::with_default_header`] / [`Self::with_default_headers`].
    pub fn default_headers(&self) -> &http::HeaderMap {
        &self.default_headers
    }
}

/// Per-request options for an RPC call.
///
/// Provides per-call configuration such as additional headers and timeouts.
/// Use [`CallOptions::default()`] for no additional options.
///
/// `CallOptions` is `#[non_exhaustive]`: new fields may be added in minor
/// releases. Construct with [`CallOptions::default()`] and the `with_*`
/// builder methods, then read settings back through the accessor methods.
///
/// # Example
///
/// ```rust
/// use connectrpc::client::CallOptions;
/// use std::time::Duration;
///
/// let options = CallOptions::default()
///     .with_timeout(Duration::from_secs(5))
///     .with_header("x-request-id", "abc123");
/// assert_eq!(options.timeout(), Some(Duration::from_secs(5)));
/// assert_eq!(options.headers().get("x-request-id").unwrap(), "abc123");
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CallOptions {
    pub(crate) headers: http::HeaderMap,
    pub(crate) timeout: Option<Duration>,
    pub(crate) max_message_size: Option<usize>,
    pub(crate) element_memory_limit: Option<usize>,
    pub(crate) compress: Option<bool>,
}

impl CallOptions {
    // ---- builders ---------------------------------------------------------

    /// Set the request timeout.
    ///
    /// Read via [`Self::timeout`].
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Add a request header.
    ///
    /// If the name or value cannot be converted to valid HTTP header components,
    /// the header is silently ignored. Use [`try_with_header`](Self::try_with_header)
    /// for fallible insertion.
    ///
    /// Read via [`Self::headers`].
    #[must_use]
    pub fn with_header(
        mut self,
        name: impl TryInto<http::header::HeaderName>,
        value: impl TryInto<http::header::HeaderValue>,
    ) -> Self {
        if let (Ok(name), Ok(value)) = (name.try_into(), value.try_into()) {
            self.headers.append(name, value);
        }
        self
    }

    /// Add a request header, returning an error if the name or value is invalid.
    ///
    /// Read via [`Self::headers`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::Internal`] if the name or value cannot be
    /// converted to a valid HTTP header component.
    pub fn try_with_header(
        mut self,
        name: impl TryInto<http::header::HeaderName>,
        value: impl TryInto<http::header::HeaderValue>,
    ) -> Result<Self, ConnectError> {
        let name = name
            .try_into()
            .map_err(|_| ConnectError::internal("invalid header name"))?;
        let value = value
            .try_into()
            .map_err(|_| ConnectError::internal("invalid header value"))?;
        self.headers.append(name, value);
        Ok(self)
    }

    /// Add multiple request headers from an iterator.
    ///
    /// Read via [`Self::headers`].
    #[must_use]
    pub fn with_headers(
        mut self,
        headers: impl IntoIterator<Item = (http::header::HeaderName, http::header::HeaderValue)>,
    ) -> Self {
        for (name, value) in headers {
            self.headers.append(name, value);
        }
        self
    }

    /// Set the maximum decompressed message size in bytes.
    ///
    /// This bounds decompressed bytes, not element footprint. A response of
    /// very many small elements can sit inside this limit and still exhaust
    /// memory; that is what
    /// [`Self::with_element_memory_limit`] defends against, and raising this
    /// one will not help with it.
    ///
    /// Read via [`Self::max_message_size`].
    #[must_use]
    pub fn with_max_message_size(mut self, size: usize) -> Self {
        self.max_message_size = Some(size);
        self
    }

    /// Set the budget for the memory this call's response decode may commit
    /// to repeated, map, string and bytes elements.
    ///
    /// Overrides [`ClientConfig::with_default_element_memory_limit`]; see
    /// there for how this differs from the message-size limit.
    ///
    /// Set on both codecs, but it defends less on JSON. A JSON response is
    /// parsed by `serde_json` into an owned message first, and that parse is
    /// bounded only by `max_message_size` — the amplification has already
    /// happened by the time the budget is checked on the view decode. On
    /// JSON the budget therefore bounds the second materialization and makes
    /// the knob behave the same way it does on proto; it is not an
    /// equivalent defence.
    ///
    /// Read via [`Self::element_memory_limit`].
    #[must_use]
    pub fn with_element_memory_limit(mut self, bytes: usize) -> Self {
        self.element_memory_limit = Some(bytes);
        self
    }

    /// Override compression for this call. `Some(true)` forces compression,
    /// `Some(false)` disables it; not calling this defers to the configured
    /// [`CompressionPolicy`].
    ///
    /// Read via [`Self::compress`].
    #[must_use]
    pub fn with_compress(mut self, enabled: bool) -> Self {
        self.compress = Some(enabled);
        self
    }

    // ---- accessors --------------------------------------------------------

    /// Additional headers to include in the request.
    ///
    /// These are merged into the HTTP request after protocol headers,
    /// allowing override of any header for advanced use cases.
    ///
    /// Set via [`Self::with_header`] / [`Self::with_headers`].
    pub fn headers(&self) -> &http::HeaderMap {
        &self.headers
    }

    /// The request timeout, sent as `connect-timeout-ms` / `grpc-timeout`.
    ///
    /// Set via [`Self::with_timeout`].
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// The maximum decompressed message size in bytes.
    ///
    /// When set, messages exceeding this size after decompression will
    /// result in a `ResourceExhausted` error. Applies per-message for streaming.
    ///
    /// Set via [`Self::with_max_message_size`].
    pub fn max_message_size(&self) -> Option<usize> {
        self.max_message_size
    }

    /// The response element-memory budget for this call.
    ///
    /// When unset the decode uses buffa's 32 MiB default. Exceeding it fails
    /// the call rather than truncating.
    ///
    /// Set via [`Self::with_element_memory_limit`].
    pub fn element_memory_limit(&self) -> Option<usize> {
        self.element_memory_limit
    }

    /// The buffa decode options this call's response decode uses.
    pub(crate) fn decode_options(&self) -> buffa::DecodeOptions {
        let options = buffa::DecodeOptions::new();
        match self.element_memory_limit {
            Some(bytes) => options.with_element_memory_limit(bytes),
            None => options,
        }
    }

    /// The per-call compression override. `Some(true)` forces compression,
    /// `Some(false)` disables it, `None` defers to the policy.
    ///
    /// Set via [`Self::with_compress`].
    pub fn compress(&self) -> Option<bool> {
        self.compress
    }
}

/// Merge `options` over `config` defaults: where `options` has a value, use it;
/// where `options` is unset/empty, use the config default.
///
/// Headers: config defaults are applied first, then options. For any header
/// name present in `options`, the config's values for that name are removed
/// and replaced with the options' values (options override config).
///
/// `compress` has no config-level default — [`ClientConfig::compression_policy`]
/// already provides that control at a more appropriate granularity.
fn effective_options(config: &ClientConfig, options: CallOptions) -> CallOptions {
    CallOptions {
        timeout: options.timeout.or(config.default_timeout),
        max_message_size: options.max_message_size.or(config.default_max_message_size),
        element_memory_limit: options
            .element_memory_limit
            .or(config.default_element_memory_limit),
        compress: options.compress,
        headers: merge_headers(&config.default_headers, options.headers),
    }
}

/// Merge headers: config defaults, then options override.
///
/// For each header name present in `options`, all config values for that
/// name are removed before appending the options' values. This ensures
/// per-call options fully replace config defaults for that header name
/// (no duplicate values leaking through).
fn merge_headers(config_defaults: &http::HeaderMap, options: http::HeaderMap) -> http::HeaderMap {
    // Fast path: no config defaults → just use options as-is (most common case).
    if config_defaults.is_empty() {
        return options;
    }
    // Fast path: no options → clone config defaults.
    if options.is_empty() {
        return config_defaults.clone();
    }

    let mut merged = config_defaults.clone();
    // For each name in options, remove ALL config entries for that name, then
    // append all options' values. keys() deduplicates so remove runs once/name.
    for name in options.keys() {
        merged.remove(name);
    }
    for (name, value) in options.iter() {
        merged.append(name.clone(), value.clone());
    }
    merged
}

const CONNECT_TIMEOUT_MAX_MILLIS: u64 = 9_999_999_999;
const GRPC_TIMEOUT_MAX_SECONDS: u64 = 99_999_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EncodedTimeout {
    Connect {
        millis: u64,
    },
    Grpc {
        value: u64,
        unit: char,
        duration: Duration,
    },
}

impl EncodedTimeout {
    fn duration(self) -> Duration {
        match self {
            Self::Connect { millis } => Duration::from_millis(millis),
            Self::Grpc { duration, .. } => duration,
        }
    }

    fn header_value(self) -> String {
        match self {
            Self::Connect { millis } => millis.to_string(),
            Self::Grpc { value, unit, .. } => format!("{value}{unit}"),
        }
    }
}

fn grpc_encoded_timeout(value: u128, unit: char, duration: Duration) -> EncodedTimeout {
    EncodedTimeout::Grpc {
        value: value as u64,
        unit,
        duration,
    }
}

/// Encode a timeout for the wire and retain the exact duration that encoding
/// represents so local deadline enforcement matches the transmitted budget.
#[allow(clippy::manual_is_multiple_of)]
fn encoded_timeout(timeout: Duration, protocol: Protocol) -> EncodedTimeout {
    match protocol {
        Protocol::Connect => EncodedTimeout::Connect {
            millis: timeout.as_millis().min(CONNECT_TIMEOUT_MAX_MILLIS as u128) as u64,
        },
        Protocol::Grpc | Protocol::GrpcWeb => {
            let max = GRPC_TIMEOUT_MAX_SECONDS as u128;
            let nanos = timeout.as_nanos();
            let secs = timeout.as_secs() as u128;
            let millis = timeout.as_millis();
            let micros = timeout.as_micros();

            if nanos == 0 {
                grpc_encoded_timeout(0, 'n', Duration::ZERO)
            } else if nanos % 1_000_000_000 == 0 && secs <= max {
                grpc_encoded_timeout(secs, 'S', Duration::from_secs(secs as u64))
            } else if nanos % 1_000_000 == 0 && millis <= max {
                grpc_encoded_timeout(millis, 'm', Duration::from_millis(millis as u64))
            } else if nanos % 1_000 == 0 && micros <= max {
                grpc_encoded_timeout(micros, 'u', Duration::from_micros(micros as u64))
            } else if nanos <= max {
                grpc_encoded_timeout(nanos, 'n', Duration::from_nanos(nanos as u64))
            } else if micros <= max {
                grpc_encoded_timeout(micros, 'u', Duration::from_micros(micros as u64))
            } else if millis <= max {
                grpc_encoded_timeout(millis, 'm', Duration::from_millis(millis as u64))
            } else if secs <= max {
                grpc_encoded_timeout(secs, 'S', Duration::from_secs(secs as u64))
            } else {
                grpc_encoded_timeout(max, 'S', Duration::from_secs(GRPC_TIMEOUT_MAX_SECONDS))
            }
        }
    }
}

fn client_deadline(timeout: Option<Duration>, protocol: Protocol) -> Option<std::time::Instant> {
    timeout
        .map(|t| encoded_timeout(t, protocol).duration())
        .and_then(|t| std::time::Instant::now().checked_add(t))
}

/// Build the request URI for `procedure` against `config.base_uri`, with an
/// optional query string (the Connect GET path).
///
/// Reuses the base URI's already-parsed scheme and authority and only builds
/// a new path-and-query: any path prefix on the base (trailing slash
/// trimmed) followed by `procedure`, which carries its own leading slash
/// (callers run [`check_client_spec`] first). A query string on the *base*
/// URI is not carried over. In the common case — no base path prefix, no
/// query — the path is the `&'static` procedure itself and nothing is
/// allocated.
fn procedure_uri(
    config: &ClientConfig,
    procedure: &'static str,
    query: Option<&str>,
) -> Result<Uri, ConnectError> {
    use http::uri::PathAndQuery;
    let base_path = config.base_uri.path().trim_end_matches('/');
    let path_and_query = if base_path.is_empty() && query.is_none() {
        // `from_static` would panic on a byte that is illegal in a path (a
        // space, `#`, non-ASCII); `check_client_spec` only checks the slash
        // shape, so validate here and report it like every other bad URI.
        // `Bytes::from_static` keeps this branch allocation-free.
        PathAndQuery::from_maybe_shared(Bytes::from_static(procedure.as_bytes()))
            .map_err(|e| ConnectError::internal(format!("invalid request path: {e}")))?
    } else {
        let mut s = String::with_capacity(
            base_path.len() + procedure.len() + query.map_or(0, |q| q.len() + 1),
        );
        s.push_str(base_path);
        s.push_str(procedure);
        if let Some(q) = query {
            s.push('?');
            s.push_str(q);
        }
        PathAndQuery::from_maybe_shared(Bytes::from(s))
            .map_err(|e| ConnectError::internal(format!("invalid request path: {e}")))?
    };
    let mut parts = http::uri::Parts::default();
    parts.scheme = config.base_uri.scheme().cloned();
    parts.authority = config.base_uri.authority().cloned();
    parts.path_and_query = Some(path_and_query);
    Uri::from_parts(parts).map_err(|e| {
        ConnectError::internal(format!(
            "invalid request URI from base {}: {e}",
            config.base_uri
        ))
    })
}

/// The entry point that matches a stream shape, for error messages.
fn entry_point_for(stream_type: StreamType) -> &'static str {
    match stream_type {
        StreamType::Unary => "call_unary",
        StreamType::ClientStream => "call_client_stream",
        StreamType::ServerStream => "call_server_stream",
        StreamType::BidiStream => "call_bidi_stream",
    }
}

/// Validate a caller-supplied [`Spec`] against the entry point it reached.
///
/// Generated clients always pass a matching client-origin spec; these checks
/// exist for hand-written callers, where the mistakes below would otherwise
/// surface far from their cause (a protocol error from the server, a client
/// interceptor observing `SpecOrigin::Server`, a mangled request URI). All
/// are caller bugs, so the error is `Internal`, in every build profile.
fn check_client_spec(
    spec: Spec,
    expected: StreamType,
    entry_point: &str,
) -> Result<(), ConnectError> {
    if spec.stream_type != expected {
        return Err(ConnectError::internal(format!(
            "{entry_point} called with a {:?} Spec for {}; use {}",
            spec.stream_type,
            spec.procedure,
            entry_point_for(spec.stream_type),
        )));
    }
    if spec.origin != SpecOrigin::Client {
        return Err(ConnectError::internal(format!(
            "{entry_point} called with a server-side Spec for {}; pass \
             FOO_SPEC.with_origin(SpecOrigin::Client) or Spec::client(..)",
            spec.procedure,
        )));
    }
    if !crate::spec::procedure_is_well_formed(spec.procedure) {
        return Err(ConnectError::internal(format!(
            "Spec::procedure {:?} must look like \"/package.Service/Method\"",
            spec.procedure,
        )));
    }
    Ok(())
}

/// Enforce a client-side deadline by wrapping a future in `timeout_at`.
///
/// gRPC deadline semantics: the deadline applies to the **entire call** from
/// start to completion, not per-message (grpc-java #4814, confirmed by
/// maintainers). When the deadline fires, all subsequent operations on the
/// call return `DEADLINE_EXCEEDED` — matching grpc-java's `onError` behavior
/// and connect-go's `ctx.Err()` check before each body read.
///
/// Returns the future's result if it completes before deadline, or
/// `Err(ConnectError::deadline_exceeded)` if the deadline fires first. If
/// `deadline` is `None`, the future runs unbounded.
async fn with_deadline<F, T>(
    deadline: Option<std::time::Instant>,
    fut: F,
) -> Result<T, ConnectError>
where
    F: Future<Output = Result<T, ConnectError>>,
{
    match deadline {
        None => fut.await,
        Some(d) => {
            // std::time::Instant → tokio::time::Instant (tokio's timer needs its own type).
            let tokio_deadline = tokio::time::Instant::from_std(d);
            tokio::time::timeout_at(tokio_deadline, fut)
                .await
                .map_err(|_| ConnectError::deadline_exceeded("client-side deadline exceeded"))?
        }
    }
}

/// Has the call's deadline passed?
///
/// The single definition of "past the deadline" for classifying errors that
/// surface around a timeout. `with_deadline` decides when to *stop* waiting;
/// this decides how to *describe* a failure that arrived on its own, which
/// several paths need and which must agree between them.
/// Note for tests: this reads the real clock, while `with_deadline` runs on
/// tokio's. Under `#[tokio::test(start_paused = true)]` virtual time advances
/// and this does not, so a paused-time test that delivers a body *error* and
/// expects the timeout classification will not get it. Use real time for
/// those; paused time is fine when the timer is what you are exercising.
fn deadline_elapsed(deadline: Option<std::time::Instant>) -> bool {
    deadline.is_some_and(|d| std::time::Instant::now() >= d)
}

/// As [`map_transport_send_error`], but a transport fault (`unavailable`)
/// after the deadline has passed is `deadline_exceeded`: a server enforcing
/// the same deadline resets the stream, and that can beat the local timer.
fn classify_send_error<E>(
    err: E,
    context: &str,
    deadline: Option<std::time::Instant>,
) -> ConnectError
where
    E: std::error::Error + Send + Sync + 'static,
{
    let err = map_transport_send_error(err, context);
    if err.code != ErrorCode::Unavailable || !deadline_elapsed(deadline) {
        return err;
    }
    let cause = err.message.as_deref().unwrap_or(context);
    ConnectError::deadline_exceeded(format!("deadline elapsed before a response: {cause}"))
        .with_source(err)
}

/// Classify a transport error that surfaced while reading a response body.
///
/// A server enforcing the same deadline aborts the RPC independently, so its
/// RST_STREAM can beat the local timer: the body read fails first and the
/// call reports a transport fault for what is really a timeout. Which of the
/// two wins is down to timer coarseness and scheduler delay, so the same call
/// can report either code run to run.
///
/// The missing-`grpc-status` path a few hundred lines below already resolves
/// this by deadline rather than by arrival order; this applies the same rule
/// to the body-read sites, and both now share [`deadline_elapsed`] so they
/// cannot disagree.
///
/// `internal` is the wrong answer here because it attributes the failure to
/// this client when the cause was a timeout the caller asked for.
///
/// Either way the read error is kept as the result's
/// [source](ConnectError::with_source), the shape
/// [`ConnectError::unavailable_from_transport`] gives send-time failures:
/// its `Display` text goes in `message`, the typed error is retained for
/// `downcast_ref`. Unlike [`map_transport_send_error`], a `ConnectError`
/// found in the read error is not surfaced verbatim — the read failure is
/// always reported as this client's, with that error as its cause. That
/// holds for the `deadline_exceeded` arm too — the deadline only explains
/// *why* the stream died, and the error that reported it (a reset, a closed
/// connection) is still the most specific fact available. The deadline
/// errors that stay source-less are those [`with_deadline`] synthesises
/// when the local timer fires first; there is nothing to attach.
///
/// The bound is `Into<Box<dyn Error>>` rather than `Error` so that bodies
/// whose error type is already the boxed form (`http_body_util::Limited`,
/// `Either`, a `BoxBody<_, Box<dyn Error + Send + Sync>>`) qualify; the
/// concrete type behind the box still downcasts.
fn classify_body_read_error(
    context: &str,
    error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    deadline: Option<std::time::Instant>,
) -> ConnectError {
    let error = error.into();
    if deadline_elapsed(deadline) {
        ConnectError::deadline_exceeded(format!("{context} after the deadline elapsed: {error}"))
    } else {
        ConnectError::internal(format!("{context}: {error}"))
    }
    .with_source(error)
}

/// Response from a unary RPC call.
///
/// Contains the decoded response message along with response headers and
/// trailing metadata.
#[derive(Debug)]
pub struct UnaryResponse<Resp> {
    headers: http::HeaderMap,
    body: Resp,
    trailers: http::HeaderMap,
}

impl<Resp> UnaryResponse<Resp> {
    /// Returns the response headers.
    #[must_use]
    pub fn headers(&self) -> &http::HeaderMap {
        &self.headers
    }

    /// Consume the response, returning just the body.
    ///
    /// For generated clients this is an [`OwnedView`] — zero-copy, move
    /// semantics, suitable for keeping the decoded body around without
    /// copying. Field access on it goes through
    /// [`reborrow()`](OwnedView::reborrow); for inline reads prefer
    /// [`view()`](Self::view), and for an owned struct use
    /// [`into_owned()`](Self::into_owned).
    #[must_use]
    pub fn into_view(self) -> Resp {
        self.body
    }

    /// Returns the trailing metadata.
    #[must_use]
    pub fn trailers(&self) -> &http::HeaderMap {
        &self.trailers
    }

    /// Consume the response, returning `(headers, body, trailers)`.
    #[must_use]
    pub fn into_parts(self) -> (http::HeaderMap, Resp, http::HeaderMap) {
        (self.headers, self.body, self.trailers)
    }
}

/// Convenience for the common generated-client case where the body is an
/// [`OwnedView`]. Generated unary client methods always return this shape.
impl<V> UnaryResponse<OwnedView<V>>
where
    V: MessageView<'static>,
{
    /// Consume the response and return the fully-owned message, discarding
    /// headers and trailers.
    ///
    /// This allocates and copies all borrowed fields (strings, bytes, nested
    /// messages). Prefer zero-copy view access via
    /// [`view()`](UnaryResponse::view) unless you need to pass the owned
    /// struct to code that expects it, or store it in a collection.
    ///
    /// ```rust,ignore
    /// let owned: FooResponse = client.foo(req).await?.into_owned();
    /// ```
    ///
    /// Infallible — see [`into_owned_parts()`](Self::into_owned_parts) for
    /// the argument.
    #[must_use]
    pub fn into_owned(self) -> V::Owned {
        self.into_owned_parts().1
    }

    /// Consume the response, returning `(headers, owned message, trailers)`.
    ///
    /// The metadata-preserving sibling of [`into_owned()`](Self::into_owned),
    /// for callers that also need the response's header and trailer
    /// metadata.
    ///
    /// Infallible: [`OwnedView::to_owned_message`] cannot fail, because an
    /// `OwnedView` can only come from buffa's wire decoder and conversion
    /// replays under the budget the decode already charged.
    #[must_use]
    pub fn into_owned_parts(self) -> (http::HeaderMap, V::Owned, http::HeaderMap) {
        (self.headers, self.body.to_owned_message(), self.trailers)
    }
}

/// Zero-copy read access for [`OwnedView`] bodies whose view supports
/// reborrowing (every buffa-generated view does).
impl<V> UnaryResponse<OwnedView<V>>
where
    V: ViewReborrow,
{
    /// Borrow the response message view, tied to `&self`.
    ///
    /// Field access on the returned view is zero-copy:
    ///
    /// ```rust,ignore
    /// let resp = client.foo(req).await?;
    /// assert_eq!(resp.view().name, "expected");  // &str, no allocation
    /// ```
    ///
    /// See also [`into_view()`](UnaryResponse::into_view) to keep the decoded
    /// body and [`into_owned()`](UnaryResponse::into_owned) for an owned
    /// struct.
    #[must_use]
    pub fn view(&self) -> &V::Reborrowed<'_> {
        self.body.reborrow()
    }
}

/// Report a failed response decode.
///
/// Exceeding the element-memory budget is the one decode failure the caller
/// can act on — the response is well-formed, just larger than this client
/// agreed to materialize — so it says which knob to raise. Every other
/// variant keeps the bare message, because naming a limit there would send
/// someone chasing a setting that cannot help. `DecodeError` is
/// `#[non_exhaustive]`, hence the catch-all arm.
fn decode_response_error(e: buffa::DecodeError) -> ConnectError {
    match e {
        // `ResourceExhausted`, not `internal`, and deliberately: this is the
        // same class as the `max_message_size` overflow above it, which
        // already uses that code. `internal` reads as "the client broke" and
        // would route a raise-and-retry caller into an on-call page.
        buffa::DecodeError::ElementMemoryLimitExceeded => ConnectError::new(
            ErrorCode::ResourceExhausted,
            format!(
                "failed to decode response: {e}; if this server is trusted, raise \
                 CallOptions::with_element_memory_limit or \
                 ClientConfig::with_default_element_memory_limit"
            ),
        ),
        _ => ConnectError::internal(format!("failed to decode response: {e}")),
    }
}

/// Decode a response message as an `OwnedView` from bytes.
///
/// For proto-encoded responses, this is a true zero-copy decode — the view borrows
/// directly from the response bytes. For JSON-encoded responses, the data is first
/// deserialized to an owned message, then re-encoded to proto bytes and decoded as
/// a view. This JSON round-trip adds overhead relative to owned-type decoding, but
/// is negligible compared to JSON parsing itself.
///
/// `options` carries the caller's decode limits, and bounds the protobuf
/// decode on both paths — the JSON arm re-encodes and decodes under the same
/// limits rather than taking buffa's defaults. The `serde_json` parse that
/// precedes it is bounded by `max_message_size` alone.
fn decode_response_view<RespView>(
    data: Bytes,
    format: CodecFormat,
    options: &buffa::DecodeOptions,
) -> Result<OwnedView<RespView>, ConnectError>
where
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    match format {
        CodecFormat::Proto => {
            OwnedView::<RespView>::decode_with_options(data, options).map_err(decode_response_error)
        }
        #[cfg(feature = "json")]
        CodecFormat::Json => {
            let owned: RespView::Owned = serde_json::from_slice(&data).map_err(|e| {
                ConnectError::internal(format!("failed to decode JSON response: {e}"))
            })?;
            // This is `OwnedView::from_owned` inlined so the decode half can
            // take the caller's limits — `from_owned` uses buffa's defaults,
            // which made the knob a silent no-op for JSON clients. The
            // round-trip itself is not new: a view has to borrow from proto
            // bytes, and serde hands us an owned message.
            //
            // `try_encode_to_vec`, not `encode_to_vec`: the latter panics
            // past 2 GiB, and this size is chosen by the peer.
            let bytes = Bytes::from(buffa::Message::try_encode_to_vec(&owned).map_err(|e| {
                ConnectError::internal(format!("failed to re-encode for view: {e}"))
            })?);
            OwnedView::<RespView>::decode_with_options(bytes, options)
                .map_err(decode_response_error)
        }
        #[cfg(not(feature = "json"))]
        CodecFormat::Json => Err(ConnectError::unimplemented(
            crate::codec::JSON_FEATURE_DISABLED,
        )),
    }
}

/// Make a unary RPC call.
///
/// This is the core function used by generated clients to make RPC calls.
/// It handles encoding, compression, and protocol details.
///
/// `spec` identifies the method and must have
/// [`SpecOrigin::Client`]. Generated clients pass
/// their per-method `*_SPEC` constant with
/// [`.with_origin(SpecOrigin::Client)`](Spec::with_origin); a hand-written
/// caller does the same, or builds one with
/// [`Spec::client("/pkg.Service/Method", StreamType::Unary)`](Spec::client),
/// chaining [`with_idempotency_level`](Spec::with_idempotency_level) when
/// known (see [`Spec::client`] for callers whose method names are only
/// known at runtime). The request path is `spec.procedure` under
/// `config.base_uri`.
///
/// # Errors
///
/// Besides transport, protocol, and decode failures: `Internal`, before
/// anything is sent, if `spec` is not a client-side [`StreamType::Unary`]
/// spec with a well-formed procedure — a caller bug that generated clients
/// cannot produce. The other entry points apply the same check for their
/// stream shape.
pub async fn call_unary<T, Req, RespView>(
    transport: &T,
    config: &ClientConfig,
    spec: Spec,
    request: Req,
    options: CallOptions,
) -> Result<UnaryResponse<OwnedView<RespView>>, ConnectError>
where
    T: ClientTransport,
    <T::ResponseBody as Body>::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    Req: buffa::Message + crate::codec::JsonSerialize,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    check_client_spec(spec, StreamType::Unary, "call_unary")?;
    let options = effective_options(config, options);
    let uri = procedure_uri(config, spec.procedure, None)?;

    // Encode the request body
    let body = match config.codec_format {
        CodecFormat::Proto => request.encode_to_bytes(),
        CodecFormat::Json => encode_json(&request)?,
    };

    // Apply compression and framing based on protocol.
    // Connect unary: compression at HTTP level (Content-Encoding) — the
    //   header must only be set when the body is ACTUALLY compressed (bug
    //   if the compression policy skips small messages but we still send
    //   Content-Encoding).
    // gRPC/gRPC-Web: compression at envelope level — the `grpc-encoding`
    //   header declares the algorithm used WHEN the per-message envelope
    //   flag is set, so it's fine to send even if the policy decides not
    //   to compress a particular message.
    let (body, applied_content_encoding) = match config.protocol {
        Protocol::Grpc | Protocol::GrpcWeb => {
            let compression_for_encoder = config.request_compression.as_ref().map(|enc| {
                (
                    std::sync::Arc::new(config.compression.clone()),
                    enc.as_str(),
                )
            });
            let mut encoder = crate::envelope::EnvelopeEncoder::new(
                compression_for_encoder,
                config.compression_policy.with_override(options.compress),
            );
            let mut buf = bytes::BytesMut::new();
            tokio_util::codec::Encoder::encode(&mut encoder, body, &mut buf)
                .map_err(|e| ConnectError::internal(format!("envelope encode failed: {e}")))?;
            (buf.freeze(), None)
        }
        Protocol::Connect => {
            if let Some(ref encoding) = config.request_compression {
                let effective_policy = config.compression_policy.with_override(options.compress);
                if effective_policy.should_compress(body.len()) {
                    let compressed = config.compression.compress(encoding, &body)?;
                    (compressed, Some(encoding.as_str()))
                } else {
                    (body, None)
                }
            } else {
                (body, None)
            }
        }
    };

    // Compute deadline BEFORE sending the request, matching how Go's
    // ctx.Deadline() works. The server enforces the same deadline via
    // grpc-timeout, so by the time we check, the elapsed time since
    // request start is what matters.
    let deadline = client_deadline(options.timeout, config.protocol);

    // Build the HTTP request with protocol-aware headers
    let mut builder = Request::builder().method(http::Method::POST).uri(uri);
    builder = add_unary_request_headers(builder, config, options.timeout, applied_content_encoding);

    // Merge user-provided headers (last, so they can override anything)
    let headers = builder.headers_mut().unwrap();
    for (name, value) in &options.headers {
        headers.append(name.clone(), value.clone());
    }

    let http_request = builder
        .body(full_body(body))
        .map_err(|e| ConnectError::internal(format!("failed to build request: {e}")))?;

    // Enforce client-side deadline on send + parse. The server also
    // enforces via grpc-timeout/connect-timeout-ms header, but a hung or
    // misbehaving server shouldn't block the client indefinitely.
    with_deadline(deadline, async {
        let response = transport
            .send(http_request)
            .await
            .map_err(|e| classify_send_error(e, "request failed", deadline))?;

        match config.protocol {
            Protocol::Connect => {
                parse_connect_unary_response(response, config, &options, deadline).await
            }
            Protocol::Grpc | Protocol::GrpcWeb => {
                parse_grpc_unary_response(response, config, &options, deadline).await
            }
        }
    })
    .await
}

/// Make an idempotent unary RPC call via HTTP GET (Connect protocol only).
///
/// The request is encoded into URL query parameters per the Connect spec:
/// `?connect=v1[&base64=1][&compression=<enc>]&encoding=<codec>&message=<payload>`.
///
/// For proto (or any binary codec), the message is URL-safe base64-encoded
/// without padding and `base64=1` is set. For JSON, the message is
/// percent-encoded directly (no base64). Compression adds `compression=`
/// and always uses base64 (compressed bytes are binary).
///
/// GET requests are cacheable by browsers/proxies/CDNs — useful for
/// side-effect-free queries. Only the Connect protocol supports this;
/// gRPC/gRPC-Web are POST-only.
///
/// `spec` identifies the method as for [`call_unary`]. Its
/// [`idempotency_level`](Spec::idempotency_level) is **not** consulted:
/// choosing GET is the caller's decision.
///
/// # Deterministic encoding
///
/// For effective caching, the encoded message should be deterministic (same
/// domain object → same bytes). buffa's proto encoder is deterministic
/// (fields walked in field-number order). serde_json is NOT guaranteed
/// deterministic — if you need JSON + caching, consider a custom serializer.
///
/// # Errors
///
/// Returns `invalid_argument` if `config.protocol` is not `Connect`;
/// `Internal` for a mismatched `spec` (see [`call_unary`]).
pub async fn call_unary_get<T, Req, RespView>(
    transport: &T,
    config: &ClientConfig,
    spec: Spec,
    request: Req,
    options: CallOptions,
) -> Result<UnaryResponse<OwnedView<RespView>>, ConnectError>
where
    T: ClientTransport,
    <T::ResponseBody as Body>::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    Req: buffa::Message + crate::codec::JsonSerialize,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    check_client_spec(spec, StreamType::Unary, "call_unary_get")?;
    // Connect GET is a Connect-protocol-only feature.
    if !matches!(config.protocol, Protocol::Connect) {
        return Err(ConnectError::invalid_argument(
            "call_unary_get requires Protocol::Connect (gRPC/gRPC-Web are POST-only)",
        ));
    }

    let options = effective_options(config, options);

    // Encode the request body
    let body = match config.codec_format {
        CodecFormat::Proto => request.encode_to_bytes(),
        CodecFormat::Json => encode_json(&request)?,
    };

    // Apply compression if configured (compression makes base64 mandatory).
    let (payload, compressed_with) = if let Some(ref encoding) = config.request_compression {
        let effective_policy = config.compression_policy.with_override(options.compress);
        if effective_policy.should_compress(body.len()) {
            let compressed = config.compression.compress(encoding, &body)?;
            (compressed, Some(encoding.as_str()))
        } else {
            (body, None)
        }
    } else {
        (body, None)
    };

    // Build the query string. Per spec:
    // - proto/binary OR compressed → URL-safe base64 (no padding) + base64=1
    // - uncompressed JSON → percent-encode directly (it's UTF-8 text)
    let is_binary_codec = matches!(config.codec_format, CodecFormat::Proto);
    let use_base64 = is_binary_codec || compressed_with.is_some();

    let encoded_message = if use_base64 {
        // RFC 4648 §5 URL-safe base64, no padding (matching connect-go's
        // base64.RawURLEncoding.EncodeToString).
        use base64::Engine;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&payload)
    } else {
        // Percent-encode the JSON bytes directly. It's valid UTF-8 by
        // construction (serde_json::to_vec produces UTF-8). Use a
        // conservative encode set — query component.
        percent_encoding::percent_encode(&payload, percent_encoding::NON_ALPHANUMERIC).to_string()
    };

    let encoding_name = match config.codec_format {
        CodecFormat::Proto => "proto",
        CodecFormat::Json => "json",
    };

    let query =
        build_connect_get_query(use_base64, compressed_with, encoding_name, &encoded_message);

    let uri = procedure_uri(config, spec.procedure, Some(&query))?;

    let deadline = client_deadline(options.timeout, Protocol::Connect);

    // GET request: no body, no Content-Type, no Content-Encoding.
    // Timeout still goes in the header (spec: "timeouts, if specified,
    // remain specified using HTTP headers rather than query parameters").
    let mut builder = Request::builder().method(http::Method::GET).uri(uri);
    if let Some(timeout) = options.timeout {
        builder = builder.header(
            crate::codec::header::TIMEOUT_MS,
            format_timeout(timeout, Protocol::Connect),
        );
    }
    // Accept-Encoding so the server can compress the response.
    if let Some(accept) = config.compression.accept_encoding_value() {
        builder = builder.header(http::header::ACCEPT_ENCODING, accept.clone());
    }

    // Merge user-provided headers
    let headers = builder.headers_mut().unwrap();
    for (name, value) in &options.headers {
        headers.append(name.clone(), value.clone());
    }

    let http_request = builder
        .body(full_body(Bytes::new()))
        .map_err(|e| ConnectError::internal(format!("failed to build GET request: {e}")))?;

    with_deadline(deadline, async {
        let response = transport
            .send(http_request)
            .await
            .map_err(|e| classify_send_error(e, "GET request failed", deadline))?;

        // Response format is identical to POST unary Connect.
        parse_connect_unary_response(response, config, &options, deadline).await
    })
    .await
}

/// Assemble the Connect Unary-Get query string.
///
/// Servers must accept any parameter order; the spec's Query-Get ABNF rule
/// fixes the order so the variable-length `message` comes last and the
/// prefix is stable for shared HTTP caches: `connect`, `base64`,
/// `compression`, `encoding`, `message` ("Clients should order parameters as
/// shown in the Query-Get rule above to maximize hit rates on shared
/// caches" — <https://connectrpc.com/docs/protocol#unary-get-request>).
/// connect-go and the conformance reference-server order check both follow
/// this rule.
fn build_connect_get_query(
    use_base64: bool,
    compression: Option<&str>,
    encoding: &str,
    encoded_message: &str,
) -> String {
    let mut query = String::with_capacity(
        "connect=v1&encoding=&message=".len()
            + if use_base64 { "&base64=1".len() } else { 0 }
            + compression.map_or(0, |c| "&compression=".len() + c.len())
            + encoding.len()
            + encoded_message.len(),
    );
    query.push_str("connect=v1");
    if use_base64 {
        query.push_str("&base64=1");
    }
    if let Some(enc) = compression {
        query.push_str("&compression=");
        query.push_str(enc);
    }
    query.push_str("&encoding=");
    query.push_str(encoding);
    query.push_str("&message=");
    query.push_str(encoded_message);
    query
}

/// Stamp a terminal error with the metadata its response delivered.
///
/// The response-parsing paths build errors several layers from the
/// response — a bounded body read, a decompression provider, a codec — and
/// none of those layers has the headers. Rather than teach each of them,
/// the parse functions map their errors through this on the way out.
fn with_response_metadata<'a>(
    headers: &'a http::HeaderMap,
    trailers: &'a http::HeaderMap,
) -> impl Fn(ConnectError) -> ConnectError + 'a {
    move |mut err| {
        err.set_response_headers(headers.clone());
        if !trailers.is_empty() {
            err.set_trailers(trailers.clone());
        }
        err
    }
}

/// Remap decompression error codes for payloads received from the server.
///
/// The compression providers classify malformed input as `invalid_argument`
/// and unknown encodings as `unimplemented`, which is the right attribution
/// when a server decompresses a request. On the client the payload is a
/// response, so the fault lies with the server (or an intermediary), not
/// with the caller:
///
/// - `unimplemented` (unknown encoding) becomes `internal`: the server
///   chose an encoding the client never advertised.
/// - `invalid_argument` (malformed payload) becomes `data_loss`: the bytes
///   arrived but were corrupt. This deliberately diverges from connect-go,
///   which reports `invalid_argument` in both directions; `data_loss`
///   describes the failure without implying the request was at fault.
fn map_response_decompression_error(mut e: ConnectError) -> ConnectError {
    match e.code {
        ErrorCode::Unimplemented => e.code = ErrorCode::Internal,
        ErrorCode::InvalidArgument => e.code = ErrorCode::DataLoss,
        _ => {}
    }
    e
}

/// Parse a Connect protocol unary response.
async fn parse_connect_unary_response<B, RespView>(
    response: Response<B>,
    config: &ClientConfig,
    options: &CallOptions,
    deadline: Option<std::time::Instant>,
) -> Result<UnaryResponse<OwnedView<RespView>>, ConnectError>
where
    B: Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    let status = response.status();
    if !status.is_success() {
        let response_headers = response.headers().clone();
        let mut trailers = http::HeaderMap::new();
        let mut headers = http::HeaderMap::new();
        for (name, value) in &response_headers {
            if let Some(trailer_name) = name.as_str().strip_prefix("trailer-") {
                if let Ok(name) = http::header::HeaderName::from_bytes(trailer_name.as_bytes()) {
                    trailers.append(name, value.clone());
                }
            } else {
                headers.append(name.clone(), value.clone());
            }
        }

        let error_encoding = response_headers
            .get(http::header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_owned());

        let max_err_body_size = options
            .max_message_size
            .unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE);

        let body = collect_body_bounded(response.into_body(), max_err_body_size, deadline)
            .await
            .map_err(|mut e| {
                e.set_response_headers(headers.clone());
                e.set_trailers(trailers.clone());
                e
            })?;

        // Decompress if the server set Content-Encoding. If decompression
        // fails (unknown encoding, corrupt data), the body is unusable — skip
        // JSON parsing and fall through to the HTTP-status-based error below.
        let body = match error_encoding {
            Some(encoding) => {
                match config
                    .compression
                    .decompress_with_limit(&encoding, body, max_err_body_size)
                {
                    Ok(decompressed) => decompressed,
                    Err(e) => {
                        tracing::debug!(
                            "failed to decompress Connect error response ({encoding}): {e}"
                        );
                        let mut err = ConnectError::new(
                            http_status_to_error_code(status),
                            format!("HTTP error {}", status.as_u16()),
                        );
                        err.set_response_headers(headers);
                        err.set_trailers(trailers);
                        return Err(err);
                    }
                }
            }
            None => body,
        };

        if let Ok(error) = serde_json::from_slice::<ConnectErrorResponse>(&body) {
            let code = error
                .code
                .as_deref()
                .and_then(|s| s.parse::<ErrorCode>().ok())
                .unwrap_or_else(|| http_status_to_error_code(status));
            let mut err = ConnectError::new(code, error.message.unwrap_or_default());
            err.details = error.details;
            err.set_response_headers(headers);
            err.set_trailers(trailers);
            return Err(err);
        }

        let code = http_status_to_error_code(status);
        let mut err = ConnectError::new(
            code,
            format!(
                "HTTP error {}: {}",
                status.as_u16(),
                String::from_utf8_lossy(&body)
            ),
        );
        err.set_response_headers(headers);
        err.set_trailers(trailers);
        return Err(err);
    }

    let mut resp_headers = http::HeaderMap::new();
    let mut resp_trailers = http::HeaderMap::new();
    for (name, value) in response.headers() {
        if let Some(trailer_name) = name.as_str().strip_prefix("trailer-") {
            if let Ok(name) = http::header::HeaderName::from_bytes(trailer_name.as_bytes()) {
                resp_trailers.append(name, value.clone());
            }
        } else {
            resp_headers.append(name.clone(), value.clone());
        }
    }

    if let Err(mut err) =
        validate_connect_response_content_type(&resp_headers, config.codec_format, false)
    {
        err.set_trailers(resp_trailers);
        return Err(err);
    }

    let response_encoding = response
        .headers()
        .get(http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    let max_message_size = options
        .max_message_size
        .unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE);

    // Everything below fails after a complete response was received, so
    // every error out of it carries that response's metadata.
    let attach = with_response_metadata(&resp_headers, &resp_trailers);

    let body = collect_body_bounded(response.into_body(), max_message_size, deadline)
        .await
        .map_err(&attach)?;

    let body = if let Some(encoding) = response_encoding {
        config
            .compression
            .decompress_with_limit(&encoding, body, max_message_size)
            .map_err(map_response_decompression_error)
            .map_err(&attach)?
    } else {
        body
    };

    if body.len() > max_message_size {
        return Err(attach(ConnectError::new(
            ErrorCode::ResourceExhausted,
            format!(
                "message size {} exceeds limit {}",
                body.len(),
                max_message_size
            ),
        )));
    }

    let message =
        decode_response_view::<RespView>(body, config.codec_format, &options.decode_options())
            .map_err(&attach)?;
    drop(attach);

    Ok(UnaryResponse {
        headers: resp_headers,
        body: message,
        trailers: resp_trailers,
    })
}

/// Parse a gRPC/gRPC-Web unary response.
///
/// For gRPC: body is a single envelope, trailers via HTTP/2 trailers.
/// For gRPC-Web: body contains envelope + 0x80 trailer frame.
async fn parse_grpc_unary_response<B, RespView>(
    response: Response<B>,
    config: &ClientConfig,
    options: &CallOptions,
    deadline: Option<std::time::Instant>,
) -> Result<UnaryResponse<OwnedView<RespView>>, ConnectError>
where
    B: Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    let status = response.status();
    let resp_headers = response.headers().clone();

    check_grpc_response_head(status, &resp_headers, config.protocol, config.codec_format)?;

    // Check for unsupported compression before reading the body
    let response_encoding = resp_headers
        .get("grpc-encoding")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    if let Some(ref enc) = response_encoding
        && enc != "identity"
        && !config.compression.supports(enc)
    {
        let mut err = ConnectError::internal(format!("unsupported response compression: {enc}"));
        err.set_response_headers(resp_headers);
        return Err(err);
    }

    // Read response body frame-by-frame to capture both data and HTTP/2 trailers.
    // Using collect().to_bytes() would lose the trailers.
    let mut body = std::pin::pin!(response.into_body());
    let mut buf = BytesMut::new();
    let mut grpc_trailers = http::HeaderMap::new();
    let mut has_body_data = false;
    // For unary/client-stream, expect at most one envelope + trailer.
    // Cap buffer to prevent a malicious server from forcing unbounded allocation.
    let max_buf_size = options
        .max_message_size
        .unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE)
        .saturating_add(crate::envelope::HEADER_SIZE)
        .saturating_add(RESPONSE_BUFFER_TRAILER_SLACK);

    loop {
        match std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
            Some(Ok(frame)) => {
                if frame.is_data() {
                    if let Ok(data) = frame.into_data() {
                        if !data.is_empty() {
                            has_body_data = true;
                        }
                        let remaining = max_buf_size.saturating_sub(buf.len());
                        let append_len = data.len().min(remaining);
                        buf.extend_from_slice(&data[..append_len]);
                        if matches!(config.protocol, Protocol::GrpcWeb)
                            && let Some(trailer_end) = grpc_web_trailer_frame_end(&buf)
                        {
                            buf.truncate(trailer_end);
                            break;
                        }
                        if append_len < data.len() {
                            return Err(ConnectError::resource_exhausted(format!(
                                "response body size exceeds limit {max_buf_size}"
                            )));
                        }
                    }
                } else if frame.is_trailers()
                    && let Ok(trailers) = frame.into_trailers()
                {
                    grpc_trailers = trailers;
                }
            }
            Some(Err(e)) => {
                // The body of a non-200 response is read only to find a gRPC
                // status, and the HTTP status is reported below when there is
                // none, so a read that dies part-way through (a proxy that
                // resets the stream after its error headers) still reports the
                // status rather than the read failure.
                if status.is_success() {
                    return Err(classify_body_read_error(
                        "failed to read response body",
                        e,
                        deadline,
                    ));
                }
                break;
            }
            None => break,
        }
    }

    // Determine the authoritative source for grpc-status:
    // - If HTTP/2 trailers have grpc-status, use those (highest priority)
    // - If body has a gRPC-Web trailer frame, use that
    // - Only if no body data AND no HTTP/2 trailers, fall back to initial headers
    //   (trailers-only response)
    let mut message_data: Option<Bytes> = None;
    let mut message_count = 0u32;

    while !buf.is_empty() {
        // A set high bit marks a gRPC-Web trailer frame.
        if buf[0] & crate::envelope::flags::GRPC_WEB_TRAILER != 0 {
            if !matches!(config.protocol, Protocol::GrpcWeb) {
                // Plain gRPC defines no flag in the high bit, and envelope
                // decoding ignores unknown bits, so accepting the frame here
                // would let a data envelope overwrite the HTTP/2 trailers.
                return Err(body_parse_error(
                    status,
                    resp_headers,
                    format!(
                        "invalid gRPC response framing: envelope flag {:#04x} \
                         (gRPC-Web trailer marker) is not valid on a plain gRPC response",
                        buf[0]
                    ),
                ));
            }
            let decompression = response_encoding
                .as_deref()
                .map(|enc| (&config.compression, enc));
            if let Some(trailers) =
                parse_grpc_web_trailer_frame_with_compression(&buf, decompression)
            {
                grpc_trailers = trailers;
            }
            break;
        }

        let grpc_max_msg = options
            .max_message_size
            .unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE);

        let envelope = match Envelope::decode_with_limit(&mut buf, grpc_max_msg) {
            Ok(Some(env)) => env,
            Ok(None) => break,
            Err(e) => {
                return Err(body_parse_error(
                    status,
                    resp_headers,
                    format!("envelope decode failed: {e}"),
                ));
            }
        };

        if message_count > 0 {
            let mut err = ConnectError::unimplemented(
                "received multiple response messages where exactly one was expected",
            );
            err.set_response_headers(resp_headers);
            return Err(err);
        }

        let data = if envelope.is_compressed() {
            let enc = response_encoding.as_deref().ok_or_else(|| {
                ConnectError::internal("received compressed message without grpc-encoding header")
            })?;
            if enc == "identity" {
                return Err(ConnectError::internal(
                    "received compressed message with identity encoding",
                ));
            }
            config
                .compression
                .decompress_with_limit(enc, envelope.data, grpc_max_msg)
                .map_err(map_response_decompression_error)?
        } else {
            envelope.data
        };

        message_count += 1;
        message_data = Some(data);
    }

    // Check for errors in trailers (HTTP/2 trailers or gRPC-Web trailer frame).
    // If we have trailers from HTTP/2 or gRPC-Web, those take precedence.
    // Only fall back to initial headers if no body data was received (trailers-only).
    let status_from_headers = grpc_trailers.is_empty() && !has_body_data;
    let effective_trailers = if status_from_headers {
        // Trailers-only response: initial headers contain the status
        &resp_headers
    } else {
        &grpc_trailers // empty when no trailers were found
    };

    if let Some(mut err) = parse_grpc_error_from_trailers(effective_trailers) {
        if status_from_headers {
            // The status came from the initial headers, so the entries copied
            // alongside it are response metadata, not trailing metadata:
            // `content-type` and friends must not surface from
            // `ConnectError::trailers()`. They stay reachable through
            // `response_headers()`, set below.
            err.trailers_mut().clear();
        }
        err.set_response_headers(resp_headers);
        return Err(err);
    }

    // A non-200 response is an error even when the gRPC status says otherwise
    // or is missing entirely; an error status found above is the more specific
    // report, so this is only reached when there was none. Refusing a success
    // delivered on a non-200 is the one place this is stricter than grpc-go,
    // which having decided the reply is gRPC accepts it.
    if !status.is_success() {
        let code = http_status_to_error_code(status);
        let mut err = ConnectError::new(code, format!("HTTP error {}", status.as_u16()));
        err.set_response_headers(resp_headers);
        return Err(err);
    }

    // For missing grpc-status, synthesize an error.
    // If a deadline was set and has passed, map to DEADLINE_EXCEEDED per the gRPC
    // spec: RST_STREAM CANCEL is upgraded to DeadlineExceeded when the deadline
    // has elapsed (matching grpc-go and connect-go behavior).
    if effective_trailers.get("grpc-status").is_none() {
        let mut err = if deadline_elapsed(deadline) {
            // Terser than the body-read path's message on purpose: there is
            // no transport error here to carry, only a missing trailer.
            ConnectError::deadline_exceeded("request timeout")
        } else {
            ConnectError::internal("gRPC response missing grpc-status trailer")
        };
        err.set_response_headers(resp_headers);
        return Err(err);
    }

    let data = match message_data {
        Some(data) => data,
        None => {
            // No message data — this is an error for unary/client-stream RPCs.
            let mut err = ConnectError::unimplemented("gRPC response contained no message data");
            err.set_response_headers(resp_headers);
            return Err(err);
        }
    };

    if let Some(max_size) = options.max_message_size
        && data.len() > max_size
    {
        return Err(ConnectError::new(
            ErrorCode::ResourceExhausted,
            format!("message size {} exceeds limit {}", data.len(), max_size),
        ));
    }

    let message =
        decode_response_view::<RespView>(data, config.codec_format, &options.decode_options())?;

    Ok(UnaryResponse {
        headers: resp_headers,
        body: message,
        trailers: grpc_trailers,
    })
}

/// Validate the `content-type` of a 200 Connect response against the
/// client's configured codec and the RPC shape it was made for.
///
/// A response that is a Connect content-type for the shape but not the
/// configured codec's is `internal`, because the peer speaks Connect and the
/// two sides disagree; anything else is `unknown`, because the peer —
/// typically a proxy's error page — is not speaking Connect at all. For a
/// stream "a Connect content-type" is the `application/connect+*` family,
/// as in connect-go's `validateResponse`; for unary it is exactly
/// `application/proto` or `application/json`, where connect-go draws the
/// line at `application/*`. Media-type parameters (`; charset=utf-8`) are
/// ignored, and the match is exact and case-sensitive after they are
/// stripped (as in connect-go and the gRPC validator), so
/// `application/protobuf` is `unknown` rather than a prefix match for
/// `application/proto`. A JSON reply in a non-UTF-8 `charset` is `internal`.
///
/// A missing header is accepted, the same policy as the gRPC validator and
/// the unary Connect path. connect-go rejects an absent header as `unknown`,
/// but an intermediary that strips `content-type` from an otherwise
/// well-formed reply would then turn a success into an error for no gain.
/// The cost is that a header-less body that is not Connect fails on its
/// framing instead, with whatever code the framing failure carries.
///
/// Only meaningful on the 200 path: a non-200 Connect response carries a
/// JSON error body whatever its content-type, and the callers parse that
/// first so HTTP status keeps precedence.
fn validate_connect_response_content_type(
    resp_headers: &http::HeaderMap,
    codec_format: CodecFormat,
    is_streaming: bool,
) -> Result<(), ConnectError> {
    let Some(resp_content_type) = resp_headers.get(http::header::CONTENT_TYPE) else {
        return Ok(());
    };

    let ct = resp_content_type.to_str().unwrap_or("");
    let ct_normalized = ct
        .split_once(';')
        .map_or(ct, |(media_type, _params)| media_type)
        .trim();
    let expected = Protocol::Connect.response_content_type(codec_format, is_streaming);
    // Protobuf JSON is always UTF-8.
    let charset_supported = codec_format != CodecFormat::Json || !has_unsupported_charset(ct);
    if ct_normalized == expected && charset_supported {
        return Ok(());
    }

    let same_family = if is_streaming {
        ct_normalized.starts_with("application/connect+")
    } else {
        ct_normalized == content_type::PROTO || ct_normalized == content_type::JSON
    };
    let code = if same_family {
        ErrorCode::Internal
    } else {
        ErrorCode::Unknown
    };
    let mut err = ConnectError::new(
        code,
        format!("unexpected content-type: {ct} (expected {expected})"),
    );
    err.set_response_headers(resp_headers.clone());
    Err(err)
}

/// Validate the `content-type` of a gRPC / gRPC-Web response against the
/// client's configured protocol and codec.
///
/// The family/error-code classification follows connect-go: same-family codec
/// mismatches are `internal`, while responses outside the configured gRPC
/// family are `unknown`. Connect-rust deliberately preserves its existing
/// compatibility behavior: parameters are ignored, a missing header is
/// accepted, and the bare `application/grpc` / `application/grpc-web` family
/// is accepted for every configured codec. In particular, proxies such as
/// Envoy can synthesize trailers-only replies using the bare family type
/// regardless of the request subtype.
fn validate_grpc_response_content_type(
    resp_headers: &http::HeaderMap,
    protocol: Protocol,
    codec_format: CodecFormat,
) -> Result<(), ConnectError> {
    debug_assert!(
        matches!(protocol, Protocol::Grpc | Protocol::GrpcWeb),
        "gRPC response content-type validation is only for gRPC/gRPC-Web"
    );

    let Some(resp_content_type) = resp_headers.get(http::header::CONTENT_TYPE) else {
        return Ok(());
    };

    let ct = resp_content_type.to_str().unwrap_or("");
    let ct_normalized = ct
        .split_once(';')
        .map_or(ct, |(media_type, _params)| media_type)
        .trim();
    // gRPC and gRPC-Web use the same response media type for every RPC shape.
    let expected = protocol.response_content_type(codec_format, false);
    let (bare, family_prefix) = match protocol {
        Protocol::Grpc => ("application/grpc", "application/grpc+"),
        Protocol::GrpcWeb => ("application/grpc-web", "application/grpc-web+"),
        // Unreachable per the debug_assert above; treat as valid rather than
        // misclassify a Connect response in release builds.
        Protocol::Connect => return Ok(()),
    };

    if ct_normalized == expected || ct_normalized == bare {
        return Ok(());
    }

    let code = if ct_normalized.starts_with(family_prefix) {
        ErrorCode::Internal
    } else {
        ErrorCode::Unknown
    };
    let mut err = ConnectError::new(
        code,
        format!("unexpected content-type: {ct} (expected {expected})"),
    );
    err.set_response_headers(resp_headers.clone());
    Err(err)
}

/// Gate a gRPC / gRPC-Web response on its HTTP status and `content-type`
/// before anything reads `grpc-status`, so the unary and streaming parsers
/// classify the same response head the same way.
///
/// grpc-go decides gRPC-ness from the content-type and then discards the HTTP
/// status entirely; connect-go decides from the HTTP status and never reads
/// the gRPC one. This sits between them: a non-2xx reply that is not speaking
/// gRPC reports its HTTP status, because that is the code telling the caller
/// whether to retry, and a `text/html` rejection would flatten every proxy
/// failure to `unknown`.
///
/// A wrong content-type is positive evidence the peer is not speaking gRPC,
/// so it is rejected here even when a `grpc-status` header is present. An
/// absent one is not: a proxy that drops `content-type` from its local reply
/// may still send `grpc-status`, so that reply passes and its trailers-only
/// status is honoured by the caller.
///
/// Callers must have established a gRPC-family `protocol`; see
/// [`validate_grpc_response_content_type`].
fn check_grpc_response_head(
    status: http::StatusCode,
    resp_headers: &http::HeaderMap,
    protocol: Protocol,
    codec_format: CodecFormat,
) -> Result<(), ConnectError> {
    let content_type = validate_grpc_response_content_type(resp_headers, protocol, codec_format);
    let speaks_grpc = content_type.is_ok()
        && (resp_headers.contains_key(http::header::CONTENT_TYPE)
            || resp_headers.contains_key("grpc-status"));
    if !status.is_success() && !speaks_grpc {
        return Err(match content_type {
            // Reuse the rejection: it already carries the response headers, and
            // its message becomes the detail on the HTTP status.
            Err(mut err) => {
                let detail = err.message.take().unwrap_or_default();
                err.code = http_status_to_error_code(status);
                err.message = Some(format!("HTTP error {}: {detail}", status.as_u16()));
                err
            }
            Ok(()) => {
                let mut err = ConnectError::new(
                    http_status_to_error_code(status),
                    format!("HTTP error {}", status.as_u16()),
                );
                err.set_response_headers(resp_headers.clone());
                err
            }
        });
    }
    content_type
}

/// Terminal record for a client stream: why it ended and what trailing
/// metadata arrived. Written exactly once (by `message()`); read by the
/// sticky replay, [`ServerStream::error()`], and
/// [`ServerStream::trailers()`] — one fact, three readers, so they cannot
/// disagree.
#[derive(Debug)]
struct StreamEnd {
    /// `Ok(())` is a clean end (the RPC succeeded).
    outcome: Result<(), ConnectError>,
    trailers: Option<http::HeaderMap>,
}

impl StreamEnd {
    /// Give a failed end the metadata the response already delivered: the
    /// response headers, which a `ServerStream` cannot exist without, and
    /// the trailing metadata whenever the end carried any. Applied at the
    /// one site that writes the record rather than at each site that
    /// builds one, so no construction path can forget it.
    ///
    /// `self.trailers` is the wire map, which on the gRPC shapes still
    /// holds the status-bearing keys; the error gets the filtered view, so
    /// this recomputes what `parse_grpc_error_from_trailers` already
    /// derived rather than overwriting it with the raw set.
    fn attach_metadata(&mut self, headers: &http::HeaderMap) {
        if let Err(e) = &mut self.outcome {
            e.set_response_headers(headers.clone());
            if let Some(trailers) = &self.trailers {
                e.set_trailers(error_metadata_from_trailers(trailers));
            }
        }
    }

    fn replay<T>(&self) -> Result<Option<T>, ConnectError> {
        match &self.outcome {
            Ok(()) => Ok(None),
            Err(e) => Err(e.clone()),
        }
    }
}

/// Lets `?` lift decode/transport/deadline errors out of the decode loop.
/// Every such site fires before any termination metadata exists, so
/// `trailers: None` is correct at all of them; ends that carry trailers
/// construct their `StreamEnd` explicitly.
impl From<ConnectError> for StreamEnd {
    fn from(e: ConnectError) -> Self {
        StreamEnd {
            outcome: Err(e),
            trailers: None,
        }
    }
}

/// What one body poll produced.
enum BodyPoll {
    /// A DATA frame.
    Data(Bytes),
    /// HTTP/2 (or HTTP/1.1 chunked) trailers — the body's final frame.
    Trailers(http::HeaderMap),
    /// Body exhausted.
    Eof,
}

/// Response from a server-streaming RPC.
///
/// Provides incremental access to response messages as they arrive from the server.
/// Messages are decoded one at a time from the HTTP response body using the
/// [`message()`](ServerStream::message) method, which returns `Ok(None)` for
/// a clean end and `Err` for a failed RPC — `?` is the complete error
/// handling. Trailing metadata becomes available after the stream ends.
///
/// # Example
///
/// ```rust,ignore
/// let mut stream = call_server_stream(&transport, &config, SVC_METHOD_SPEC.with_origin(SpecOrigin::Client), req, CallOptions::default()).await?;
/// println!("headers: {:?}", stream.headers());
/// while let Some(msg) = stream.message().await? {
///     println!("got message: {:?}", msg);
/// }
/// if let Some(trailers) = stream.trailers() {
///     println!("trailers: {:?}", trailers);
/// }
/// ```
pub struct ServerStream<B, RespView> {
    headers: http::HeaderMap,
    body: B,
    /// Unconsumed remainder of the current body DATA frame. When one frame
    /// carries several envelopes this keeps the transport's read block alive
    /// between `message()` calls, until the next poll or drop.
    frame: Bytes,
    assembler: EnvelopeAssembler,
    encoding: Option<String>,
    compression: CompressionRegistry,
    codec_format: CodecFormat,
    protocol: Protocol,
    max_message_size: usize,
    element_memory_limit: Option<usize>,
    deadline: Option<std::time::Instant>,
    /// The terminal record; `Some` once the stream has ended, by any cause.
    end: Option<StreamEnd>,
    /// Whether any body DATA frame arrived. Distinguishes a true
    /// Trailers-Only response (empty body; status rides the headers)
    /// from a stream that produced data and was then cut off.
    saw_body_data: bool,
    _phantom: PhantomData<RespView>,
}

impl<B, RespView> ServerStream<B, RespView> {
    /// The buffa decode options this stream's per-message decode uses.
    fn decode_options(&self) -> buffa::DecodeOptions {
        let options = buffa::DecodeOptions::new();
        match self.element_memory_limit {
            Some(bytes) => options.with_element_memory_limit(bytes),
            None => options,
        }
    }
}

// Manual impl: the body type `B` (typically `hyper::body::Incoming`) isn't
// `Debug`, and we don't want to dump the partially-consumed frame anyway.
// Print the stream's observable state for test diagnostics.
impl<B, RespView> std::fmt::Debug for ServerStream<B, RespView> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerStream")
            .field("protocol", &self.protocol)
            .field("codec_format", &self.codec_format)
            .field("encoding", &self.encoding)
            .field("ended", &self.end.is_some())
            .field(
                "error",
                &self.end.as_ref().and_then(|e| e.outcome.as_ref().err()),
            )
            .field(
                "has_trailers",
                &self.end.as_ref().is_some_and(|e| e.trailers.is_some()),
            )
            .field("frame_bytes", &self.frame.len())
            .finish_non_exhaustive()
    }
}

impl<B, RespView> ServerStream<B, RespView>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    /// Returns the response headers.
    #[must_use]
    pub fn headers(&self) -> &http::HeaderMap {
        &self.headers
    }

    /// Fetch the next message from the stream.
    ///
    /// Returns `Ok(Some(msg))` for each message, `Ok(None)` when the stream
    /// ends **cleanly** (gRPC status OK / error-free END_STREAM), or
    /// `Err(...)` for everything else: protocol/decode/deadline errors *and*
    /// a server error carried in the stream's termination metadata (gRPC
    /// trailers, gRPC-Web trailer frame, or Connect END_STREAM envelope).
    /// `Ok(None)` means the RPC succeeded. Terminal errors arrive from
    /// `message()` itself, as in `tonic`.
    ///
    /// Every `Err` is terminal and sticky: the stream will never yield
    /// another message, subsequent calls return the same `Err` (the same
    /// policy as a failed stream construction; stronger than `tonic`, which
    /// yields the error once and then reads as a clean end), and recovery
    /// means making a new call — not re-polling this one. The terminal error also remains
    /// inspectable via [`error()`](Self::error), and
    /// [`trailers()`](Self::trailers) is populated when termination metadata
    /// was received — for both the `Ok(None)` and `Err` ends.
    ///
    /// If a deadline was set on this call (via [`CallOptions::with_timeout`]
    /// or [`ClientConfig::with_default_timeout`]), each `message()` poll is
    /// bounded by it — gRPC deadline semantics are whole-call, so a hung
    /// server won't block indefinitely (matching grpc-java and connect-go).
    ///
    /// # Errors
    ///
    /// A response body that ends without its protocol's termination
    /// metadata is not a clean end and returns `Err` rather than
    /// `Ok(None)`: `internal` for a Connect stream missing its
    /// END_STREAM envelope; for gRPC/gRPC-Web, `internal` when no
    /// trailers arrived at all, `unknown` when trailers arrived without a
    /// `grpc-status`, and `unknown` for a malformed `grpc-status` value —
    /// matching grpc-go's treatment of each case. A Trailers-Only response
    /// carrying `grpc-status: 0` in the headers (empty body) is a clean
    /// end.
    ///
    /// Whatever the cause, the returned error carries the response
    /// metadata: [`ConnectError::response_headers()`] always, and
    /// [`ConnectError::trailers()`] whenever termination metadata arrived.
    pub async fn message<M>(&mut self) -> Result<Option<crate::StreamMessage<M>>, ConnectError>
    where
        // `M` is an output parameter pinned to `RespView`'s owned message —
        // spelled this way round (rather than bounding `RespView::Owned`
        // directly) so the future stays `Send` for concrete generated view
        // types: projecting through the GAT in the bound trips rustc's
        // coroutine-witness auto-trait check (#214).
        RespView: MessageView<'static, Owned = M>,
        M: HasMessageView<View<'static> = RespView>,
    {
        // The outcome is immutable once reported: replay the terminal
        // record without re-entering the body.
        if let Some(end) = &self.end {
            return end.replay();
        }
        match self.next_message_or_end().await {
            Ok(msg) => Ok(Some(crate::StreamMessage::from_owned_view(msg))),
            // The single writer of the terminal record. `message_inner`
            // cannot end the stream without producing one — "ended without
            // recording why" is unrepresentable.
            Err(mut end) => {
                debug_assert!(self.end.is_none(), "terminal record written twice");
                end.attach_metadata(&self.headers);
                self.end.get_or_insert(end).replay()
            }
        }
    }

    /// The decode loop. An `Err` here means **"the stream ended"**, not
    /// "failure" — the [`StreamEnd`] record says whether the end was
    /// clean (`outcome: Ok(())`) or a failure. Plain
    /// decode/transport/deadline errors lift into a `StreamEnd` via
    /// `From`. There is deliberately no way to exit this loop without
    /// producing the terminal record.
    async fn next_message_or_end(&mut self) -> Result<OwnedView<RespView>, StreamEnd> {
        loop {
            let Some(envelope) = self.assembler.feed(&mut self.frame)? else {
                debug_assert!(
                    self.frame.is_empty(),
                    "feed returns None only on an empty frame"
                );
                match self.poll_body().await? {
                    BodyPoll::Data(data) => self.frame = data,
                    BodyPoll::Trailers(trailers) => {
                        return Err(self.classify_grpc_end(Some(trailers)));
                    }
                    BodyPoll::Eof => {
                        if matches!(self.protocol, Protocol::Connect) {
                            // The HTTP body completed cleanly but the Connect
                            // envelope sequence is missing its terminus: a
                            // wire-level error, classified as `internal` the
                            // same way connect-go and other gRPC stacks treat a
                            // failed decompression or an unparseable response.
                            return Err(ConnectError::internal(
                                "Connect streaming response ended without END_STREAM envelope",
                            )
                            .into());
                        }
                        // gRPC / gRPC-Web with no HTTP trailers and no complete
                        // trailer frame: no usable termination metadata.
                        return Err(self.classify_grpc_end(None));
                    }
                }
                continue;
            };

            // gRPC-Web carries its trailers as a final 0x80-flagged frame in
            // the body. (Plain gRPC does not define the bit; the streaming
            // path ignores unknown flag bits, as it always has.)
            if matches!(self.protocol, Protocol::GrpcWeb)
                && envelope.flags & crate::envelope::flags::GRPC_WEB_TRAILER != 0
            {
                // An unparseable frame classifies as `None` (no usable
                // termination metadata).
                let decompression = self.encoding.as_deref().map(|enc| (&self.compression, enc));
                let parsed = parse_grpc_web_trailer_payload(
                    envelope.is_compressed(),
                    &envelope.data,
                    decompression,
                );
                return Err(self.classify_grpc_end(parsed));
            }

            if envelope.is_end_stream() {
                // Connect protocol end-of-stream envelope
                return Err(self.process_end_stream(envelope));
            }

            // Data envelope — decompress (also bounded by `max_message_size`) and decode.
            let data = self.decompress_envelope(envelope)?;
            let msg =
                decode_response_view::<RespView>(data, self.codec_format, &self.decode_options())?;
            return Ok(msg);
        }
    }

    /// The single classification site for gRPC/gRPC-Web stream ends:
    /// given the termination metadata that arrived (HTTP/2 trailers, a
    /// parsed gRPC-Web trailer frame, or `None` when nothing usable did),
    /// decide clean vs failed and produce the terminal record. Connect
    /// ends never come here — they classify in `process_end_stream` or
    /// the missing-END_STREAM arm.
    ///
    /// An end is only clean if a `grpc-status` actually arrived: in the
    /// trailers, or — for Trailers-Only responses (grpc-go emits these
    /// for OK ends with zero messages) — in the response headers, honored
    /// only while no body data has flowed (the unary path's
    /// has_body_data guard: a mid-stream cut after eager headers must not
    /// read as success). No status anywhere is indistinguishable from a
    /// mid-stream cut: past the whole-call deadline the deadline is what
    /// cut the stream (matches grpc-go / connect-go RST_STREAM CANCEL
    /// handling); with trailers present it's `unknown`, without any it's
    /// `internal` — each matching grpc-go.
    ///
    /// A Trailers-Only OK end reports its [`trailers_only_metadata`].
    ///
    /// With an OK status, a body cut inside an envelope is `internal`.
    fn classify_grpc_end(&self, mut trailers: Option<http::HeaderMap>) -> StreamEnd {
        debug_assert!(
            matches!(self.protocol, Protocol::Grpc | Protocol::GrpcWeb),
            "Connect ends classify in process_end_stream / the missing-END_STREAM arm"
        );
        let outcome = match trailers.as_ref().and_then(parse_grpc_error_from_trailers) {
            // A server error — or a present-but-malformed status, which
            // the parse maps to `unknown` — ends the RPC in failure.
            Some(err) => Err(err),
            None => {
                let has_status = |h: &http::HeaderMap| h.contains_key("grpc-status");
                let trailers_only = !self.saw_body_data;
                let status_arrived = trailers.as_ref().is_some_and(has_status)
                    || (trailers_only && has_status(&self.headers));
                if status_arrived && self.assembler.has_partial() {
                    // The body was cut inside an envelope.
                    Err(ConnectError::internal(
                        "response ended with an incomplete envelope",
                    ))
                } else if status_arrived {
                    if trailers.is_none() {
                        trailers = Some(trailers_only_metadata(&self.headers));
                    }
                    Ok(())
                } else if deadline_elapsed(self.deadline) {
                    Err(ConnectError::deadline_exceeded("request timeout"))
                } else if trailers.is_some() {
                    Err(ConnectError::new(
                        ErrorCode::Unknown,
                        "protocol error: grpc-status missing from trailers",
                    ))
                } else {
                    Err(ConnectError::internal("stream ended without grpc-status"))
                }
            }
        };
        StreamEnd { outcome, trailers }
    }

    /// Returns the trailing metadata, if available.
    ///
    /// Only populated after [`message()`](Self::message) reports the end of
    /// the stream, and only when termination metadata was received — for
    /// both the `Ok(None)` and `Err` ends.
    ///
    /// For a gRPC or gRPC-Web Trailers-Only reply this is the response header
    /// block, less `content-type`.
    #[must_use]
    pub fn trailers(&self) -> Option<&http::HeaderMap> {
        self.end.as_ref().and_then(|e| e.trailers.as_ref())
    }

    /// Returns the terminal error that ended the stream, if any — a server
    /// error from the termination metadata (gRPC trailers / Connect
    /// END_STREAM), or a decode/transport/deadline failure.
    ///
    /// [`message()`](Self::message) already returns this same error, so most
    /// callers never need this accessor; it exists for post-hoc inspection
    /// alongside [`trailers()`](Self::trailers).
    #[must_use]
    pub fn error(&self) -> Option<&ConnectError> {
        self.end.as_ref().and_then(|e| e.outcome.as_ref().err())
    }

    /// Poll the body for the next frame. A pure transport reader: it
    /// returns data and trailers as values and never touches the terminal
    /// record. Memory is bounded by the assembler, which checks each
    /// envelope's declared length before allocating for it.
    async fn poll_body(&mut self) -> Result<BodyPoll, ConnectError> {
        loop {
            // The whole-call deadline bounds each frame poll. The
            // equivalence with bounding the entire decode loop rests on
            // three facts: the deadline is an absolute instant, all work
            // between frame polls is non-yielding, and `timeout_at` polls
            // the inner future before the timer (a Ready frame at the
            // deadline wins, in both shapes). It is what lets every
            // terminal cause exit `next_message_or_end` as a `StreamEnd`. (A
            // relative per-poll timeout would break it;
            // `deadline_bounds_multi_frame_message` pins that.)
            let deadline = self.deadline;
            let frame = with_deadline(deadline, async {
                Ok(Pin::new(&mut self.body).frame().await)
            })
            .await?;

            match frame {
                None => return Ok(BodyPoll::Eof),
                Some(Ok(frame)) => {
                    if frame.is_data() {
                        if let Ok(data) = frame.into_data() {
                            if !data.is_empty() {
                                self.saw_body_data = true;
                            }
                            return Ok(BodyPoll::Data(data));
                        }
                    } else if frame.is_trailers()
                        && let Ok(trailers) = frame.into_trailers()
                        && matches!(self.protocol, Protocol::Grpc | Protocol::GrpcWeb)
                    {
                        // HTTP/2 or HTTP/1.1 chunked trailers — used by
                        // gRPC/gRPC-Web. (Connect has no trailer semantics;
                        // such frames are skipped.)
                        return Ok(BodyPoll::Trailers(trailers));
                    }
                }
                Some(Err(e)) => {
                    return Err(classify_body_read_error(
                        "failed to read response body",
                        e,
                        deadline,
                    ));
                }
            }
        }
    }

    /// Decompress a data envelope if needed.
    fn decompress_envelope(&self, envelope: Envelope) -> Result<Bytes, ConnectError> {
        if envelope.is_compressed() {
            let encoding = self.encoding.as_deref().ok_or_else(|| {
                ConnectError::internal(
                    "received compressed message without content-encoding header",
                )
            })?;
            self.compression
                .decompress_with_limit(encoding, envelope.data, self.max_message_size)
                .map_err(map_response_decompression_error)
        } else {
            Ok(envelope.data)
        }
    }

    /// Classify the Connect END_STREAM envelope into the terminal record.
    fn process_end_stream(&self, envelope: Envelope) -> StreamEnd {
        let end_stream_data = match self.decompress_envelope(envelope) {
            Ok(data) => data,
            Err(e) => return e.into(),
        };

        let end_stream = match parse_connect_end_stream(&end_stream_data) {
            Ok(end_stream) => end_stream,
            Err(e) => return e.into(),
        };

        let trailers = end_stream.metadata.map(|metadata| {
            let mut trailers = http::HeaderMap::new();
            append_metadata_capped(&mut trailers, metadata);
            trailers
        });

        let outcome = match end_stream.error {
            Some(err) => Err(end_stream_error_to_connect_error(err)),
            None => Ok(()),
        };

        StreamEnd { outcome, trailers }
    }
}

/// Make a server-streaming RPC call.
///
/// Sends a single request and returns a [`ServerStream`] that yields response
/// messages incrementally as they arrive. Use [`ServerStream::message()`] to
/// read messages one at a time.
///
/// `spec` identifies the method as for [`call_unary`], with
/// [`StreamType::ServerStream`].
///
/// # Errors
///
/// Returns immediately with an error if:
/// - `spec` is mismatched (`Internal`, see [`call_unary`])
/// - The request cannot be encoded or sent
/// - The server responds with a non-200 status (protocol-level error)
/// - A successful response declares a content type incompatible with the
///   configured protocol or codec: `Internal` when it is in the right
///   family (`application/connect+*`, `application/grpc+*`,
///   `application/grpc-web+*`) but names the wrong codec, `Unknown` when it
///   is not in the family at all — typically a proxy's error page. Media-type
///   parameters are ignored, and a response with no `content-type` header is
///   accepted, so an intermediary that strips the header does not fail an
///   otherwise well-formed call.
///
/// Errors that occur during the stream (e.g., in gRPC trailers or the
/// END_STREAM envelope) are returned by [`ServerStream::message()`].
///
/// # Cancellation
///
/// Dropping the returned future or hitting its deadline drops the in-flight
/// transport send with it, so a request that had not finished sending may
/// never reach the server.
pub async fn call_server_stream<T, Req, RespView>(
    transport: &T,
    config: &ClientConfig,
    spec: Spec,
    request: Req,
    options: CallOptions,
) -> Result<ServerStream<T::ResponseBody, RespView>, ConnectError>
where
    T: ClientTransport,
    <T::ResponseBody as Body>::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    Req: buffa::Message + crate::codec::JsonSerialize,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    check_client_spec(spec, StreamType::ServerStream, "call_server_stream")?;
    let options = effective_options(config, options);
    let uri = procedure_uri(config, spec.procedure, None)?;

    // Encode the request body
    let body = match config.codec_format {
        CodecFormat::Proto => request.encode_to_bytes(),
        CodecFormat::Json => encode_json(&request)?,
    };

    // Compress and envelope-frame the request body (streaming protocol
    // requires envelope framing).
    let compression_for_encoder = config.request_compression.as_ref().map(|enc| {
        (
            std::sync::Arc::new(config.compression.clone()),
            enc.as_str(),
        )
    });
    let mut encoder = crate::envelope::EnvelopeEncoder::new(
        compression_for_encoder,
        config.compression_policy.with_override(options.compress),
    );
    let mut request_buf = bytes::BytesMut::new();
    tokio_util::codec::Encoder::encode(&mut encoder, body, &mut request_buf)?;
    let request_body = request_buf.freeze();

    // Compute deadline BEFORE sending, matching Go's ctx.Deadline() semantics
    let deadline = client_deadline(options.timeout, config.protocol);

    // Build the HTTP request with protocol-aware streaming headers
    let mut builder = Request::builder().method(http::Method::POST).uri(uri);
    builder = add_streaming_request_headers(builder, config, options.timeout);

    // Merge user-provided headers (last, so they can override anything)
    let headers = builder.headers_mut().unwrap();
    for (name, value) in &options.headers {
        headers.append(name.clone(), value.clone());
    }

    let http_request = builder
        .body(full_body(request_body))
        .map_err(|e| ConnectError::internal(format!("failed to build request: {e}")))?;

    // Enforce client-side deadline on send + header parsing. Ongoing
    // message() reads are also bounded by the same deadline (inside
    // ServerStream::message) — gRPC deadline semantics are whole-call.
    with_deadline(deadline, async {
        let response = transport
            .send(http_request)
            .await
            .map_err(|e| classify_send_error(e, "request failed", deadline))?;

        make_server_stream(
            response,
            config.protocol,
            &config.compression,
            config.codec_format,
            options.max_message_size,
            options.element_memory_limit,
            deadline,
        )
        .await
    })
    .await
}

/// Construct a [`ServerStream`] from a streaming HTTP response.
///
/// Handles gRPC-family HTTP-status and content-type gating (shared with the
/// unary path via [`check_grpc_response_head`]), trailers-only gRPC error
/// detection, non-200 Connect error body parsing, Connect content-type
/// gating on the 200 path (shared with the unary and client-streaming paths
/// via [`validate_connect_response_content_type`]), and response encoding
/// extraction. Used by both [`call_server_stream`] (passing fields
/// from `&ClientConfig`) and [`BidiStream::message`] (passing fields from its
/// owned `StreamConfig` snapshot).
///
/// Takes individual config fields instead of `&ClientConfig` so callers that
/// need to capture config by value (like `BidiStream`, which outlives the
/// borrow) can share the same code path.
async fn make_server_stream<B, RespView>(
    response: Response<B>,
    protocol: Protocol,
    compression: &CompressionRegistry,
    codec_format: CodecFormat,
    max_message_size: Option<usize>,
    element_memory_limit: Option<usize>,
    deadline: Option<std::time::Instant>,
) -> Result<ServerStream<B, RespView>, ConnectError>
where
    B: Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    let max_message_size = max_message_size.unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE);
    let response_headers = response.headers().clone();
    let status = response.status();

    if matches!(protocol, Protocol::Grpc | Protocol::GrpcWeb) {
        // Same precedence as the unary path: HTTP status and content-type are
        // settled before `grpc-status` is read, so a trailers-only reply in
        // the wrong content-type family is rejected rather than believed.
        check_grpc_response_head(status, &response_headers, protocol, codec_format)?;
        if let Some(mut err) = parse_grpc_error_from_trailers(&response_headers) {
            err.set_response_headers(response_headers);
            return Err(err);
        }
    }

    // Non-200 responses are protocol errors
    if !status.is_success() {
        if matches!(protocol, Protocol::Connect) {
            let error_encoding = response_headers
                .get(http::header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_owned());

            let body =
                collect_body_bounded(response.into_body(), max_message_size, deadline).await?;

            // Decompress if the server set Content-Encoding. On failure,
            // fall through to the generic HTTP-status error below.
            let body = match error_encoding {
                Some(encoding) => {
                    match compression.decompress_with_limit(&encoding, body, max_message_size) {
                        Ok(decompressed) => Some(decompressed),
                        Err(e) => {
                            tracing::debug!(
                                "failed to decompress Connect error response ({encoding}): {e}"
                            );
                            None
                        }
                    }
                }
                None => Some(body),
            };

            if let Some(body) = body
                && let Ok(error) = serde_json::from_slice::<ConnectErrorResponse>(&body)
            {
                let code = error
                    .code
                    .as_deref()
                    .and_then(|s| s.parse::<ErrorCode>().ok())
                    .unwrap_or_else(|| http_status_to_error_code(status));
                let mut err = ConnectError::new(code, error.message.unwrap_or_default());
                err.details = error.details;
                err.set_response_headers(response_headers);
                return Err(err);
            }
        }

        let code = http_status_to_error_code(status);
        let mut err = ConnectError::new(code, format!("HTTP error {}", status.as_u16()));
        err.set_response_headers(response_headers);
        return Err(err);
    }

    if matches!(protocol, Protocol::Connect) {
        // Connect and gRPC share envelope framing, so without this a gRPC
        // reply would be read as Connect messages and a proxy's HTML error
        // page as a corrupt envelope; the gRPC arm settled its content-type
        // above.
        validate_connect_response_content_type(&response_headers, codec_format, true)?;
    }

    // Get the response encoding for compressed envelopes (protocol-aware header)
    let encoding = response_headers
        .get(protocol.content_encoding_header())
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    Ok(ServerStream {
        element_memory_limit,
        headers: response_headers,
        body: response.into_body(),
        frame: Bytes::new(),
        assembler: response_assembler(protocol, max_message_size),
        encoding,
        compression: compression.clone(),
        codec_format,
        protocol,
        max_message_size,
        deadline,
        end: None,
        saw_body_data: false,
        _phantom: PhantomData,
    })
}

// ============================================================================
// BidiStream — bidirectional streaming client
// ============================================================================

/// A request body that pulls envelope-encoded frames from an mpsc channel.
///
/// Used as the request body for bidirectional streaming calls.
/// [`BidiSendHalf::send`] pushes encoded envelopes to the channel's sender;
/// dropping the sender (via [`BidiSendHalf::close_send`]) closes the body,
/// signalling EOF to the server.
struct ChannelBody {
    rx: tokio::sync::mpsc::Receiver<Result<Bytes, ConnectError>>,
}

impl Body for ChannelBody {
    type Data = Bytes;
    type Error = ConnectError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, ConnectError>>> {
        self.rx
            .poll_recv(cx)
            .map(|opt| opt.map(|r| r.map(http_body::Frame::data)))
    }
}

/// A request body that lazily encodes messages from the caller's stream
/// into envelope frames as the transport polls for body data.
///
/// Used by [`call_client_stream`]: making the stream *be* the body hands
/// upload liveness to the HTTP layer. The transport polls for the next
/// frame only while it can send (backpressure is HTTP/2 flow control), a
/// server that ends the RPC early makes the transport stop polling and
/// drop the body, and a server that sends response headers early while
/// still reading the upload keeps receiving frames — none of which needs a
/// library-side pump loop.
///
/// The stream is held in a [`sync_wrapper::SyncWrapper`] so the body is
/// `Sync` (as [`ClientBody`]'s boxing requires) without demanding `Sync`
/// of the caller's stream — the wrapper only ever hands out `&mut` access.
#[pin_project::pin_project]
struct EncodingBody<S> {
    #[pin]
    stream: sync_wrapper::SyncWrapper<S>,
    encoder: crate::envelope::EnvelopeEncoder,
    codec_format: CodecFormat,
    /// Mirror of an encode error also emitted through the body, letting the
    /// call report the precise error instead of a transport-level failure.
    error: std::sync::Arc<std::sync::Mutex<Option<ConnectError>>>,
    /// Set on an encode error or stream exhaustion; the body then reports
    /// end-of-stream without polling the (possibly non-fused) stream again.
    done: bool,
}

impl<S, Req> Body for EncodingBody<S>
where
    S: Stream<Item = Req>,
    Req: buffa::Message + crate::codec::JsonSerialize,
{
    type Data = Bytes;
    type Error = ConnectError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, ConnectError>>> {
        use std::task::Poll;

        let this = self.project();
        if *this.done {
            return Poll::Ready(None);
        }

        let Some(request) = std::task::ready!(this.stream.get_pin_mut().poll_next(cx)) else {
            // `Stream` gives no post-`None` guarantee, so never poll the
            // (possibly non-fused) stream again.
            *this.done = true;
            return Poll::Ready(None);
        };

        let mut record_error = |err: &ConnectError| {
            *this.done = true;
            *this
                .error
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(err.clone());
        };

        let msg_bytes = match this.codec_format {
            CodecFormat::Proto => request.encode_to_bytes(),
            CodecFormat::Json => match encode_json(&request) {
                Ok(bytes) => bytes,
                Err(err) => {
                    record_error(&err);
                    return Poll::Ready(Some(Err(err)));
                }
            },
        };

        let mut envelope_buf = BytesMut::new();
        match tokio_util::codec::Encoder::encode(this.encoder, msg_bytes, &mut envelope_buf) {
            Ok(()) => Poll::Ready(Some(Ok(http_body::Frame::data(envelope_buf.freeze())))),
            Err(err) => {
                record_error(&err);
                Poll::Ready(Some(Err(err)))
            }
        }
    }
}

/// State machine for [`BidiRecvHalf`], the receive side of a [`BidiStream`].
///
/// The transport send is spawned so the HTTP request makes progress
/// immediately (connect, handshake, start streaming the request body from
/// [`ChannelBody`]) regardless of when the caller first calls
/// [`BidiStream::message`]. Without the spawn, a transport whose `send()`
/// future contains the actual connect/stream work (e.g.,
/// [`SharedHttp2Connection`]) would not initiate the request until
/// `message()` is called — so the half-duplex pattern (send all, then
/// read) would buffer into the 32-deep mpsc with nobody draining it, and
/// deadlock on the 33rd send.
///
/// Response initialization is still lazy: `message()` first awaits response
/// HEADERS, then constructs the [`ServerStream`]. Both pending operations stay
/// in this state machine while awaited, so cancelling `message()` does not
/// discard either the response task or a suspended construction step such as
/// Connect error-body parsing. Dropping the [`BidiRecvHalf`] that owns this
/// state (or failing the call at its deadline) aborts the in-flight task
/// instead.
enum RecvState<B, RespView> {
    /// Request initiated in a spawned task; response HEADERS not yet
    /// received. Awaiting the handle yields the [`Response`] once hyper
    /// reads the HEADERS frame.
    AwaitingHeaders(tokio::task::JoinHandle<Result<Response<B>, ConnectError>>),
    /// HEADERS received; response-side stream construction is in progress.
    Constructing(tokio::task::JoinHandle<Result<Box<ServerStream<B, RespView>>, ConnectError>>),
    /// HEADERS received; response-side decoding delegates to [`ServerStream`].
    Ready(Box<ServerStream<B, RespView>>),
    /// Transport error, deadline, or make_server_stream error. Terminal state.
    Failed(ConnectError),
}

/// A bidirectional streaming RPC in progress.
///
/// Returned from [`call_bidi_stream`]. Provides a `send`/`close_send`/`message`
/// API modeled on connect-go's `BidiStreamForClient`.
///
/// # Half-duplex vs full-duplex
///
/// The Connect spec supports both. Half-duplex (send all, then receive all)
/// works on HTTP/1.1 and HTTP/2. Full-duplex (interleaved send/receive) requires
/// HTTP/2. This type does not distinguish — it's the caller's responsibility to
/// respect the protocol in use. On HTTP/1.1, calling `message()` before
/// `close_send()` will block until the request body is complete.
///
/// To drive the two sides from separate tasks, split the stream into
/// independently owned halves with [`into_split()`](Self::into_split).
///
/// # Cancellation
///
/// Dropping the `BidiStream` cancels the call: any in-flight initialization
/// task is aborted, which resets the underlying transport stream. Request
/// messages accepted by [`send()`](Self::send) but not yet transmitted may
/// never reach the server — a caller that needs the request delivered must
/// drive the call to completion via [`message()`](Self::message) before
/// dropping. Cancelling an individual `message()` future is safe and
/// resumable — see [`message()`](Self::message).
///
/// # Example
///
/// ```rust,ignore
/// let mut stream = call_bidi_stream(&transport, &config, SVC_METHOD_SPEC.with_origin(SpecOrigin::Client), CallOptions::default()).await?;
/// stream.send(request1).await?;
/// stream.send(request2).await?;
/// stream.close_send();
/// // `Ok(None)` means a clean end; a failed RPC surfaces as `Err`,
/// // so `?` is the complete error handling.
/// while let Some(msg) = stream.message().await? {
///     println!("got: {msg:?}");
/// }
/// ```
pub struct BidiStream<B, Req, RespView> {
    // Field order is load-bearing for drop: `send` drops first (clean
    // request-body EOF), then `recv`'s Drop aborts any in-flight
    // initialization task. The glue between the two field drops is
    // synchronous, so the spawned task cannot advance in between — the
    // abort still catches anything the old whole-struct Drop would have.
    send: BidiSendHalf<Req>,
    recv: BidiRecvHalf<B, RespView>,
}

// Manual impl: delegate to the halves, which carry the useful state.
impl<B, Req, RespView> std::fmt::Debug for BidiStream<B, Req, RespView> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BidiStream")
            .field("send", &self.send)
            .field("recv", &self.recv)
            .finish()
    }
}

/// The send half of a [`BidiStream`], returned by
/// [`BidiStream::into_split`].
///
/// Owns the request side of the RPC: [`send()`](Self::send) and
/// [`close_send()`](Self::close_send). Dropping the half without calling
/// `close_send` closes the send side the same way (the request body ends
/// cleanly); the RPC itself stays alive as long as the [`BidiRecvHalf`]
/// does. The halves cannot be recombined into a [`BidiStream`].
pub struct BidiSendHalf<Req> {
    tx: Option<tokio::sync::mpsc::Sender<Result<Bytes, ConnectError>>>,
    encoder: crate::envelope::EnvelopeEncoder,
    codec_format: CodecFormat,
    /// Copy of the whole-call deadline; checked before each send.
    deadline: Option<std::time::Instant>,
    _req: PhantomData<Req>,
}

impl<Req> std::fmt::Debug for BidiSendHalf<Req> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BidiSendHalf")
            .field("send_closed", &self.tx.is_none())
            .field("codec_format", &self.codec_format)
            .finish_non_exhaustive()
    }
}

/// The receive half of a [`BidiStream`], returned by
/// [`BidiStream::into_split`].
///
/// Owns the response side of the RPC: [`message()`](Self::message) plus the
/// [`headers()`](Self::headers), [`trailers()`](Self::trailers), and
/// [`error()`](Self::error) accessors. Dropping this half cancels the RPC
/// (any in-flight initialization task is aborted and the transport stream
/// is reset), after which sends on the [`BidiSendHalf`] fail. The halves
/// cannot be recombined into a [`BidiStream`].
pub struct BidiRecvHalf<B, RespView> {
    // State machine: AwaitingHeaders -> Constructing -> Ready or Failed
    recv: RecvState<B, RespView>,
    /// The trailers of a Trailers-Only error, which never builds a stream.
    failed_trailers: Option<http::HeaderMap>,
    /// Config snapshot for constructing ServerStream when headers arrive.
    /// Captured by value (not &) because the stream outlives call_bidi_stream.
    stream_config: StreamConfig,
}

impl<B, RespView> std::fmt::Debug for BidiRecvHalf<B, RespView> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (recv_state, recv_error) = match &self.recv {
            RecvState::AwaitingHeaders(_) => ("AwaitingHeaders", None),
            RecvState::Constructing(_) => ("Constructing", None),
            RecvState::Ready(_) => ("Ready", None),
            RecvState::Failed(err) => ("Failed", Some(err)),
        };
        f.debug_struct("BidiRecvHalf")
            .field("recv_state", &recv_state)
            .field("protocol", &self.stream_config.protocol)
            .field("codec_format", &self.stream_config.codec_format)
            .field("recv_error", &recv_error)
            .finish_non_exhaustive()
    }
}

// Dropping the receive half aborts any in-flight initialization task.
// Without this, a task left in `AwaitingHeaders` or `Constructing` would
// detach on drop and — absent a call deadline — could be pinned indefinitely
// by a server that stalls response HEADERS or a Connect error body without
// ever ending the stream. Abandoning the receive half abandons the RPC, so
// nothing can consume the task's result anyway. (This also covers dropping
// a whole `BidiStream`, which contains this half.)
impl<B, RespView> Drop for BidiRecvHalf<B, RespView> {
    fn drop(&mut self) {
        match &self.recv {
            RecvState::AwaitingHeaders(task) => task.abort(),
            RecvState::Constructing(task) => task.abort(),
            RecvState::Ready(_) | RecvState::Failed(_) => {}
        }
    }
}

/// Snapshot of ClientConfig fields needed to construct the inner ServerStream
/// once response headers arrive. Avoids holding a borrow across awaits.
#[derive(Debug)]
struct StreamConfig {
    protocol: Protocol,
    codec_format: CodecFormat,
    compression: CompressionRegistry,
    max_message_size: Option<usize>,
    element_memory_limit: Option<usize>,
    deadline: Option<std::time::Instant>,
}

impl<Req> BidiSendHalf<Req>
where
    Req: buffa::Message + crate::codec::JsonSerialize,
{
    /// Send a request message.
    ///
    /// # Errors
    ///
    /// Returns an error if [`close_send`](Self::close_send) was already
    /// called, if the whole-call deadline has passed, or if the server has
    /// closed the stream. In the latter case, receive on the other half —
    /// [`BidiRecvHalf::message()`] — to retrieve the server's error. (The
    /// same error is returned when the [`BidiRecvHalf`] was dropped, which
    /// cancels the RPC.)
    pub async fn send(&mut self, msg: Req) -> Result<(), ConnectError> {
        // Check the whole-call deadline before each send, matching
        // connect-go's ctx.Err() check in duplexHTTPCall.Send().
        if let Some(d) = self.deadline
            && std::time::Instant::now() >= d
        {
            return Err(ConnectError::deadline_exceeded(
                "client-side deadline exceeded",
            ));
        }

        let Some(tx) = &self.tx else {
            return Err(ConnectError::internal("send after close_send"));
        };

        // Encode message (proto or JSON) then envelope-frame (with optional
        // compression). Same logic as call_server_stream's request encoding.
        let msg_bytes = match self.codec_format {
            CodecFormat::Proto => msg.encode_to_bytes(),
            CodecFormat::Json => encode_json(&msg)?,
        };

        let mut envelope_buf = BytesMut::new();
        tokio_util::codec::Encoder::encode(&mut self.encoder, msg_bytes, &mut envelope_buf)?;

        tx.send(Ok(envelope_buf.freeze())).await.map_err(|_| {
            // Channel receiver dropped — the body stream has been consumed
            // or the HTTP request task has exited. The server likely sent
            // an error; message() will surface it.
            ConnectError::unavailable("stream closed by server (call message() for error)")
        })
    }

    /// Close the send side of the stream. Idempotent.
    ///
    /// After this, only receiving is possible. For half-duplex use
    /// (HTTP/1.1), this must be called before receiving. Dropping the half
    /// has the same effect.
    pub fn close_send(&mut self) {
        self.tx = None; // drop sender → channel closes → body signals EOF
    }
}

impl<B, RespView> BidiRecvHalf<B, RespView>
where
    B: Body<Data = Bytes> + Send + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    /// Receive the next response message.
    ///
    /// The first call awaits response headers (lazily, so full-duplex
    /// servers that wait for a request before sending headers don't deadlock).
    /// Subsequent calls decode envelopes from the response body stream.
    /// If this future is dropped while response initialization is still pending,
    /// the initialization remains in the stream and the next `message()` call
    /// resumes it. Actual initialization failures remain terminal and sticky.
    ///
    /// # Errors
    ///
    /// Returns `Ok(None)` only when the server finished **cleanly**; a
    /// server error carried in the termination metadata is returned as
    /// `Err`, sticky across calls — see [`ServerStream::message()`] for the
    /// full contract. The first call also reports the response-head
    /// rejections [`call_server_stream`] lists — a non-200 status or an
    /// incompatible content type — since that is where the head arrives.
    pub async fn message<M>(&mut self) -> Result<Option<crate::StreamMessage<M>>, ConnectError>
    where
        // Same output-parameter shape as `ServerStream::message` — see the
        // bound comment there (#214). `B` and `RespView` must also be
        // `'static` because response-side construction is retained in a
        // spawned task while the caller's `message()` future may be dropped.
        B: 'static,
        RespView: MessageView<'static, Owned = M> + 'static,
        M: HasMessageView<View<'static> = RespView>,
    {
        loop {
            match &mut self.recv {
                RecvState::AwaitingHeaders(task) => {
                    // Bound the response-HEADERS wait by the whole-call
                    // deadline. The JoinHandle stays in `self.recv` while it
                    // is pending, so cancelling this `message()` future does
                    // not detach the task or lose its eventual response.
                    let response = match with_deadline(self.stream_config.deadline, async {
                        // Reborrow rather than move so `task` stays usable
                        // for the abort in the failure arm below.
                        (&mut *task).await.map_err(|e| {
                            // JoinError's Display already distinguishes
                            // panic from cancellation.
                            ConnectError::internal(format!("transport send task failed: {e}"))
                        })?
                    })
                    .await
                    {
                        Ok(response) => response,
                        Err(e) => {
                            // Deadline (or join) failure is terminal: abort
                            // the response task rather than detaching it —
                            // the RPC is dead, so nothing will ever consume
                            // its result. No-op if the task already finished.
                            task.abort();
                            self.recv = RecvState::Failed(e.clone());
                            return Err(e);
                        }
                    };

                    let protocol = self.stream_config.protocol;
                    let codec_format = self.stream_config.codec_format;
                    let compression = self.stream_config.compression.clone();
                    let max_message_size = self.stream_config.max_message_size;
                    let element_memory_limit = self.stream_config.element_memory_limit;
                    let deadline = self.stream_config.deadline;

                    let construct_task = tokio::spawn(async move {
                        // `make_server_stream` can await while collecting a
                        // non-200 Connect error body, before a `ServerStream`
                        // exists to enforce the call deadline.
                        let stream = with_deadline(
                            deadline,
                            make_server_stream(
                                response,
                                protocol,
                                &compression,
                                codec_format,
                                max_message_size,
                                element_memory_limit,
                                deadline,
                            ),
                        )
                        .await?;

                        Ok(Box::new(stream))
                    });

                    self.recv = RecvState::Constructing(construct_task);
                }
                RecvState::Constructing(task) => {
                    // The construction task stays in `self.recv` while it is
                    // pending, so cancellation during Connect error-body
                    // collection can be resumed by the next `message()` call.
                    let result = match task.await {
                        Ok(result) => result,
                        Err(e) => Err(ConnectError::internal(format!(
                            "response stream construction task failed: {e}"
                        ))),
                    };

                    match result {
                        Ok(stream) => self.recv = RecvState::Ready(stream),
                        Err(e) => {
                            let headers = e.response_headers();
                            if headers.contains_key("grpc-status") {
                                self.failed_trailers = Some(trailers_only_metadata(headers));
                            }
                            self.recv = RecvState::Failed(e.clone());
                            return Err(e);
                        }
                    }
                }
                RecvState::Ready(stream) => return stream.message().await,
                RecvState::Failed(e) => return Err(e.clone()),
            }
        }
    }

    /// Response headers. `None` until the first [`message()`](Self::message)
    /// call completes response initialization (a cancelled first `message()`
    /// can leave this `None` even after the HEADERS frame arrived). After a
    /// failed response, the headers its error carries, if any.
    #[must_use]
    pub fn headers(&self) -> Option<&http::HeaderMap> {
        match &self.recv {
            RecvState::Ready(s) => Some(s.headers()),
            // A failed response's headers ride on its error.
            RecvState::Failed(e) if !e.response_headers().is_empty() => Some(e.response_headers()),
            _ => None,
        }
    }

    /// Trailing metadata. Only populated after [`message()`](Self::message)
    /// reports the end of the stream (`Ok(None)` or the terminal `Err`).
    ///
    /// For a gRPC or gRPC-Web Trailers-Only reply, OK or an error, this is
    /// the response header block, less `content-type`.
    #[must_use]
    pub fn trailers(&self) -> Option<&http::HeaderMap> {
        match &self.recv {
            RecvState::Ready(s) => s.trailers(),
            RecvState::Failed(_) => self.failed_trailers.as_ref(),
            _ => None,
        }
    }

    /// Terminal error that ended the stream, if any — a server error from
    /// the END_STREAM envelope (Connect) or trailers (gRPC), or a
    /// decode/transport/deadline failure. [`message()`](Self::message)
    /// already returns this same error, so most callers never need this
    /// accessor; it exists for post-hoc inspection alongside
    /// [`trailers()`](Self::trailers). Returns `None` while response
    /// initialization is still in progress — including after a cancelled
    /// first `message()` call whose retained initialization has since
    /// failed; call `message()` again to surface that error.
    #[must_use]
    pub fn error(&self) -> Option<&ConnectError> {
        match &self.recv {
            RecvState::Ready(s) => s.error(),
            RecvState::Failed(e) => Some(e),
            _ => None,
        }
    }
}

impl<B, Req, RespView> BidiStream<B, Req, RespView> {
    /// Split the stream into independently owned send and receive halves,
    /// so the two sides can be driven from separate tasks (full duplex).
    ///
    /// Interleaved, response-dependent use — receiving an answer before
    /// sending the next message — requires an HTTP/2 transport, exactly as
    /// with an unsplit stream: on HTTP/1.1 no response arrives until the
    /// request body is complete, so a task waiting on the other half's
    /// progress deadlocks. Prefer moving each half into its own spawned
    /// task (as below) over storing them in named struct fields — the
    /// halves' full type parameters include the transport body type, which
    /// task-local inference names for you.
    ///
    /// The halves are plain moves of the stream's two sides — no locking is
    /// added — and there is no way to reassemble them. Semantics carried by
    /// each half:
    ///
    /// - Dropping the [`BidiSendHalf`] (or calling
    ///   [`close_send()`](BidiSendHalf::close_send)) ends the request body
    ///   cleanly; the RPC continues until the receive half finishes.
    /// - Dropping the [`BidiRecvHalf`] cancels the RPC — as when dropping a
    ///   whole `BidiStream` — after which sends on the other half fail.
    /// - When [`send()`](BidiSendHalf::send) fails because the server closed
    ///   the stream, the server's error is retrieved from the *receive* half
    ///   via [`message()`](BidiRecvHalf::message).
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let (mut send, mut recv) = stream.into_split();
    /// let reader = tokio::spawn(async move {
    ///     while let Some(msg) = recv.message().await? {
    ///         println!("got: {msg:?}");
    ///     }
    ///     Ok::<_, connectrpc::ConnectError>(())
    /// });
    /// for req in requests {
    ///     send.send(req).await?;
    /// }
    /// send.close_send();
    /// reader.await.expect("reader task")?;
    /// ```
    #[must_use]
    pub fn into_split(self) -> (BidiSendHalf<Req>, BidiRecvHalf<B, RespView>) {
        (self.send, self.recv)
    }
}

impl<B, Req, RespView> BidiStream<B, Req, RespView>
where
    B: Body<Data = Bytes> + Send + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    Req: buffa::Message + crate::codec::JsonSerialize,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    /// Send a request message.
    ///
    /// # Errors
    ///
    /// See [`BidiSendHalf::send`] for the error contract.
    pub async fn send(&mut self, msg: Req) -> Result<(), ConnectError> {
        self.send.send(msg).await
    }

    /// Close the send side of the stream. Idempotent.
    /// See [`BidiSendHalf::close_send`].
    pub fn close_send(&mut self) {
        self.send.close_send();
    }

    /// Receive the next response message.
    ///
    /// # Errors
    ///
    /// See [`BidiRecvHalf::message`] for the full contract.
    pub async fn message<M>(&mut self) -> Result<Option<crate::StreamMessage<M>>, ConnectError>
    where
        B: 'static,
        RespView: MessageView<'static, Owned = M> + 'static,
        M: HasMessageView<View<'static> = RespView>,
    {
        self.recv.message().await
    }

    /// Response headers. See [`BidiRecvHalf::headers`].
    #[must_use]
    pub fn headers(&self) -> Option<&http::HeaderMap> {
        self.recv.headers()
    }

    /// Trailing metadata. See [`BidiRecvHalf::trailers`].
    #[must_use]
    pub fn trailers(&self) -> Option<&http::HeaderMap> {
        self.recv.trailers()
    }

    /// Terminal error that ended the stream, if any.
    /// See [`BidiRecvHalf::error`].
    #[must_use]
    pub fn error(&self) -> Option<&ConnectError> {
        self.recv.error()
    }
}

/// Make a bidirectional-streaming RPC call.
///
/// Opens a stream to the server and returns a [`BidiStream`] handle for
/// sending request messages and receiving responses. No messages are sent
/// until the first [`BidiStream::send`] call.
///
/// The response future is stored and awaited lazily on the first
/// [`BidiStream::message`] call — this supports full-duplex servers that
/// wait for the first request message before sending response headers.
///
/// `spec` identifies the method as for [`call_unary`], with
/// [`StreamType::BidiStream`].
///
/// # Errors
///
/// Returns `Internal` before opening the stream for a mismatched `spec`
/// (see [`call_unary`]). Transport and protocol errors surface from
/// [`BidiStream::message`].
///
/// # Example
///
/// ```rust,ignore
/// let mut stream = call_bidi_stream::<_, MyReq, MyRespView>(
///     &transport, &config, MY_SERVICE_METHOD_SPEC.with_origin(SpecOrigin::Client), CallOptions::default(),
/// ).await?;
/// stream.send(req).await?;
/// stream.close_send();
/// while let Some(msg) = stream.message().await? { /* ... */ }
/// ```
pub async fn call_bidi_stream<T, Req, RespView>(
    transport: &T,
    config: &ClientConfig,
    spec: Spec,
    options: CallOptions,
) -> Result<BidiStream<T::ResponseBody, Req, RespView>, ConnectError>
where
    T: ClientTransport,
    <T::ResponseBody as Body>::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    Req: buffa::Message + crate::codec::JsonSerialize,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    check_client_spec(spec, StreamType::BidiStream, "call_bidi_stream")?;
    let options = effective_options(config, options);
    let uri = procedure_uri(config, spec.procedure, None)?;

    // Set up the channel-backed request body. Channel depth 32 matches
    // typical h2 stream window; sends beyond this backpressure naturally.
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, ConnectError>>(32);
    let body: ClientBody = ChannelBody { rx }.boxed();

    // Envelope encoder for send() — same compression setup as server-stream.
    let compression_for_encoder = config.request_compression.as_ref().map(|enc| {
        (
            std::sync::Arc::new(config.compression.clone()),
            enc.as_str(),
        )
    });
    let encoder = crate::envelope::EnvelopeEncoder::new(
        compression_for_encoder,
        config.compression_policy.with_override(options.compress),
    );

    let deadline = client_deadline(options.timeout, config.protocol);

    // Build the HTTP request with protocol-aware streaming headers
    let mut builder = Request::builder().method(http::Method::POST).uri(uri);
    builder = add_streaming_request_headers(builder, config, options.timeout);

    let headers = builder.headers_mut().unwrap();
    for (name, value) in &options.headers {
        headers.append(name.clone(), value.clone());
    }

    let http_request = builder
        .body(body)
        .map_err(|e| ConnectError::internal(format!("failed to build request: {e}")))?;

    // Spawn the transport send so the request initiates immediately and
    // ChannelBody gets polled as sends happen, independent of when the
    // caller first calls message(). See RecvState doc for the deadlock
    // this avoids.
    //
    // Uses tokio::spawn directly (not spawn_detached) because
    // RecvState::AwaitingHeaders needs JoinHandle<Result<...>>. There is a
    // second such site: `message()` spawns the RecvState::Constructing task.
    // If wasm32+client becomes supported, factor both into a
    // spawn_with_result helper that bridges via oneshot on wasm.
    let response_fut = transport.send(http_request);
    let response_task = tokio::spawn(async move {
        response_fut
            .await
            .map_err(|e| classify_send_error(e, "request failed", deadline))
    });

    Ok(BidiStream {
        send: BidiSendHalf {
            tx: Some(tx),
            encoder,
            codec_format: config.codec_format,
            deadline,
            _req: PhantomData,
        },
        recv: BidiRecvHalf {
            recv: RecvState::AwaitingHeaders(response_task),
            failed_trailers: None,
            stream_config: StreamConfig {
                protocol: config.protocol,
                codec_format: config.codec_format,
                compression: config.compression.clone(),
                max_message_size: options.max_message_size,
                element_memory_limit: options.element_memory_limit,
                deadline,
            },
        },
    })
}

/// Make a client-streaming RPC call.
///
/// Sends multiple request messages as envelope-framed data and receives a single
/// envelope-framed response with END_STREAM. Returns a [`UnaryResponse`] containing
/// the decoded response message along with headers and trailers.
///
/// The request body IS the stream: each item yielded by `requests` is
/// encoded into an envelope frame as the transport asks for the next chunk
/// of body data. The transport begins sending as soon as the first message
/// is available, backpressure is the HTTP layer's own flow control, and
/// peak memory stays around one envelope rather than the full concatenated
/// body.
///
/// `requests` is an asynchronous [`Stream`], so messages can be produced as
/// they become available (paced by timers, read from sockets, forwarded from
/// channels) without buffering the whole request up front. The
/// [`ClientRequestStream`] bound additionally requires `Send + 'static`
/// because the stream backs the request body, which can outlive the call
/// frame and move across threads — yield owned messages (no borrows of
/// local data), or feed the call from a channel-backed stream. For a
/// collection that is already in hand, wrap it with [`stream_iter`]:
///
/// ```rust,ignore
/// let resp = call_client_stream(
///     &transport, &config, SVC_METHOD_SPEC.with_origin(SpecOrigin::Client),
///     connectrpc::stream_iter(vec![req1, req2]),
///     CallOptions::default(),
/// ).await?;
/// ```
///
/// Because the transport owns the polling of `requests`, upload liveness
/// follows HTTP semantics: a server that ends the RPC while `requests` is
/// still pending (for example, rejecting the call partway through the
/// upload) produces a response and the call returns without draining the
/// stream, while a server that merely sends response headers early and
/// keeps consuming the upload keeps receiving messages.
///
/// # Cancellation
///
/// Dropping the returned future (caller cancellation) or letting its deadline
/// expire drops the in-flight transport send — and with it the request body
/// and the caller's stream — even if the transport is still waiting for
/// response headers. As a consequence, a request that was still being sent
/// when the call was abandoned may never reach the server; a caller that
/// needs the request delivered must drive the call to completion.
///
/// # Errors
///
/// Returns an error if a request message cannot be encoded, the transport
/// fails, the whole-call deadline expires, the server responds with an
/// error, the response declares an incompatible content type (classified
/// as for [`call_server_stream`]), the response cannot be decoded, or
/// (`Internal`, before anything is sent) `spec` is mismatched — see
/// [`call_unary`] for how `spec` identifies the method.
pub async fn call_client_stream<T, Req, RespView>(
    transport: &T,
    config: &ClientConfig,
    spec: Spec,
    requests: impl ClientRequestStream<Req>,
    options: CallOptions,
) -> Result<UnaryResponse<OwnedView<RespView>>, ConnectError>
where
    T: ClientTransport,
    <T::ResponseBody as Body>::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    Req: buffa::Message + crate::codec::JsonSerialize,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    check_client_spec(spec, StreamType::ClientStream, "call_client_stream")?;
    let options = effective_options(config, options);
    let uri = procedure_uri(config, spec.procedure, None)?;

    let compression_for_encoder = config.request_compression.as_ref().map(|enc| {
        (
            std::sync::Arc::new(config.compression.clone()),
            enc.as_str(),
        )
    });
    let encoder = crate::envelope::EnvelopeEncoder::new(
        compression_for_encoder,
        config.compression_policy.with_override(options.compress),
    );

    // The stream backs the request body directly: the transport polls it for
    // the next frame as it is able to send. An encode failure is reported
    // through the body (aborting the request) and stashed here so the call
    // can surface the precise error instead of a generic transport failure.
    let encode_error: std::sync::Arc<std::sync::Mutex<Option<ConnectError>>> =
        std::sync::Arc::default();
    let body: ClientBody = EncodingBody {
        stream: sync_wrapper::SyncWrapper::new(requests),
        encoder,
        codec_format: config.codec_format,
        error: encode_error.clone(),
        done: false,
    }
    .boxed();

    // Compute deadline BEFORE sending, matching Go's ctx.Deadline() semantics
    let deadline = client_deadline(options.timeout, config.protocol);

    // Build the HTTP request with protocol-aware streaming headers
    let mut builder = Request::builder().method(http::Method::POST).uri(uri);
    builder = add_streaming_request_headers(builder, config, options.timeout);

    // Merge user-provided headers
    let headers = builder.headers_mut().unwrap();
    for (name, value) in &options.headers {
        headers.append(name.clone(), value.clone());
    }

    let http_request = builder
        .body(body)
        .map_err(|e| ConnectError::internal(format!("failed to build request: {e}")))?;

    // Enforce the client-side deadline on send + parse. The transport polls
    // the request body (and therefore the caller's stream) while this send
    // future — or, for connection-driver transports, their background task —
    // makes progress; there is no library-side pump that could hang on an
    // idle stream or cut off an upload the server is still consuming.
    // Abandonment (dropping the call future, or the deadline firing) drops
    // the send future — and with it the request — directly: there is no
    // detached task to outlive the call (#224).
    let result = with_deadline(deadline, async {
        let response = transport
            .send(http_request)
            .await
            .map_err(|e| classify_send_error(e, "request failed", deadline))?;

        // For gRPC, the response is envelope-framed like a unary gRPC response
        // (single data envelope + trailers). Reuse parse_grpc_unary_response.
        match config.protocol {
            Protocol::Grpc | Protocol::GrpcWeb => {
                parse_grpc_unary_response(response, config, &options, deadline).await
            }
            Protocol::Connect => {
                parse_connect_client_stream_response(response, config, &options, deadline).await
            }
        }
    })
    .await;

    // An encode failure aborts the request at the transport level; surface
    // the precise encode error instead of the generic transport failure —
    // unconditionally, because a server's early response can race the abort
    // and produce an `Ok` result for a truncated, encode-aborted upload.
    //
    // The race runs the other way too, and that direction is left alone on
    // purpose: with the body driven in the background, an encode failure can
    // land after this check and is then never read, so the call reports the
    // server's `Ok`. That is the intended outcome — the server had already
    // produced a complete response, so the truncated tail did not affect it.
    if let Some(err) = encode_error
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
    {
        return Err(err);
    }
    result
}

/// Parse a Connect protocol client-streaming response.
async fn parse_connect_client_stream_response<B, RespView>(
    response: Response<B>,
    config: &ClientConfig,
    options: &CallOptions,
    deadline: Option<std::time::Instant>,
) -> Result<UnaryResponse<OwnedView<RespView>>, ConnectError>
where
    B: Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    RespView: MessageView<'static> + Send,
    RespView::Owned: buffa::Message + crate::codec::JsonDeserialize,
{
    let status = response.status();

    if !status.is_success() {
        let response_headers = response.headers().clone();

        let error_encoding = response_headers
            .get(http::header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_owned());

        let max_err_size = options
            .max_message_size
            .unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE);

        let body = collect_body_bounded(response.into_body(), max_err_size, deadline).await?;

        // Decompress if the server set Content-Encoding. On failure,
        // fall through to the generic HTTP-status error below.
        let body = match error_encoding {
            Some(encoding) => {
                match config
                    .compression
                    .decompress_with_limit(&encoding, body, max_err_size)
                {
                    Ok(decompressed) => Some(decompressed),
                    Err(e) => {
                        tracing::debug!(
                            "failed to decompress Connect error response ({encoding}): {e}"
                        );
                        None
                    }
                }
            }
            None => Some(body),
        };

        if let Some(body) = body
            && let Ok(error) = serde_json::from_slice::<ConnectErrorResponse>(&body)
        {
            let code = error
                .code
                .as_deref()
                .and_then(|s| s.parse::<ErrorCode>().ok())
                .unwrap_or_else(|| http_status_to_error_code(status));
            let mut err = ConnectError::new(code, error.message.unwrap_or_default());
            err.details = error.details;
            err.set_response_headers(response_headers);
            return Err(err);
        }

        let code = http_status_to_error_code(status);
        let mut err = ConnectError::new(code, format!("HTTP error {}", status.as_u16()));
        err.set_response_headers(response_headers);
        return Err(err);
    }

    let resp_headers = response.headers().clone();
    validate_connect_response_content_type(&resp_headers, config.codec_format, true)?;

    let encoding = resp_headers
        .get(config.protocol.content_encoding_header())
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    let max_msg_size = options
        .max_message_size
        .unwrap_or(crate::service::DEFAULT_MAX_MESSAGE_SIZE);

    // The Connect client-stream response body holds a data envelope (header +
    // payload up to max_msg_size) followed by an END_STREAM envelope (header +
    // JSON trailers/error). Add slack so a max-sized message is not falsely
    // rejected by the whole-body cap.
    let body_limit = max_msg_size
        .saturating_add(2 * crate::envelope::HEADER_SIZE)
        .saturating_add(RESPONSE_BUFFER_TRAILER_SLACK);
    let body = collect_body_bounded(response.into_body(), body_limit, deadline)
        .await
        .map_err(with_response_metadata(
            &resp_headers,
            &http::HeaderMap::new(),
        ))?;

    let (data, trailers) = parse_connect_client_stream_envelopes(
        body,
        &config.compression,
        encoding.as_deref(),
        max_msg_size,
        &resp_headers,
    )?;
    // The trailers are parsed by now, so a decode failure reports them too.
    let message =
        decode_response_view::<RespView>(data, config.codec_format, &options.decode_options())
            .map_err(with_response_metadata(&resp_headers, &trailers))?;

    Ok(UnaryResponse {
        headers: resp_headers,
        body: message,
        trailers,
    })
}

/// Scan a collected Connect client-streaming response body.
///
/// The body must contain exactly one data envelope followed by an END_STREAM
/// envelope, the protocol-level terminus: it supplies the trailers (or a
/// terminal Connect error) and marks the response complete. A body that
/// yields the data message and then ends before END_STREAM is truncated, not
/// successful, and is rejected with `internal` (matching the `ServerStream`
/// Connect EOF behavior and connect-go's classification of a missing
/// terminus as a wire-level error). Returns the (still encoded) message
/// payload and any
/// trailers carried in the END_STREAM metadata.
///
/// Scanning stops at END_STREAM, so anything after it is ignored rather than
/// decoded. A second data envelope is rejected before its payload is
/// decompressed, so the client never spends decompression work or memory on
/// more than the single message the RPC allows.
///
/// Every error out of here ends the RPC, so all of them carry the response
/// headers — attached here rather than inside the scan, so no failure mode
/// can omit them.
fn parse_connect_client_stream_envelopes(
    body: Bytes,
    compression: &crate::compression::CompressionRegistry,
    encoding: Option<&str>,
    max_msg_size: usize,
    resp_headers: &http::HeaderMap,
) -> Result<(Bytes, http::HeaderMap), ConnectError> {
    scan_connect_client_stream_envelopes(body, compression, encoding, max_msg_size).map_err(
        |mut err| {
            err.set_response_headers(resp_headers.clone());
            err
        },
    )
}

/// The envelope scan behind [`parse_connect_client_stream_envelopes`].
/// Errors leave here without response headers; the caller attaches them.
fn scan_connect_client_stream_envelopes(
    body: Bytes,
    compression: &crate::compression::CompressionRegistry,
    encoding: Option<&str>,
    max_msg_size: usize,
) -> Result<(Bytes, http::HeaderMap), ConnectError> {
    let mut buf = body;
    let mut message: Option<Bytes> = None;
    let mut trailers = http::HeaderMap::new();
    let mut saw_end_stream = false;

    while !buf.is_empty() {
        let envelope = match Envelope::decode_bytes_with_limit(&mut buf, max_msg_size)? {
            Some(env) => env,
            None => break,
        };

        if envelope.is_end_stream() {
            saw_end_stream = true;
            let end_stream_data = if envelope.is_compressed() {
                let enc = encoding.ok_or_else(|| {
                    ConnectError::internal("received compressed END_STREAM without encoding header")
                })?;
                compression
                    .decompress_with_limit(enc, envelope.data, max_msg_size)
                    .map_err(map_response_decompression_error)?
            } else {
                envelope.data
            };

            let end_stream = parse_connect_end_stream(&end_stream_data)?;

            if let Some(metadata) = end_stream.metadata {
                append_metadata_capped(&mut trailers, metadata);
            }

            if let Some(err) = end_stream.error {
                let mut connect_error = end_stream_error_to_connect_error(err);
                // Same filter as the server-streaming shape, so identical
                // wire bytes give identical `ConnectError::trailers()`
                // whichever kind of call carried them. A gateway that
                // translates gRPC to Connect can put a `grpc-status` into
                // END_STREAM metadata, and it means the same thing there.
                connect_error.set_trailers(error_metadata_from_trailers(&trailers));
                return Err(connect_error);
            }

            // END_STREAM is the end of the logical response stream; stop
            // scanning so trailing bytes after it are ignored.
            if !buf.is_empty() {
                tracing::debug!(
                    trailing_bytes = buf.len(),
                    "ignoring response data after the END_STREAM envelope"
                );
            }
            break;
        }

        // Reject a second data message before doing any further work on it —
        // in particular before decompressing its payload.
        if message.is_some() {
            return Err(ConnectError::unimplemented(
                "client streaming response contains multiple data messages",
            ));
        }

        let data = if envelope.is_compressed() {
            let enc = encoding.ok_or_else(|| {
                ConnectError::internal("received compressed message without encoding header")
            })?;
            compression
                .decompress_with_limit(enc, envelope.data, max_msg_size)
                .map_err(map_response_decompression_error)?
        } else {
            envelope.data
        };

        if data.len() > max_msg_size {
            return Err(ConnectError::new(
                ErrorCode::ResourceExhausted,
                format!("message size {} exceeds limit {}", data.len(), max_msg_size),
            ));
        }

        message = Some(data);
    }

    let message = message.ok_or_else(|| {
        ConnectError::unimplemented("client streaming response contains no data messages")
    })?;

    // The data message is present, but the body ended before END_STREAM. That
    // is a truncated response, not a completed one — match ServerStream's
    // Connect EOF handling rather than reporting success with no trailers.
    if !saw_end_stream {
        return Err(ConnectError::internal(
            "Connect streaming response ended without END_STREAM envelope",
        ));
    }

    Ok((message, trailers))
}

/// EndStreamResponse as received by the client.
#[derive(serde::Deserialize)]
struct ClientEndStreamResponse {
    error: Option<ClientEndStreamError>,
    metadata: Option<HashMap<String, Vec<String>>>,
}

/// Error in the EndStreamResponse.
#[derive(serde::Deserialize)]
struct ClientEndStreamError {
    code: Option<String>,
    message: Option<String>,
    #[serde(default)]
    details: Vec<ErrorDetail>,
}

/// Parse the body of a Connect END_STREAM envelope. A malformed body is a
/// wire-protocol violation, so it surfaces as `Internal` (matching connect-go)
/// rather than being silently treated as a clean close.
fn parse_connect_end_stream(data: &[u8]) -> Result<ClientEndStreamResponse, ConnectError> {
    serde_json::from_slice(data).map_err(|e| {
        ConnectError::internal(format!(
            "protocol error: malformed Connect END_STREAM JSON: {e}"
        ))
    })
}

/// Convert the `error` member of a Connect END_STREAM body into the
/// caller-facing [`ConnectError`], with `Unknown` as the fallback code.
fn end_stream_error_to_connect_error(err: ClientEndStreamError) -> ConnectError {
    let mut connect_error = ConnectError::new(
        err.code
            .as_deref()
            .and_then(|c| c.parse().ok())
            .unwrap_or(ErrorCode::Unknown),
        err.message.unwrap_or_default(),
    );
    connect_error.details = err.details;
    connect_error
}

/// Error response structure from ConnectRPC.
#[derive(serde::Deserialize)]
struct ConnectErrorResponse {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    details: Vec<ErrorDetail>,
}

/// Maps an HTTP status code to a Connect error code per the Connect protocol spec.
///
/// Only specific HTTP status codes have defined mappings. All other codes map to
/// `Unknown` per the specification.
/// Build the error for a gRPC response body that could not be parsed.
///
/// On a non-2xx the HTTP status is the more useful report — it is the code that
/// says whether the request may be retried — so the parse failure is appended
/// to it as detail rather than replacing it, matching how a content-type
/// rejection is reported. A proxy serves its error page under whatever
/// content-type suits the request, so an HTML 502 can arrive under
/// `application/grpc` and fail framing rather than the content-type check;
/// reporting that as `internal` would make two spellings of one 502 give
/// opposite retry answers.
fn body_parse_error(
    status: http::StatusCode,
    resp_headers: http::HeaderMap,
    detail: String,
) -> ConnectError {
    let mut err = if status.is_success() {
        ConnectError::internal(detail)
    } else {
        ConnectError::new(
            http_status_to_error_code(status),
            format!("HTTP error {}: {detail}", status.as_u16()),
        )
    };
    err.set_response_headers(resp_headers);
    err
}

fn http_status_to_error_code(status: http::StatusCode) -> ErrorCode {
    match status.as_u16() {
        400 => ErrorCode::Internal,
        401 => ErrorCode::Unauthenticated,
        403 => ErrorCode::PermissionDenied,
        404 => ErrorCode::Unimplemented,
        408 => ErrorCode::DeadlineExceeded,
        429 => ErrorCode::Unavailable,
        502 => ErrorCode::Unavailable,
        503 => ErrorCode::Unavailable,
        504 => ErrorCode::Unavailable,
        _ => ErrorCode::Unknown,
    }
}

// ============================================================================
// Protocol-aware client helpers
// ============================================================================

/// Get the content type for a unary request.
fn unary_request_content_type(config: &ClientConfig) -> &'static str {
    match config.protocol {
        Protocol::Connect => config.codec_format.content_type(),
        Protocol::Grpc | Protocol::GrpcWeb => config
            .protocol
            .response_content_type(config.codec_format, false),
    }
}

/// Get the content type for a streaming request.
fn streaming_request_content_type(config: &ClientConfig) -> &'static str {
    config
        .protocol
        .response_content_type(config.codec_format, true)
}

/// Format a timeout value for the protocol's timeout header.
fn format_timeout(timeout: Duration, protocol: Protocol) -> String {
    encoded_timeout(timeout, protocol).header_value()
}

/// Add protocol-specific headers to a request builder for unary RPCs.
///
/// `applied_content_encoding` is the encoding that was ACTUALLY applied to
/// the Connect unary body (or `None` if the body was sent uncompressed,
/// e.g. because the compression policy's size threshold was not met). For
/// gRPC/gRPC-Web this is ignored — `grpc-encoding` is a capability
/// declaration and the per-message envelope flag signals actual compression.
fn add_unary_request_headers(
    mut builder: http::request::Builder,
    config: &ClientConfig,
    timeout: Option<Duration>,
    applied_content_encoding: Option<&str>,
) -> http::request::Builder {
    builder = builder.header(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static(unary_request_content_type(config)),
    );

    match config.protocol {
        Protocol::Connect => {
            builder = builder.header(
                connect_header::PROTOCOL_VERSION,
                http::HeaderValue::from_static("1"),
            );
            // Connect unary uses standard content-encoding / accept-encoding.
            // Only set Content-Encoding if compression was actually applied.
            if let Some(encoding) = applied_content_encoding {
                builder = builder.header(http::header::CONTENT_ENCODING, encoding);
            }
            if let Some(accept) = config.compression.accept_encoding_value() {
                builder = builder.header(http::header::ACCEPT_ENCODING, accept.clone());
            }
        }
        Protocol::Grpc => {
            builder = builder.header("te", http::HeaderValue::from_static("trailers"));
            if let Some(ref encoding) = config.request_compression {
                builder = builder.header("grpc-encoding", encoding.as_str());
            }
            if let Some(accept) = config.compression.accept_encoding_value() {
                builder = builder.header("grpc-accept-encoding", accept.clone());
            }
        }
        Protocol::GrpcWeb => {
            if let Some(ref encoding) = config.request_compression {
                builder = builder.header("grpc-encoding", encoding.as_str());
            }
            if let Some(accept) = config.compression.accept_encoding_value() {
                builder = builder.header("grpc-accept-encoding", accept.clone());
            }
        }
    }

    if let Some(timeout) = timeout {
        builder = builder.header(
            config.protocol.timeout_header(),
            format_timeout(timeout, config.protocol),
        );
    }

    builder
}

/// Add protocol-specific headers to a request builder for streaming RPCs.
fn add_streaming_request_headers(
    mut builder: http::request::Builder,
    config: &ClientConfig,
    timeout: Option<Duration>,
) -> http::request::Builder {
    builder = builder.header(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static(streaming_request_content_type(config)),
    );

    match config.protocol {
        Protocol::Connect => {
            builder = builder.header(
                connect_header::PROTOCOL_VERSION,
                http::HeaderValue::from_static("1"),
            );
        }
        Protocol::Grpc => {
            builder = builder.header("te", http::HeaderValue::from_static("trailers"));
        }
        Protocol::GrpcWeb => {}
    }

    let encoding_header = config.protocol.content_encoding_header();
    let accept_header = config.protocol.accept_encoding_header();

    if let Some(ref encoding) = config.request_compression {
        builder = builder.header(encoding_header, encoding.as_str());
    }
    if let Some(accept) = config.compression.accept_encoding_value() {
        builder = builder.header(accept_header, accept.clone());
    }

    if let Some(timeout) = timeout {
        builder = builder.header(
            config.protocol.timeout_header(),
            format_timeout(timeout, config.protocol),
        );
    }

    builder
}

/// The trailers that carry the status itself rather than user metadata.
/// Their content reaches the caller as the error's `code`, `message` and
/// `details`, so repeating them as metadata would duplicate the status and
/// re-expose the raw `grpc-status-details-bin` bytes. The server side
/// writes these same three names via `hdr`.
fn is_status_trailer(name: &http::HeaderName) -> bool {
    *name == hdr::GRPC_STATUS || *name == hdr::GRPC_MESSAGE || *name == hdr::GRPC_STATUS_DETAILS_BIN
}

/// The trailing metadata a terminal error should expose: the trailers that
/// arrived, minus the status-bearing ones. `ServerStream::trailers()` still
/// reports the wire trailers verbatim — the error's view and the stream's
/// differ deliberately, and every write of an error's trailers on the
/// response path goes through here so the two protocols agree.
fn error_metadata_from_trailers(trailers: &http::HeaderMap) -> http::HeaderMap {
    let mut out = http::HeaderMap::new();
    for (key, value) in trailers {
        if !is_status_trailer(key) {
            out.append(key, value.clone());
        }
    }
    out
}

/// Parse a gRPC error from HTTP/2 trailers or gRPC-Web trailer frame headers.
fn parse_grpc_error_from_trailers(trailers: &http::HeaderMap) -> Option<ConnectError> {
    let raw = trailers.get("grpc-status")?;
    // A present-but-unparseable status is a protocol error, not an absent
    // status — it must not read as success. grpc-go maps malformed
    // grpc-status to Unknown.
    let Some(status) = raw.to_str().ok().and_then(|s| s.parse::<u32>().ok()) else {
        return Some(ConnectError::new(
            ErrorCode::Unknown,
            format!("protocol error: malformed grpc-status: {raw:?}"),
        ));
    };

    if status == 0 {
        return None; // OK
    }

    let code = ErrorCode::from_grpc_code(status).unwrap_or(ErrorCode::Unknown);
    let message = trailers
        .get("grpc-message")
        .and_then(|v| v.to_str().ok())
        .map(grpc_percent_decode);

    let mut err = ConnectError::new(code, message.unwrap_or_default());

    // Parse error details from grpc-status-details-bin
    if let Some(details_b64) = trailers
        .get("grpc-status-details-bin")
        .and_then(|v| v.to_str().ok())
    {
        use base64::Engine;
        if let Ok(details_bytes) = base64::engine::general_purpose::STANDARD
            .decode(details_b64)
            .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(details_b64))
        {
            err.details = crate::grpc_status::decode_details(&details_bytes);
        }
    }

    err.set_trailers(error_metadata_from_trailers(trailers));

    Some(err)
}

/// Collect an HTTP response body into `Bytes`, enforcing a size limit.
///
/// `deadline` is the call's absolute deadline, used only to classify a
/// transport failure — see [`classify_body_read_error`]. Pass `None` for a
/// call without one; this function does not enforce the deadline, which
/// [`with_deadline`] does around the whole read.
///
/// Returns `ResourceExhausted` if the accumulated data exceeds `max_size`,
/// `DeadlineExceeded` if the body fails after the deadline has passed, and
/// `Internal` if it fails before.
///
/// A body with one non-empty data frame is returned as that frame, without
/// a copy, so the result may be a slice of the transport's read buffer and
/// keeps that whole buffer alive while it is held. A body with several
/// non-empty frames is concatenated into a new buffer that does not alias
/// the transport.
async fn collect_body_bounded<B>(
    body: B,
    max_size: usize,
    deadline: Option<std::time::Instant>,
) -> Result<Bytes, ConnectError>
where
    B: Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut stream = std::pin::pin!(body);
    // Hold the first frame by refcount so a one-frame body is never copied.
    let mut head: Option<Bytes> = None;
    let mut joined: Option<BytesMut> = None;
    let mut len: usize = 0;

    loop {
        match std::future::poll_fn(|cx| stream.as_mut().poll_frame(cx)).await {
            Some(Ok(frame)) => {
                // Trailer frames are skipped: Connect unary/error bodies don't
                // use HTTP trailers (those come via `trailer-` prefixed headers
                // or the JSON body).
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                len = len.saturating_add(data.len());
                if len > max_size {
                    return Err(ConnectError::new(
                        ErrorCode::ResourceExhausted,
                        format!("response body size exceeds limit {max_size}"),
                    ));
                }
                if data.is_empty() {
                    continue;
                }
                match &mut joined {
                    Some(buf) => buf.extend_from_slice(&data),
                    None => match head.take() {
                        None => head = Some(data),
                        Some(first) => {
                            let mut buf = BytesMut::with_capacity(len);
                            buf.extend_from_slice(&first);
                            buf.extend_from_slice(&data);
                            joined = Some(buf);
                        }
                    },
                }
            }
            Some(Err(e)) => {
                return Err(classify_body_read_error(
                    "failed to read response body",
                    e,
                    deadline,
                ));
            }
            None => break,
        }
    }

    debug_assert!(
        head.is_none() || joined.is_none(),
        "head and joined are never both set"
    );
    Ok(match (head, joined) {
        (_, Some(buf)) => buf.freeze(),
        (Some(first), None) => first,
        (None, None) => Bytes::new(),
    })
}

/// Percent-decode a gRPC message string.
///
/// Decode a gRPC percent-encoded message string back to UTF-8.
fn grpc_percent_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

/// Parse a gRPC-Web trailer frame from response body data.
///
/// Parse a gRPC-Web trailer frame, optionally decompressing with the given registry.
fn parse_grpc_web_trailer_frame_with_compression(
    data: &[u8],
    decompression: Option<(&CompressionRegistry, &str)>,
) -> Option<http::HeaderMap> {
    if data.len() < 5 || data[0] & crate::envelope::flags::GRPC_WEB_TRAILER == 0 {
        return None;
    }
    let is_compressed = data[0] & crate::envelope::flags::COMPRESSED != 0;
    let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
    if len > MAX_GRPC_WEB_TRAILER_SIZE || data.len() < len.saturating_add(5) {
        return None;
    }
    parse_grpc_web_trailer_payload(is_compressed, &data[5..5 + len], decompression)
}

/// Parse the payload of a gRPC-Web trailer frame (the bytes after its 5-byte
/// header) into a header map.
fn parse_grpc_web_trailer_payload(
    is_compressed: bool,
    raw_payload: &[u8],
    decompression: Option<(&CompressionRegistry, &str)>,
) -> Option<http::HeaderMap> {
    // Decompress if the compressed flag is set
    let payload_bytes;
    let payload = if is_compressed {
        if let Some((registry, encoding)) = decompression {
            payload_bytes = registry
                .decompress_with_limit(
                    encoding,
                    Bytes::copy_from_slice(raw_payload),
                    MAX_GRPC_WEB_TRAILER_SIZE,
                )
                .ok()?;
            std::str::from_utf8(&payload_bytes).ok()?
        } else {
            return None;
        }
    } else {
        std::str::from_utf8(raw_payload).ok()?
    };

    let mut headers = http::HeaderMap::new();
    // Split on \r\n or \n to handle both formats
    for line in payload.split('\n') {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        // Support both "key: value" and "key:value" formats
        if let Some((key, value)) = line.split_once(':')
            && let (Ok(name), Ok(val)) = (
                http::header::HeaderName::from_bytes(key.trim().as_bytes()),
                http::HeaderValue::from_str(value.trim()),
            )
        {
            // Use the fallible `try_append`: `HeaderMap` panics in
            // `append` once the number of stored entries would exceed its
            // hard ceiling (`MAX_SIZE = 1 << 15`). A hostile server can pack
            // tens of thousands of short trailer lines into a payload that
            // stays under `MAX_GRPC_WEB_TRAILER_SIZE` (bytes, not entries), so the
            // byte cap alone does not prevent the panic. Stop accumulating at
            // the ceiling rather than crashing the RPC task.
            if headers.try_append(name, val).is_err() {
                break;
            }
        }
    }
    Some(headers)
}

/// Append Connect end-stream `metadata` into `trailers`, capping at the
/// `HeaderMap` entry ceiling.
///
/// `metadata` is deserialized from a server-supplied JSON end-stream frame, so
/// its size is attacker-controlled. `HeaderMap::append` panics once the number
/// of stored entries would exceed its hard ceiling (`MAX_SIZE = 1 << 15`); a
/// hostile server could send tens of thousands of distinct keys in a few
/// hundred KB of JSON and crash the RPC task. Use the fallible `try_append`
/// and stop at the ceiling instead.
fn append_metadata_capped(trailers: &mut http::HeaderMap, metadata: HashMap<String, Vec<String>>) {
    'outer: for (name, values) in metadata {
        for value in values {
            if let (Ok(name), Ok(value)) = (
                http::header::HeaderName::from_bytes(name.as_bytes()),
                http::header::HeaderValue::from_str(&value),
            ) && trailers.try_append(name, value).is_err()
            {
                break 'outer;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct StaticResponseTransport {
        headers: http::HeaderMap,
    }

    impl ClientTransport for StaticResponseTransport {
        type ResponseBody = Full<Bytes>;
        type Error = std::io::Error;

        fn send(
            &self,
            _request: Request<ClientBody>,
        ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
            let headers = self.headers.clone();
            Box::pin(async move {
                let mut response = Response::builder()
                    .status(http::StatusCode::OK)
                    .body(Full::new(Bytes::new()))
                    .unwrap();
                *response.headers_mut() = headers;
                Ok(response)
            })
        }
    }

    fn streaming_response(content_type: Option<&'static str>) -> Response<Full<Bytes>> {
        let mut builder = Response::builder()
            .status(http::StatusCode::OK)
            .header("x-request-id", "abc123");
        if let Some(content_type) = content_type {
            builder = builder.header(http::header::CONTENT_TYPE, content_type);
        }
        builder.body(Full::new(Bytes::new())).unwrap()
    }

    /// Every streaming protocol gates the 200 path on its content-type, and
    /// all of them classify a mismatch the same way: a recognised family with
    /// the wrong codec is `internal`, anything else is `unknown`. The Connect
    /// rows are the pin for #275 — Connect and gRPC share envelope framing,
    /// so without the gate a gRPC reply decodes as Connect messages and a
    /// proxy's HTML error page decodes as an oversized envelope.
    #[tokio::test]
    async fn streaming_response_content_type_rejects_mismatches() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let compression = CompressionRegistry::new();
        let rejected = [
            (
                Protocol::Grpc,
                CodecFormat::Proto,
                "application/grpc-web+proto",
                ErrorCode::Unknown,
            ),
            (
                Protocol::GrpcWeb,
                CodecFormat::Proto,
                "application/grpc+proto",
                ErrorCode::Unknown,
            ),
            (
                Protocol::Grpc,
                CodecFormat::Json,
                "application/grpc+proto",
                ErrorCode::Internal,
            ),
            (
                Protocol::GrpcWeb,
                CodecFormat::Json,
                "application/grpc-web+proto",
                ErrorCode::Internal,
            ),
            (
                Protocol::Connect,
                CodecFormat::Proto,
                "application/grpc+proto",
                ErrorCode::Unknown,
            ),
            (
                Protocol::Connect,
                CodecFormat::Proto,
                "text/html",
                ErrorCode::Unknown,
            ),
            // The unary Connect type is the wrong shape, not the wrong codec,
            // and the bare family type has no codec at all.
            (
                Protocol::Connect,
                CodecFormat::Proto,
                "application/proto",
                ErrorCode::Unknown,
            ),
            (
                Protocol::Connect,
                CodecFormat::Proto,
                "application/connect",
                ErrorCode::Unknown,
            ),
            (
                Protocol::Connect,
                CodecFormat::Proto,
                "application/connect+json",
                ErrorCode::Internal,
            ),
            (
                Protocol::Connect,
                CodecFormat::Json,
                "application/connect+proto",
                ErrorCode::Internal,
            ),
        ];

        for (protocol, codec_format, actual, expected_code) in rejected {
            let expected = protocol.response_content_type(codec_format, true);
            let err = make_server_stream::<_, StringValueView<'static>>(
                streaming_response(Some(actual)),
                protocol,
                &compression,
                codec_format,
                None,
                None,
                None,
            )
            .await
            .expect_err("incompatible content type must reject stream construction");

            assert_eq!(err.code, expected_code, "{protocol} content-type {actual}");
            assert!(
                err.message.as_deref().is_some_and(|message| {
                    message.contains(actual) && message.contains(expected)
                }),
                "{protocol} content-type {actual}: {:?}",
                err.message
            );
            assert_eq!(err.response_headers()["x-request-id"], "abc123");
            assert_eq!(err.response_headers()[http::header::CONTENT_TYPE], actual);
        }
    }

    /// The lenient cases the gate must keep accepting: media-type parameters
    /// are ignored, a missing header is tolerated for proxies that strip it,
    /// and the bare gRPC family type stands in for any codec.
    #[tokio::test]
    async fn streaming_response_content_type_preserves_compatibility() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let compression = CompressionRegistry::new();
        let accepted = [
            (
                Protocol::Grpc,
                CodecFormat::Proto,
                Some("application/grpc+proto"),
            ),
            (
                Protocol::GrpcWeb,
                CodecFormat::Json,
                Some("application/grpc-web"),
            ),
            (
                Protocol::Grpc,
                CodecFormat::Json,
                Some("application/grpc; charset=utf-8"),
            ),
            (
                Protocol::Grpc,
                CodecFormat::Json,
                Some("application/grpc+json"),
            ),
            (Protocol::GrpcWeb, CodecFormat::Proto, None),
            (
                Protocol::Connect,
                CodecFormat::Proto,
                Some("application/connect+proto"),
            ),
            (
                Protocol::Connect,
                CodecFormat::Json,
                Some("application/connect+json; charset=utf-8"),
            ),
            (Protocol::Connect, CodecFormat::Proto, None),
        ];

        for (protocol, codec_format, content_type) in accepted {
            make_server_stream::<_, StringValueView<'static>>(
                streaming_response(content_type),
                protocol,
                &compression,
                codec_format,
                None,
                None,
                None,
            )
            .await
            .unwrap_or_else(|err| {
                panic!("{protocol} content-type {content_type:?} must stay accepted: {err}")
            });
        }
    }

    /// A JSON reply must be UTF-8; a proto reply ignores the charset.
    #[test]
    fn connect_json_response_charset_must_be_utf8() {
        let classify = |content_type: &str, codec_format, is_streaming| {
            let mut headers = http::HeaderMap::new();
            headers.insert(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_str(content_type).unwrap(),
            );
            validate_connect_response_content_type(&headers, codec_format, is_streaming)
                .map_err(|err| err.code)
        };

        for (content_type, is_streaming) in [
            ("application/json; charset=UTF-8", false),
            ("application/json; charset=\"utf-8\"", false),
            ("application/json; foo=bar; charset=utf-8", false),
            ("application/connect+json; charset=utf-8; foo=bar", true),
        ] {
            assert_eq!(
                classify(content_type, CodecFormat::Json, is_streaming),
                Ok(()),
                "{content_type}"
            );
        }
        for (content_type, is_streaming) in [
            ("application/json; charset=iso-8859-1", false),
            ("application/json; foo=bar; charset=iso-8859-1", false),
            ("application/connect+json; charset=iso-8859-1", true),
            (
                "application/connect+json; foo=bar; charset=iso-8859-1",
                true,
            ),
        ] {
            assert_eq!(
                classify(content_type, CodecFormat::Json, is_streaming),
                Err(ErrorCode::Internal),
                "{content_type}"
            );
        }
        assert_eq!(
            classify(
                "application/proto; charset=iso-8859-1",
                CodecFormat::Proto,
                false
            ),
            Ok(())
        );
    }

    /// The unary Connect path shares the streaming classifier, so its rules
    /// are pinned here in one place: the other codec's unary type is
    /// `internal`, a streaming type or a prefix superstring of the expected
    /// type is `unknown`, parameters are ignored, and a missing header is
    /// accepted.
    #[test]
    fn unary_connect_response_content_type_classification() {
        let classify = |content_type: Option<&str>| {
            let mut headers = http::HeaderMap::new();
            if let Some(content_type) = content_type {
                headers.insert(
                    http::header::CONTENT_TYPE,
                    http::HeaderValue::from_str(content_type).unwrap(),
                );
            }
            validate_connect_response_content_type(&headers, CodecFormat::Proto, false)
                .map_err(|err| (err.code, err.message))
        };

        assert_eq!(classify(Some("application/proto")), Ok(()));
        assert_eq!(classify(Some("application/proto; charset=utf-8")), Ok(()));
        assert_eq!(classify(None), Ok(()));
        assert_eq!(
            classify(Some("application/json")),
            Err((
                ErrorCode::Internal,
                Some(
                    "unexpected content-type: application/json (expected application/proto)".into()
                )
            ))
        );
        for not_connect_unary in [
            "application/protobuf",
            "application/connect+proto",
            "text/html",
        ] {
            assert_eq!(
                classify(Some(not_connect_unary)).unwrap_err().0,
                ErrorCode::Unknown,
                "{not_connect_unary}"
            );
        }
    }

    #[tokio::test]
    async fn streaming_content_type_validation_preserves_http_status_precedence() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let response = Response::builder()
            .status(http::StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "text/html")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let err = make_server_stream::<_, StringValueView<'static>>(
            response,
            Protocol::Grpc,
            &CompressionRegistry::new(),
            CodecFormat::Proto,
            None,
            None,
            None,
        )
        .await
        .expect_err("HTTP status must be classified before content type");

        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "HTTP error 502: unexpected content-type: text/html (expected application/grpc+proto)"
            )
        );

        // Connect keeps the same precedence: a non-200 reply is an error body
        // to parse, whatever content-type it arrived under, so the gate only
        // sees 200s.
        let response = Response::builder()
            .status(http::StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "text/html")
            .body(Full::new(Bytes::from_static(
                br#"{"code":"unavailable","message":"upstream down"}"#,
            )))
            .unwrap();
        let err = make_server_stream::<_, StringValueView<'static>>(
            response,
            Protocol::Connect,
            &CompressionRegistry::new(),
            CodecFormat::Proto,
            None,
            None,
            None,
        )
        .await
        .expect_err("a non-200 Connect reply is an error whatever its content-type");

        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(err.message.as_deref(), Some("upstream down"));
    }

    /// The unary and streaming parsers see the same response head and must
    /// classify it the same way: HTTP status and content-type are settled
    /// before `grpc-status` is read, so a trailers-only reply in the wrong
    /// family is rejected on its content-type rather than believed for its
    /// status, while a proxy reply that plausibly speaks gRPC keeps its status.
    #[tokio::test]
    async fn unary_and_streaming_classify_a_grpc_response_head_identically() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // (HTTP status, content-type, grpc-status) -> expected code
        let cases: [(u16, Option<&str>, Option<&str>, ErrorCode); 5] = [
            // Wrong family outranks the status it carries.
            (
                200,
                Some("application/grpc-web+proto"),
                Some("3"),
                ErrorCode::Unknown,
            ),
            // Non-2xx that is not speaking gRPC reports the HTTP status.
            (503, Some("text/html"), None, ErrorCode::Unavailable),
            (503, None, None, ErrorCode::Unavailable),
            // Non-2xx that plausibly speaks gRPC keeps its trailers-only status,
            // with or without a content-type (a proxy may drop it).
            (
                503,
                Some("application/grpc"),
                Some("3"),
                ErrorCode::InvalidArgument,
            ),
            (503, None, Some("3"), ErrorCode::InvalidArgument),
        ];
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        for (status, content_type, grpc_status, expected) in cases {
            let head = || {
                let mut b = Response::builder().status(status);
                if let Some(ct) = content_type {
                    b = b.header(http::header::CONTENT_TYPE, ct);
                }
                if let Some(gs) = grpc_status {
                    b = b
                        .header("grpc-status", gs)
                        .header("grpc-message", "from the peer");
                }
                b.body(Full::new(Bytes::new())).unwrap()
            };
            let case = format!("{status} {content_type:?} {grpc_status:?}");

            let streaming = make_server_stream::<_, StringValueView<'static>>(
                head(),
                config.protocol,
                &config.compression,
                config.codec_format,
                None,
                None,
                None,
            )
            .await
            .expect_err(&case);
            let unary = parse_grpc_unary_response::<_, StringValueView<'static>>(
                head(),
                &config,
                &CallOptions::default(),
                None,
            )
            .await
            .expect_err(&case);

            assert_eq!(streaming.code, expected, "streaming {case}");
            assert_eq!(unary.code, expected, "unary {case}");
            assert_eq!(streaming.message, unary.message, "{case}");
        }
    }

    #[tokio::test]
    async fn call_server_stream_rejects_cross_protocol_trailers_only_response() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/grpc-web+proto"),
        );
        headers.insert("grpc-status", http::HeaderValue::from_static("0"));
        let transport = StaticResponseTransport { headers };
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = call_server_stream::<_, StringValue, StringValueView<'static>>(
            &transport,
            &config,
            Spec::client("/test.Service/ServerStream", StreamType::ServerStream),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("wrong-family response must fail before a ServerStream is returned");

        assert_eq!(err.code, ErrorCode::Unknown);
    }

    #[test]
    fn overflow_payload_is_internal_at_response_decode() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // The pathological payload never reaches `into_owned` — the client's
        // response decode boundary rejects it with the same classification
        // the deleted fallible `into_owned` used, so the wire-visible
        // behavior for an over-limit response is pinned here.
        let body = crate::request::tests::unknown_field_overflow_body();
        let err = decode_response_view::<StringValueView<'static>>(
            body,
            CodecFormat::Proto,
            &buffa::DecodeOptions::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
    }

    #[test]
    fn into_owned_parts_preserves_metadata() {
        use buffa::Message;
        use buffa::view::OwnedView;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let bytes = Bytes::from(StringValue::from("with-metadata").encode_to_vec());
        let view: OwnedView<StringValueView<'static>> = OwnedView::decode(bytes).unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("x-probe", http::HeaderValue::from_static("h"));
        let mut trailers = http::HeaderMap::new();
        trailers.insert("x-trailer", http::HeaderValue::from_static("t"));
        let resp = UnaryResponse {
            headers,
            body: view,
            trailers,
        };

        let (headers, owned, trailers) = resp.into_owned_parts();
        assert_eq!(owned.value, "with-metadata");
        assert_eq!(headers.get("x-probe").unwrap(), "h");
        assert_eq!(trailers.get("x-trailer").unwrap(), "t");
    }

    #[cfg(feature = "json")]
    #[test]
    fn test_client_config() {
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap())
            .json()
            .compress_requests("gzip");

        assert_eq!(config.codec_format, CodecFormat::Json);
        assert_eq!(config.request_compression, Some("gzip".to_string()));
    }

    #[cfg(not(feature = "json"))]
    #[test]
    fn test_client_config_proto_only() {
        // The `.json()` shorthand is removed in a proto-only build; the default
        // codec is proto and the rest of the builder is unaffected.
        let config =
            ClientConfig::new("http://localhost:8080".parse().unwrap()).compress_requests("gzip");

        assert_eq!(config.codec_format, CodecFormat::Proto);
        assert_eq!(config.request_compression, Some("gzip".to_string()));
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_connect_timeout_bounds_tcp_connect() {
        use std::time::Instant;

        // RFC 5737 TEST-NET-1: reserved for documentation. Most hosts drop
        // SYNs to it (so an unbounded connect stalls on kernel retransmits,
        // ~130s on Linux defaults), but RFC 5737 doesn't mandate that — some
        // CI hosts actively reject. The assertion that matters is the upper
        // bound: a 100ms timeout must abort well before the kernel retry floor.
        let target = "http://192.0.2.1:9/";
        let timeout = Duration::from_millis(100);

        let http = HttpClient::builder().connect_timeout(timeout).plaintext();
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri(target)
            .body(full_body(Bytes::new()))
            .unwrap();

        let start = Instant::now();
        // Outer timeout guards a transparent-proxy host that accepts the
        // connect (so the bound under test never fires) and then never answers
        // the HTTP/1.1 request — without this the test would hang.
        let result = tokio::time::timeout(Duration::from_secs(3), http.send(req)).await;
        let elapsed = start.elapsed();
        let Ok(Err(err)) = result else {
            eprintln!("skipping: TEST-NET-1 reachable on this host (proxy?) in {elapsed:?}");
            return;
        };

        // Generous slack for CI scheduling jitter — but well under the
        // multi-second kernel SYN-retry floor we'd hit without the bound.
        assert!(
            elapsed < Duration::from_secs(2),
            "connect_timeout(100ms) should abort within ~2s, took {elapsed:?}: {err}"
        );
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_establishment_timeout_bounds_plaintext_connector() {
        use std::time::Instant;

        // The establishment_timeout wrapper bounds the whole connector. For
        // plaintext that's just the TCP connect, so an unroutable TEST-NET-1
        // address must fail fast rather than stall on kernel SYN retransmits.
        let target = "http://192.0.2.1:9/";
        let http = HttpClient::builder()
            .establishment_timeout(Duration::from_millis(100))
            .plaintext();
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri(target)
            .body(full_body(Bytes::new()))
            .unwrap();

        let start = Instant::now();
        // Outer timeout guards a transparent-proxy host that accepts the
        // connect (so the bound under test never fires) and then never answers
        // the HTTP/1.1 request — without this the test would hang.
        let result = tokio::time::timeout(Duration::from_secs(3), http.send(req)).await;
        let elapsed = start.elapsed();
        let Ok(Err(err)) = result else {
            eprintln!("skipping: TEST-NET-1 reachable on this host (proxy?) in {elapsed:?}");
            return;
        };

        assert!(
            elapsed < Duration::from_secs(2),
            "establishment_timeout(100ms) should abort within ~2s, took {elapsed:?}: {err}"
        );
    }

    #[cfg(feature = "client-tls")]
    #[tokio::test]
    async fn http_client_establishment_timeout_bounds_stalled_tls() {
        use std::time::Instant;

        // A listener that accepts the TCP connection but never performs the TLS
        // handshake. The TCP connect succeeds, so only establishment_timeout (which
        // covers TCP + TLS for the connector) can release the stalled connect.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });

        let tls_config = std::sync::Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
        );
        let http = HttpClient::builder()
            .establishment_timeout(Duration::from_millis(150))
            .with_tls(tls_config);
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri(format!("https://{addr}/"))
            .body(full_body(Bytes::new()))
            .unwrap();

        let start = Instant::now();
        let err = http.send(req).await.expect_err("stalled TLS must fail");
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_secs(2),
            "establishment_timeout(150ms) should fire within ~2s, took {elapsed:?}: {err}"
        );

        server.abort();
    }

    /// Test resolver: counts calls and answers with a fixed result.
    #[cfg(feature = "client")]
    pub(super) struct TestResolver {
        calls: std::sync::atomic::AtomicUsize,
        answer: Box<dyn Fn() -> Resolving + Send + Sync>,
    }

    #[cfg(feature = "client")]
    impl TestResolver {
        pub(super) fn new(
            answer: impl Fn() -> Resolving + Send + Sync + 'static,
        ) -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
                answer: Box::new(answer),
            })
        }

        pub(super) fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// The `Display` text of `err` and of each error in its `source()` chain.
    #[cfg(feature = "client")]
    pub(super) fn error_chain(err: &(dyn std::error::Error + 'static)) -> Vec<String> {
        std::iter::successors(Some(err), |e| e.source())
            .map(ToString::to_string)
            .collect()
    }

    #[cfg(feature = "client")]
    impl Resolve for TestResolver {
        fn resolve(&self, host: &str) -> Resolving {
            assert_eq!(host, "resolver-test.invalid");
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (self.answer)()
        }
    }

    /// Accept one connection and answer any request with an empty 200.
    #[cfg(feature = "client")]
    async fn serve_one_http1_ok(listener: tokio::net::TcpListener) {
        let (stream, _) = listener.accept().await.unwrap();
        answer_http1_ok(stream).await;
    }

    #[cfg(feature = "client")]
    async fn answer_http1_ok(
        mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
            .await
            .unwrap();
        // Flushes a TLS stream's buffered records before the drop.
        stream.shutdown().await.unwrap();
    }

    #[cfg(feature = "client")]
    fn post(uri: String) -> http::Request<ClientBody> {
        http::Request::builder()
            .method(http::Method::POST)
            .uri(uri)
            .body(full_body(Bytes::new()))
            .unwrap()
    }

    /// `.invalid` (RFC 2606) never resolves through the system resolver, so a
    /// 200 proves the custom resolver supplied the address. Port 0 in the
    /// answer is replaced by the URI's port.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_replaces_system_lookup() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(serve_one_http1_ok(listener));

        let resolver =
            TestResolver::new(|| Box::pin(async { Ok(vec![([127, 0, 0, 1], 0).into()]) }));
        // The annotation is the point: the type does not depend on the resolver.
        let http: HttpClient = HttpClient::builder()
            .dns_resolver(resolver.clone())
            .plaintext();

        let resp = http
            .send(post(format!("http://resolver-test.invalid:{port}/")))
            .await
            .expect("custom resolver must supply the address");
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(resolver.calls(), 1);
        server.await.unwrap();
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_skipped_for_ip_literal() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_one_http1_ok(listener));

        let resolver = TestResolver::new(|| Box::pin(async { Err("must not be called".into()) }));
        let http = HttpClient::builder()
            .dns_resolver(resolver.clone())
            .plaintext();

        let resp = http.send(post(format!("http://{addr}/"))).await.unwrap();
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(resolver.calls(), 0);
        server.await.unwrap();
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_error_is_unavailable() {
        let resolver = TestResolver::new(|| Box::pin(async { Err("no such host".into()) }));
        let http = HttpClient::builder()
            .dns_resolver(resolver.clone())
            .plaintext();

        let err = http
            .send(post("http://resolver-test.invalid:80/".to_owned()))
            .await
            .expect_err("a resolver error must fail the request");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(
            error_chain(&err).last().map(String::as_str),
            Some("no such host"),
            "the resolver's error must stay in the source chain: {err:?}"
        );
        assert_eq!(resolver.calls(), 1);
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_connect_error_is_unavailable() {
        let resolver = TestResolver::new(|| {
            Box::pin(async { Err(ConnectError::permission_denied("blocked by policy").into()) })
        });
        let http = HttpClient::builder().dns_resolver(resolver).plaintext();

        let err = http
            .send(post("http://resolver-test.invalid:80/".to_owned()))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable, "{err:?}");
    }

    /// hyper reports an empty address list as a TCP failure ("Network
    /// unreachable"), so the adapter fails the lookup instead.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_empty_answer_fails_the_lookup() {
        let resolver = TestResolver::new(|| Box::pin(async { Ok(vec![]) }));
        let http = HttpClient::builder()
            .dns_resolver(resolver.clone())
            .plaintext();

        let err = http
            .send(post("http://resolver-test.invalid:80/".to_owned()))
            .await
            .expect_err("an empty answer must fail the request");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(
            error_chain(&err).last().map(String::as_str),
            Some("resolver returned no addresses for resolver-test.invalid"),
            "{err:?}"
        );
    }

    /// Pins half of hyper-util's port rule, which [`Resolve::resolve`] documents.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_port_is_dialled_without_a_uri_port() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(serve_one_http1_ok(listener));

        let resolver = TestResolver::new(move || {
            Box::pin(async move { Ok(vec![([127, 0, 0, 1], port).into()]) })
        });
        let http = HttpClient::builder().dns_resolver(resolver).plaintext();

        let resp = http
            .send(post("http://resolver-test.invalid/".to_owned()))
            .await
            .expect("the resolver's port must be dialled");
        assert_eq!(resp.status(), http::StatusCode::OK);
        server.await.unwrap();
    }

    /// Pins half of hyper-util's port rule, which [`Resolve::resolve`] documents.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_dns_resolver_port_yields_to_an_explicit_uri_port() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(serve_one_http1_ok(listener));

        // Port 1 should not have a listener, so dialling it would fail.
        let resolver =
            TestResolver::new(|| Box::pin(async { Ok(vec![([127, 0, 0, 1], 1).into()]) }));
        let http = HttpClient::builder().dns_resolver(resolver).plaintext();

        let resp = http
            .send(post(format!("http://resolver-test.invalid:{port}/")))
            .await
            .expect("the URI's port must replace the resolver's");
        assert_eq!(resp.status(), http::StatusCode::OK);
        server.await.unwrap();
    }

    /// A server config whose certificate names only `resolver-test.invalid`,
    /// and a client config that trusts that certificate.
    #[cfg(feature = "client-tls")]
    fn resolver_test_pki() -> (rustls::ServerConfig, std::sync::Arc<rustls::ClientConfig>) {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(["resolver-test.invalid".to_owned()]).unwrap();
        let cert = cert.der().clone();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der());

        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let server = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())
            .unwrap();
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        (server, std::sync::Arc::new(client))
    }

    /// Accept one TLS connection. Returns the server name that the client
    /// sent, and the stream.
    #[cfg(feature = "client-tls")]
    async fn accept_tls(
        listener: tokio::net::TcpListener,
        config: rustls::ServerConfig,
    ) -> (
        String,
        tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    ) {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config))
            .accept(tcp)
            .await
            .unwrap();
        let server_name = tls.get_ref().1.server_name().unwrap().to_owned();
        (server_name, tls)
    }

    /// The certificate names the URI's host and not the loopback address that
    /// the resolver returns, so a completed handshake proves that verification
    /// uses the URI's host.
    #[cfg(feature = "client-tls")]
    #[tokio::test]
    async fn http_client_tls_verifies_the_uri_host_with_a_dns_resolver() {
        let (server_config, client_config) = resolver_test_pki();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (server_name, tls) = accept_tls(listener, server_config).await;
            answer_http1_ok(tls).await;
            server_name
        });

        let resolver =
            TestResolver::new(|| Box::pin(async { Ok(vec![([127, 0, 0, 1], 0).into()]) }));
        let http = HttpClient::builder()
            .dns_resolver(resolver.clone())
            .with_tls(client_config);

        let resp = http
            .send(post(format!("https://resolver-test.invalid:{port}/")))
            .await
            .expect("the handshake must verify the URI's host");
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(resolver.calls(), 1);
        assert_eq!(server.await.unwrap(), "resolver-test.invalid");
    }

    /// As `http_client_tls_verifies_the_uri_host_with_a_dns_resolver`, for
    /// [`Http2Connection`]'s own TLS handshake.
    #[cfg(feature = "client-tls")]
    #[tokio::test]
    async fn http2_connection_tls_verifies_the_uri_host_with_a_dns_resolver() {
        let (mut server_config, client_config) = resolver_test_pki();
        server_config.alpn_protocols = vec![b"h2".to_vec()];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(accept_tls(listener, server_config));

        let resolver =
            TestResolver::new(|| Box::pin(async { Ok(vec![([127, 0, 0, 1], 0).into()]) }));
        let _conn = Http2Connection::builder()
            .dns_resolver(resolver.clone())
            .connect_tls(
                format!("https://resolver-test.invalid:{port}")
                    .parse()
                    .unwrap(),
                client_config,
            )
            .await
            .expect("the handshake must verify the URI's host");
        assert_eq!(resolver.calls(), 1);
        let (server_name, _tls) = server.await.unwrap();
        assert_eq!(server_name, "resolver-test.invalid");
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_establishment_timeout_bounds_hung_resolver() {
        use std::time::Instant;

        let resolver = TestResolver::new(|| Box::pin(std::future::pending()));
        let http = HttpClient::builder()
            .establishment_timeout(Duration::from_millis(150))
            .dns_resolver(resolver.clone())
            .plaintext();

        let start = Instant::now();
        let err = http
            .send(post("http://resolver-test.invalid:80/".to_owned()))
            .await
            .expect_err("a hung resolver must not hang the request");
        let elapsed = start.elapsed();
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(resolver.calls(), 1);
        assert!(
            elapsed >= Duration::from_millis(100) && elapsed < Duration::from_secs(2),
            "establishment_timeout(150ms) should fire at ~150ms, took {elapsed:?}: {err}"
        );
    }

    /// Carrying `Arc<dyn Resolve>` must not cost a builder an auto trait.
    #[cfg(feature = "client")]
    #[test]
    fn builders_keep_their_auto_traits() {
        fn check<T: Send + Sync + Clone + std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        fn check_thread_safe<T: Send + Sync + Clone>() {}

        check::<HttpClientBuilder>();
        // hyper's `Arc<dyn Timer>` makes this builder `!UnwindSafe` whatever
        // the resolver field is.
        check_thread_safe::<Http2ConnectionBuilder>();
    }

    #[cfg(feature = "client")]
    #[test]
    fn builder_debug_names_the_resolver_kind() {
        let builder = HttpClient::builder();
        assert!(format!("{builder:?}").contains("dns_resolver: System"));
        let builder = builder.dns_resolver(TestResolver::new(|| Box::pin(std::future::pending())));
        assert!(format!("{builder:?}").contains("dns_resolver: Custom"));
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_plaintext_send_failure_preserves_source() {
        let http = HttpClient::plaintext();
        // Port 1 should not have a listener — the OS refuses immediately.
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://127.0.0.1:1/")
            .body(full_body(Bytes::new()))
            .unwrap();

        let err = http
            .send(req)
            .await
            .expect_err("connect to port 1 must fail");
        assert!(
            err.message
                .as_deref()
                .unwrap()
                .contains("HTTP request failed"),
            "unexpected message: {err:?}"
        );
        assert!(
            std::error::Error::source(&err).is_some(),
            "connection-refused failure must retain its cause as source(): {err:?}"
        );
    }

    #[cfg(feature = "client-tls")]
    #[tokio::test]
    async fn http_client_tls_send_failure_preserves_source() {
        let tls_config = std::sync::Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
        );
        let http = HttpClient::with_tls(tls_config);
        // Port 1 should not have a listener — the OS refuses before any TLS
        // handshake starts.
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("https://127.0.0.1:1/")
            .body(full_body(Bytes::new()))
            .unwrap();

        let err = http
            .send(req)
            .await
            .expect_err("connect to port 1 must fail");
        assert!(
            err.message
                .as_deref()
                .unwrap()
                .contains("HTTPS request failed"),
            "unexpected message: {err:?}"
        );
        assert!(
            std::error::Error::source(&err).is_some(),
            "connection-refused failure must retain its cause as source(): {err:?}"
        );
    }

    #[test]
    fn client_config_builders_round_trip_through_accessors() {
        // Each `with_*` builder must be readable back through the bare-name
        // accessor — the public read contract that replaces direct field
        // access (#90).
        let mut headers = http::HeaderMap::new();
        headers.insert("x-base", "v".parse().unwrap());

        let config = ClientConfig::new("http://example.com:8080".parse().unwrap())
            .with_protocol(Protocol::Grpc)
            .with_codec_format(CodecFormat::Json)
            .with_compression(CompressionRegistry::default())
            .compress_requests("gzip")
            .with_compression_policy(CompressionPolicy::default())
            .with_default_timeout(Duration::from_secs(30))
            .with_default_max_message_size(4096)
            .with_default_headers(headers.clone())
            .with_default_header("x-extra", "1");

        assert_eq!(config.base_uri().to_string(), "http://example.com:8080/");
        assert_eq!(config.protocol(), Protocol::Grpc);
        assert_eq!(config.codec_format(), CodecFormat::Json);
        assert_eq!(config.request_compression(), Some("gzip"));
        assert_eq!(config.default_timeout(), Some(Duration::from_secs(30)));
        assert_eq!(config.default_max_message_size(), Some(4096));
        assert_eq!(config.default_headers().get("x-base").unwrap(), "v");
        assert_eq!(config.default_headers().get("x-extra").unwrap(), "1");
        // `compression()` and `compression_policy()` return references / copies
        // of the registry/policy; they don't impl PartialEq, so we just exercise
        // that the accessors compile and don't panic.
        let _ = config.compression();
        let _ = config.compression_policy();
    }

    #[test]
    fn client_config_defaults() {
        let config = ClientConfig::new("http://localhost".parse().unwrap());
        assert_eq!(config.protocol(), Protocol::Connect);
        assert_eq!(config.codec_format(), CodecFormat::Proto);
        assert_eq!(config.request_compression(), None);
        assert_eq!(config.default_timeout(), None);
        assert_eq!(config.default_max_message_size(), None);
        assert!(config.default_headers().is_empty());
    }

    #[test]
    fn call_options_builders_round_trip_through_accessors() {
        let options = CallOptions::default()
            .with_timeout(Duration::from_secs(5))
            .with_header("x-request-id", "abc")
            .with_max_message_size(2048)
            .with_compress(true);

        assert_eq!(options.timeout(), Some(Duration::from_secs(5)));
        assert_eq!(options.headers().get("x-request-id").unwrap(), "abc");
        assert_eq!(options.max_message_size(), Some(2048));
        assert_eq!(options.compress(), Some(true));
    }

    #[test]
    fn call_options_defaults() {
        let options = CallOptions::default();
        assert!(options.headers().is_empty());
        assert_eq!(options.timeout(), None);
        assert_eq!(options.max_message_size(), None);
        assert_eq!(options.compress(), None);
    }

    #[cfg(feature = "client")]
    #[test]
    fn test_http_client_plaintext_creation() {
        let _client = HttpClient::plaintext();
        let _client = HttpClient::plaintext_http2_only();
    }

    /// Compile-time assertion that public client types all satisfy `Debug`.
    ///
    /// `Result::unwrap_err()` requires `T: Debug` (so that an unexpected `Ok`
    /// can be printed in the panic message). Without these impls, integration
    /// tests doing `client.foo(req).await.unwrap_err()` won't compile.
    #[test]
    fn client_types_are_debug() {
        fn assert_debug<T: std::fmt::Debug>() {}

        // UnaryResponse<Resp> — derived; the bound `Resp: Debug` is satisfied
        // by `OwnedView<V>` whenever `V: Debug` (which all generated view
        // types are).
        assert_debug::<UnaryResponse<()>>();

        // Stream types — manual impls that print state summary (body type `B`
        // is typically `hyper::body::Incoming` which isn't Debug).
        assert_debug::<ServerStream<http_body_util::Empty<Bytes>, ()>>();
        assert_debug::<BidiStream<http_body_util::Empty<Bytes>, (), ()>>();
        assert_debug::<BidiSendHalf<()>>();
        assert_debug::<BidiRecvHalf<http_body_util::Empty<Bytes>, ()>>();

        // Transports — manual impls that print mode/connection state.
        #[cfg(feature = "client")]
        assert_debug::<HttpClient>();
    }

    #[test]
    fn bidi_stream_auto_traits() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        fn assert_unpin<T: Unpin>() {}

        type TestBidi = BidiStream<http_body_util::Empty<Bytes>, (), ()>;

        assert_send::<TestBidi>();
        assert_sync::<TestBidi>();
        assert_unpin::<TestBidi>();

        // The halves are moved into separate spawned tasks, so their auto
        // traits are individually load-bearing, not just via containment.
        type TestSend = BidiSendHalf<()>;
        type TestRecv = BidiRecvHalf<http_body_util::Empty<Bytes>, ()>;

        assert_send::<TestSend>();
        assert_sync::<TestSend>();
        assert_unpin::<TestSend>();
        assert_send::<TestRecv>();
        assert_sync::<TestRecv>();
        assert_unpin::<TestRecv>();
    }

    fn connect_success_body(message: &str) -> Bytes {
        use buffa::Message;
        use buffa_types::google::protobuf::StringValue;

        let mut body = BytesMut::new();
        body.extend_from_slice(
            &Envelope::data(StringValue::from(message).encode_to_bytes()).encode(),
        );
        body.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"{}")).encode());
        body.freeze()
    }

    fn connect_response<B>(status: http::StatusCode, body: B) -> Response<B> {
        Response::builder().status(status).body(body).unwrap()
    }

    fn bidi_stream_with_response_task<B>(
        response_task: tokio::task::JoinHandle<Result<Response<B>, ConnectError>>,
        deadline: Option<std::time::Instant>,
    ) -> BidiStream<
        B,
        buffa_types::google::protobuf::StringValue,
        buffa_types::google::protobuf::__buffa::view::StringValueView<'static>,
    > {
        BidiStream {
            send: BidiSendHalf {
                tx: None,
                encoder: crate::envelope::EnvelopeEncoder::uncompressed(),
                codec_format: CodecFormat::Proto,
                deadline,
                _req: PhantomData,
            },
            recv: BidiRecvHalf {
                recv: RecvState::AwaitingHeaders(response_task),
                failed_trailers: None,
                stream_config: StreamConfig {
                    element_memory_limit: None,
                    protocol: Protocol::Connect,
                    codec_format: CodecFormat::Proto,
                    compression: CompressionRegistry::new(),
                    max_message_size: Some(1024),
                    deadline,
                },
            },
        }
    }

    struct GatedBody {
        shared: std::sync::Arc<std::sync::Mutex<GatedBodyState>>,
    }

    struct GatedBodyRelease {
        shared: std::sync::Arc<std::sync::Mutex<GatedBodyState>>,
    }

    struct GatedBodyState {
        first_poll: Option<tokio::sync::oneshot::Sender<()>>,
        released: Option<Bytes>,
        done: bool,
        waker: Option<std::task::Waker>,
    }

    impl GatedBody {
        fn new() -> (Self, tokio::sync::oneshot::Receiver<()>, GatedBodyRelease) {
            let (first_poll_tx, first_poll_rx) = tokio::sync::oneshot::channel();
            let shared = std::sync::Arc::new(std::sync::Mutex::new(GatedBodyState {
                first_poll: Some(first_poll_tx),
                released: None,
                done: false,
                waker: None,
            }));

            (
                Self {
                    shared: shared.clone(),
                },
                first_poll_rx,
                GatedBodyRelease { shared },
            )
        }
    }

    impl GatedBodyRelease {
        fn release(self, bytes: Bytes) {
            let mut state = self.shared.lock().unwrap();
            state.released = Some(bytes);
            if let Some(waker) = state.waker.take() {
                waker.wake();
            }
        }
    }

    impl Body for GatedBody {
        type Data = Bytes;
        type Error = ConnectError;

        fn poll_frame(
            self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, ConnectError>>> {
            let mut state = self.shared.lock().unwrap();
            if let Some(first_poll) = state.first_poll.take() {
                let _ = first_poll.send(());
            }

            if state.done {
                return std::task::Poll::Ready(None);
            }

            if let Some(bytes) = state.released.take() {
                state.done = true;
                return std::task::Poll::Ready(Some(Ok(http_body::Frame::data(bytes))));
            }

            state.waker = Some(cx.waker().clone());
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn bidi_message_cancel_before_headers_resumes() {
        use buffa_types::google::protobuf::StringValue;

        let (response_tx, response_rx) =
            tokio::sync::oneshot::channel::<Result<Response<Full<Bytes>>, ConnectError>>();
        let response_task = tokio::spawn(async move {
            response_rx
                .await
                .expect("test response sender should stay alive")
        });
        let mut stream = bidi_stream_with_response_task(response_task, None);

        let mut first_message = Box::pin(stream.message::<StringValue>());
        assert!(matches!(
            futures::poll!(&mut first_message),
            std::task::Poll::Pending
        ));
        drop(first_message);

        assert!(stream.error().is_none());
        assert!(stream.headers().is_none());

        response_tx
            .send(Ok(connect_response(
                http::StatusCode::OK,
                Full::new(connect_success_body("hello")),
            )))
            .expect("detached response task should still receive headers");

        let msg = stream
            .message::<StringValue>()
            .await
            .expect("cancelled header wait should resume")
            .expect("stream should yield first response message");
        assert_eq!(msg.view().value, "hello");
        assert!(stream.message::<StringValue>().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn bidi_message_cancel_during_connect_error_body_resumes() {
        use buffa_types::google::protobuf::StringValue;

        let (body, body_polled, body_release) = GatedBody::new();
        let (response_ready_tx, response_ready_rx) = tokio::sync::oneshot::channel();
        let response_task = tokio::spawn(async move {
            let response = connect_response(http::StatusCode::BAD_REQUEST, body);
            let _ = response_ready_tx.send(());
            Ok(response)
        });
        response_ready_rx
            .await
            .expect("response task should have prepared headers");
        let mut stream = bidi_stream_with_response_task(response_task, None);

        let mut first_message = Box::pin(stream.message::<StringValue>());
        assert!(matches!(
            futures::poll!(&mut first_message),
            std::task::Poll::Pending
        ));
        body_polled
            .await
            .expect("Connect error body should be polled");
        drop(first_message);

        assert!(stream.error().is_none());
        assert!(stream.headers().is_none());

        body_release.release(Bytes::from_static(
            br#"{"code":"invalid_argument","message":"bad request"}"#,
        ));

        let err = stream
            .message::<StringValue>()
            .await
            .expect_err("server Connect error should be preserved");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert_eq!(err.message.as_deref(), Some("bad request"));
        let again = stream
            .message::<StringValue>()
            .await
            .expect_err("initialization error should be sticky");
        assert_eq!(again.code, ErrorCode::InvalidArgument);
        assert_eq!(stream.error().unwrap().code, ErrorCode::InvalidArgument);
    }

    #[tokio::test(start_paused = true)]
    async fn bidi_message_deadline_before_headers_stays_sticky() {
        use buffa_types::google::protobuf::StringValue;

        let (_response_tx, response_rx) =
            tokio::sync::oneshot::channel::<Result<Response<Full<Bytes>>, ConnectError>>();
        let response_task = tokio::spawn(async move {
            response_rx
                .await
                .expect("test intentionally keeps response pending")
        });
        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        let mut stream = bidi_stream_with_response_task(response_task, Some(deadline));

        let err = stream
            .message::<StringValue>()
            .await
            .expect_err("deadline should fail receive initialization");
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);

        let again = stream
            .message::<StringValue>()
            .await
            .expect_err("deadline failure should be sticky");
        assert_eq!(again.code, ErrorCode::DeadlineExceeded);
        assert_eq!(stream.error().unwrap().code, ErrorCode::DeadlineExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn bidi_message_deadline_during_connect_error_body_stays_sticky() {
        use buffa_types::google::protobuf::StringValue;

        let (body, body_polled, _body_release) = GatedBody::new();
        let (response_ready_tx, response_ready_rx) = tokio::sync::oneshot::channel();
        let response_task = tokio::spawn(async move {
            let response = connect_response(http::StatusCode::BAD_REQUEST, body);
            let _ = response_ready_tx.send(());
            Ok(response)
        });
        response_ready_rx
            .await
            .expect("response task should have prepared headers");

        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        let mut stream = bidi_stream_with_response_task(response_task, Some(deadline));

        let mut first_message = Box::pin(stream.message::<StringValue>());
        assert!(matches!(
            futures::poll!(&mut first_message),
            std::task::Poll::Pending
        ));
        body_polled
            .await
            .expect("Connect error body should be polled");

        // Keep `_body_release` alive and unused so the gated body remains
        // pending until the call deadline fires.
        let err = first_message
            .await
            .expect_err("deadline should fail response construction");
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);

        let again = stream
            .message::<StringValue>()
            .await
            .expect_err("construction deadline should be sticky");
        assert_eq!(again.code, ErrorCode::DeadlineExceeded);
        assert_eq!(stream.error().unwrap().code, ErrorCode::DeadlineExceeded);
    }

    #[tokio::test]
    async fn bidi_message_transport_failure_is_sticky() {
        use buffa_types::google::protobuf::StringValue;

        let response_task = tokio::spawn(async {
            Err::<Response<Full<Bytes>>, _>(ConnectError::unavailable("request failed: boom"))
        });
        let mut stream = bidi_stream_with_response_task(response_task, None);

        let err = stream
            .message::<StringValue>()
            .await
            .expect_err("transport failure should fail receive initialization");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(err.message.as_deref(), Some("request failed: boom"));

        let again = stream
            .message::<StringValue>()
            .await
            .expect_err("transport failure should be sticky");
        assert_eq!(again.code, ErrorCode::Unavailable);
        assert_eq!(again.message.as_deref(), Some("request failed: boom"));
        assert_eq!(stream.error().unwrap().code, ErrorCode::Unavailable);
    }

    #[tokio::test]
    async fn bidi_drop_aborts_headers_task() {
        let (guard_tx, guard_rx) = tokio::sync::oneshot::channel::<()>();
        let (_never_tx, never_rx) =
            tokio::sync::oneshot::channel::<Result<Response<Full<Bytes>>, ConnectError>>();
        let response_task = tokio::spawn(async move {
            let _guard = guard_tx;
            never_rx.await.expect("test never resolves the response")
        });
        let stream = bidi_stream_with_response_task(response_task, None);
        drop(stream);

        // The abort drops the task and with it `_guard`, erroring the
        // receiver. Without the abort the task stays parked and this times out.
        tokio::time::timeout(Duration::from_secs(5), guard_rx)
            .await
            .expect("dropped BidiStream should abort the headers task")
            .expect_err("guard sender should be dropped by the abort");
    }

    #[tokio::test]
    async fn bidi_drop_aborts_pending_construction() {
        use buffa_types::google::protobuf::StringValue;

        let (body, body_polled, body_release) = GatedBody::new();
        let (response_ready_tx, response_ready_rx) = tokio::sync::oneshot::channel();
        let response_task = tokio::spawn(async move {
            let response = connect_response(http::StatusCode::BAD_REQUEST, body);
            let _ = response_ready_tx.send(());
            Ok(response)
        });
        response_ready_rx
            .await
            .expect("response task should have prepared headers");
        let mut stream = bidi_stream_with_response_task(response_task, None);

        let mut first_message = Box::pin(stream.message::<StringValue>());
        assert!(matches!(
            futures::poll!(&mut first_message),
            std::task::Poll::Pending
        ));
        body_polled
            .await
            .expect("Connect error body should be polled");
        drop(first_message);
        drop(stream);

        // Aborting the construction task drops the gated response body; the
        // release handle then holds the only reference to the shared state.
        tokio::time::timeout(Duration::from_secs(5), async {
            while std::sync::Arc::strong_count(&body_release.shared) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropped BidiStream should abort construction and drop the body");
    }

    #[tokio::test(start_paused = true)]
    async fn bidi_deadline_aborts_headers_task() {
        use buffa_types::google::protobuf::StringValue;

        let (guard_tx, guard_rx) = tokio::sync::oneshot::channel::<()>();
        let (_never_tx, never_rx) =
            tokio::sync::oneshot::channel::<Result<Response<Full<Bytes>>, ConnectError>>();
        let response_task = tokio::spawn(async move {
            let _guard = guard_tx;
            never_rx.await.expect("test never resolves the response")
        });
        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        let mut stream = bidi_stream_with_response_task(response_task, Some(deadline));

        let err = stream
            .message::<StringValue>()
            .await
            .expect_err("deadline should fail receive initialization");
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);

        // Failing the call at the deadline aborts (not detaches) the headers
        // task, dropping `_guard`.
        tokio::time::timeout(Duration::from_secs(5), guard_rx)
            .await
            .expect("deadline failure should abort the headers task")
            .expect_err("guard sender should be dropped by the abort");
    }

    /// The streaming path carries its own copy of the budget, so a
    /// construction site that forgot to populate it would leave streamed
    /// messages decoding under buffa's default while the unary tests stayed
    /// green. Drive a real over-budget envelope through `ServerStream` to
    /// pin that the field is actually consulted.
    #[tokio::test]
    async fn server_stream_per_message_decode_honours_the_element_budget() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::{ListValueView, ValueView};
        use buffa_types::google::protobuf::{ListValue, Value};

        // Sized from the view type, since that is what `message()` decodes.
        let n = crate::test_budget::elements_over_default_budget::<ValueView<'_>>();
        let list = ListValue {
            values: (0..n).map(|_| Value::default()).collect(),
            ..Default::default()
        };
        let envelope = Envelope::data(list.encode_to_bytes()).encode();

        let make = |element_memory_limit| ServerStream::<_, ListValueView<'static>> {
            element_memory_limit,
            headers: http::HeaderMap::new(),
            body: Full::new(envelope.clone()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(64 * 1024 * 1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Connect,
            max_message_size: 64 * 1024 * 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = make(None)
            .message()
            .await
            .expect_err("a streamed message must be rejected at buffa's default budget");
        assert_eq!(err.code, ErrorCode::ResourceExhausted);

        let msg = make(Some(usize::MAX))
            .message()
            .await
            .expect("raising the stream's budget must admit the same envelope")
            .expect("the envelope carries a data frame");
        assert_eq!(msg.view().values.len(), n);
    }

    type FramesBody = http_body_util::StreamBody<
        futures::stream::Iter<
            std::vec::IntoIter<Result<http_body::Frame<Bytes>, std::convert::Infallible>>,
        >,
    >;

    /// A `ServerStream` over the given body frames, as the call path builds it.
    fn frames_stream<V>(
        protocol: Protocol,
        encoding: Option<&str>,
        frames: Vec<Bytes>,
    ) -> ServerStream<FramesBody, V> {
        let frames: Vec<_> = frames
            .into_iter()
            .map(|b| Ok(http_body::Frame::data(b)))
            .collect();
        ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body: http_body_util::StreamBody::new(futures::stream::iter(frames)),
            frame: Bytes::new(),
            assembler: response_assembler(protocol, 1024 * 1024),
            encoding: encoding.map(str::to_owned),
            compression: CompressionRegistry::default(),
            codec_format: CodecFormat::Proto,
            protocol,
            max_message_size: 1024 * 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        }
    }

    /// A large streamed message split across transport frames arrives as
    /// the sole owner of its allocation; the stream keeps no buffer that
    /// shares it.
    #[tokio::test]
    async fn server_stream_large_message_owns_its_allocation() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        const LEN: usize = 512 * 1024;
        let wire =
            Envelope::data(StringValue::from("x".repeat(LEN).as_str()).encode_to_bytes()).encode();
        let frames = wire.chunks(16 * 1024).map(Bytes::copy_from_slice).collect();
        let mut stream = frames_stream::<StringValueView<'static>>(Protocol::Connect, None, frames);

        let msg = stream.message().await.unwrap().expect("data envelope");
        assert_eq!(msg.view().value.len(), LEN);
        assert!(
            msg.bytes().is_unique(),
            "stream shares the message's allocation"
        );
        assert!(stream.frame.is_empty());
    }

    /// Several messages in one body frame are each their own allocation, and
    /// the stream releases the transport frame once it is consumed.
    #[tokio::test]
    async fn server_stream_messages_in_one_frame_are_independent() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut wire = BytesMut::new();
        for v in ["one", "two"] {
            wire.extend_from_slice(
                &Envelope::data(StringValue::from(v).encode_to_bytes()).encode(),
            );
        }
        wire.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"{}")).encode());
        let body_frame = wire.freeze();
        let backing = body_frame.clone();
        let mut stream =
            frames_stream::<StringValueView<'static>>(Protocol::Connect, None, vec![body_frame]);

        let one = stream.message().await.unwrap().expect("first");
        let two = stream.message().await.unwrap().expect("second");
        assert_eq!((one.view().value, two.view().value), ("one", "two"));
        assert!(
            stream.message().await.unwrap().is_none(),
            "clean END_STREAM"
        );
        assert!(backing.is_unique(), "consumed transport frame is released");
    }

    /// gRPC-Web trailers arrive as a 0x80-flagged frame in the body; split
    /// across transport frames at arbitrary points it still ends the stream
    /// cleanly with the trailers exposed.
    #[tokio::test]
    async fn grpc_web_server_stream_trailer_frame_split_across_frames() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut wire = BytesMut::new();
        wire.extend_from_slice(&Envelope::data(StringValue::from("hi").encode_to_bytes()).encode());
        let trailer = Envelope {
            flags: crate::envelope::flags::GRPC_WEB_TRAILER,
            data: Bytes::from_static(b"grpc-status: 0\r\nx-custom: yes\r\n"),
        };
        wire.extend_from_slice(&trailer.encode());
        // Split inside the data payload, inside the trailer header, and
        // inside the trailer block.
        let frames = [0, 8, 12, 25, wire.len()]
            .windows(2)
            .map(|w| Bytes::copy_from_slice(&wire[w[0]..w[1]]))
            .collect();
        let mut stream = frames_stream::<StringValueView<'static>>(Protocol::GrpcWeb, None, frames);

        let msg = stream.message().await.unwrap().expect("data message");
        assert_eq!(msg.view().value, "hi");
        assert!(
            stream.message().await.unwrap().is_none(),
            "grpc-status 0 is a clean end"
        );
        assert_eq!(stream.trailers().unwrap()["x-custom"], "yes");
    }

    /// A gRPC-Web trailer frame carrying an error status fails the stream
    /// with that status; a compressed trailer block is decompressed first.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn grpc_web_server_stream_compressed_error_trailer() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let registry = CompressionRegistry::default();
        let block = registry
            .compress("gzip", b"grpc-status: 8\r\ngrpc-message: slow%20down\r\n")
            .unwrap();
        let trailer = Envelope {
            flags: crate::envelope::flags::GRPC_WEB_TRAILER | crate::envelope::flags::COMPRESSED,
            data: block,
        };
        let mut stream = frames_stream::<StringValueView<'static>>(
            Protocol::GrpcWeb,
            Some("gzip"),
            vec![trailer.encode()],
        );

        let err = stream
            .message()
            .await
            .expect_err("error status ends the stream");
        assert_eq!(err.code, ErrorCode::ResourceExhausted);
        assert_eq!(err.message.as_deref(), Some("slow down"));
        assert!(stream.trailers().is_some());
    }

    /// The trailer frame is metadata, not a message: it is accepted past
    /// `max_message_size` (within the slack), while a data envelope of the
    /// same size is rejected on its header.
    #[tokio::test]
    async fn grpc_web_server_stream_trailer_not_bound_by_message_limit() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut block = b"grpc-status: 0\r\n".to_vec();
        block.extend(std::iter::repeat_n(b'\n', 2000));
        let trailer = Envelope {
            flags: crate::envelope::flags::GRPC_WEB_TRAILER,
            data: Bytes::from(block.clone()),
        };
        let mut stream = frames_stream::<StringValueView<'static>>(
            Protocol::GrpcWeb,
            None,
            vec![trailer.encode()],
        );
        stream.assembler = response_assembler(Protocol::GrpcWeb, 1024);
        stream.max_message_size = 1024;
        assert!(stream.message().await.unwrap().is_none(), "clean end");

        let mut stream = frames_stream::<StringValueView<'static>>(
            Protocol::GrpcWeb,
            None,
            vec![Envelope::data(Bytes::from(block)).encode()],
        );
        stream.assembler = response_assembler(Protocol::GrpcWeb, 1024);
        stream.max_message_size = 1024;
        let err = stream
            .message()
            .await
            .expect_err("over-limit data envelope");
        assert_eq!(err.code, ErrorCode::ResourceExhausted);

        // A trailer frame larger than the trailer parser accepts is rejected
        // on its header, as a trailer, not against the message limit.
        let mut header = vec![crate::envelope::flags::GRPC_WEB_TRAILER];
        header.extend_from_slice(&(MAX_GRPC_WEB_TRAILER_SIZE as u32 + 1).to_be_bytes());
        let mut stream = frames_stream::<StringValueView<'static>>(
            Protocol::GrpcWeb,
            None,
            vec![Bytes::from(header)],
        );
        stream.assembler = response_assembler(Protocol::GrpcWeb, 1024);
        stream.max_message_size = 1024;
        let err = stream.message().await.expect_err("over-limit trailer");
        assert_eq!(err.code, ErrorCode::ResourceExhausted);
        assert!(
            err.message
                .as_deref()
                .is_some_and(|m| m.starts_with("grpc-web trailer size")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn connect_server_stream_truncated_after_data_errors() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let body = Full::new(Envelope::data(StringValue::from("hello").encode_to_bytes()).encode());
        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Connect,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let msg = stream
            .message()
            .await
            .expect("first message should decode")
            .expect("stream should yield the data envelope before EOF");
        assert_eq!(msg.view().value, "hello");

        let err = match stream.message().await {
            Err(err) => err,
            Ok(Some(_)) => panic!("truncated stream unexpectedly yielded another message"),
            Ok(None) => panic!("truncated stream ended cleanly without END_STREAM"),
        };
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(
            err.to_string().contains("END_STREAM"),
            "unexpected error: {err}"
        );

        // Sticky: a re-poll must not degrade truncation to a clean-looking
        // `Ok(None)`.
        let again = stream
            .message()
            .await
            .expect_err("truncation error must be sticky");
        assert_eq!(again.code, ErrorCode::Internal);
    }

    /// A Connect streaming response whose body is empty (zero envelopes,
    /// immediate EOF) is also missing its END_STREAM envelope and must
    /// error rather than report a clean end of stream.
    #[tokio::test]
    async fn connect_server_stream_empty_body_errors() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let body = Full::new(Bytes::new());
        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Connect,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = match stream.message().await {
            Err(err) => err,
            Ok(Some(_)) => panic!("empty body unexpectedly yielded a message"),
            Ok(None) => panic!("empty body without END_STREAM ended cleanly"),
        };
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(
            err.to_string().contains("END_STREAM"),
            "unexpected error: {err}"
        );

        let again = stream
            .message()
            .await
            .expect_err("truncation error must be sticky");
        assert_eq!(again.code, ErrorCode::Internal);
    }

    /// `Ok(None)` means the RPC succeeded — a Connect END_STREAM envelope
    /// carrying an error must come back as `Err` from `message()`, sticky
    /// across calls, with `error()` still available for inspection.
    #[tokio::test]
    async fn connect_end_stream_error_returned_from_message() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut body = BytesMut::new();
        body.extend_from_slice(
            &Envelope::data(StringValue::from("hello").encode_to_bytes()).encode(),
        );
        body.extend_from_slice(
            &Envelope::end_stream(Bytes::from_static(
                b"{\"error\":{\"code\":\"out_of_range\",\"message\":\"requested position no longer retained\"},\
                  \"metadata\":{\"x-detail\":[\"42\"]}}",
            ))
            .encode(),
        );
        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body: Full::new(body.freeze()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Connect,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let msg = stream
            .message()
            .await
            .expect("data envelope should decode")
            .expect("stream should yield the data message first");
        assert_eq!(msg.view().value, "hello");

        let err = stream
            .message()
            .await
            .expect_err("errored END_STREAM must surface as Err, not Ok(None)");
        assert_eq!(err.code, ErrorCode::OutOfRange);
        assert_eq!(
            err.message.as_deref(),
            Some("requested position no longer retained")
        );

        // Sticky: re-polling a failed stream re-reports the failure.
        let again = stream
            .message()
            .await
            .expect_err("terminal error is sticky");
        assert_eq!(again.code, ErrorCode::OutOfRange);

        // Post-hoc accessors still work.
        assert_eq!(stream.error().map(|e| e.code), Some(ErrorCode::OutOfRange));
        assert_eq!(
            stream
                .trailers()
                .and_then(|t| t.get("x-detail"))
                .and_then(|v| v.to_str().ok()),
            Some("42")
        );
    }

    /// Malformed Connect END_STREAM JSON is a protocol error. It must not be
    /// treated as an empty successful end-stream payload.
    #[tokio::test]
    async fn connect_malformed_end_stream_json_errors() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut body = BytesMut::new();
        body.extend_from_slice(
            &Envelope::data(StringValue::from("hello").encode_to_bytes()).encode(),
        );
        body.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"not json")).encode());

        let mut headers = http::HeaderMap::new();
        headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body: Full::new(body.freeze()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Connect,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let msg = stream
            .message()
            .await
            .expect("data envelope should decode")
            .expect("stream should yield the data message first");
        assert_eq!(msg.view().value, "hello");

        let err = stream
            .message()
            .await
            .expect_err("malformed END_STREAM must surface as Err, not Ok(None)");
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(
            err.to_string()
                .contains("malformed Connect END_STREAM JSON"),
            "unexpected error: {err}"
        );
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");

        let again = stream
            .message()
            .await
            .expect_err("malformed END_STREAM error must be sticky");
        assert_eq!(again.code, ErrorCode::Internal);
        assert_eq!(
            again.response_headers().get("x-from-headers").unwrap(),
            "yes"
        );
    }

    /// A server error carried by a well-formed Connect END_STREAM is still
    /// an error the caller inspects for context: it must arrive with the
    /// response headers and with the trailing metadata the same envelope
    /// supplied, on the first read and on every sticky replay after it.
    #[tokio::test]
    async fn connect_end_stream_error_carries_response_metadata() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut body = BytesMut::new();
        body.extend_from_slice(
            &Envelope::end_stream(Bytes::from_static(
                b"{\"error\":{\"code\":\"permission_denied\",\"message\":\"nope\"},\
                  \"metadata\":{\"x-from-trailers\":[\"also\"]}}",
            ))
            .encode(),
        );

        let mut headers = http::HeaderMap::new();
        headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body: Full::new(body.freeze()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Connect,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = stream
            .message()
            .await
            .expect_err("errored END_STREAM must surface as Err");
        assert_eq!(err.code, ErrorCode::PermissionDenied);
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");
        assert_eq!(err.trailers().get("x-from-trailers").unwrap(), "also");

        let again = stream
            .message()
            .await
            .expect_err("terminal error is sticky");
        assert_eq!(
            again.response_headers().get("x-from-headers").unwrap(),
            "yes"
        );
        assert_eq!(again.trailers().get("x-from-trailers").unwrap(), "also");

        // The stored record is the same one `message()` replayed, so the
        // post-hoc accessor cannot disagree with it.
        let stored = stream.error().expect("terminal error stays inspectable");
        assert_eq!(
            stored.response_headers().get("x-from-headers").unwrap(),
            "yes"
        );
        assert_eq!(stored.trailers().get("x-from-trailers").unwrap(), "also");
    }

    /// The same guarantee on the gRPC shape: a `grpc-status` error in the
    /// trailers reaches the caller with the response headers attached, not
    /// just the trailers it was parsed from.
    ///
    /// The error's metadata and the stream's trailers are deliberately
    /// different views of the same frame: the status-bearing keys are
    /// already the error's `code` and `message`, so they stay out of the
    /// metadata while `trailers()` keeps reporting the wire map verbatim.
    #[tokio::test]
    async fn grpc_stream_error_carries_response_metadata() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "7".parse().unwrap()); // PERMISSION_DENIED
        trailers.insert("grpc-message", "nope".parse().unwrap());
        trailers.insert("x-from-trailers", "also".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::trailers(trailers))];

        let mut headers = http::HeaderMap::new();
        headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body: StreamBody::new(futures::stream::iter(frames)),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = stream
            .message()
            .await
            .expect_err("grpc-status 7 must surface as Err");
        assert_eq!(err.code, ErrorCode::PermissionDenied);
        assert_eq!(err.message.as_deref(), Some("nope"));
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");
        assert_eq!(err.trailers().get("x-from-trailers").unwrap(), "also");

        // The status keys stay out of the error metadata — they are the
        // error's own code and message — but remain in the wire trailers.
        for key in [
            &hdr::GRPC_STATUS,
            &hdr::GRPC_MESSAGE,
            &hdr::GRPC_STATUS_DETAILS_BIN,
        ] {
            assert!(
                !err.trailers().contains_key(key),
                "{key} must not be duplicated into the error metadata"
            );
        }
        let wire = stream.trailers().expect("wire trailers stay available");
        assert_eq!(wire.get("grpc-status").unwrap(), "7");
        assert_eq!(wire.get("x-from-trailers").unwrap(), "also");
    }

    /// The corner that makes the filter, not an "already has trailers"
    /// check, the right guard: when the frame carries nothing but status
    /// keys the curated metadata is legitimately empty, and the raw map
    /// must not be substituted for it.
    #[tokio::test]
    async fn grpc_stream_error_metadata_is_empty_when_only_status_arrives() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "7".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::trailers(trailers))];

        let mut headers = http::HeaderMap::new();
        headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body: StreamBody::new(futures::stream::iter(frames)),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = stream
            .message()
            .await
            .expect_err("grpc-status 7 must surface as Err");
        assert!(
            err.trailers().is_empty(),
            "status-only trailers carry no user metadata: {:?}",
            err.trailers()
        );
        // The empty metadata must not read as "nothing was attached": the
        // headers still arrive, which is what distinguishes the filtered
        // map from a record that skipped attachment altogether.
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");
        assert!(
            stream
                .trailers()
                .is_some_and(|t| t.contains_key("grpc-status")),
            "the wire trailers are still reported verbatim"
        );
    }

    /// A Connect unary response whose content-type is not the configured
    /// codec's is rejected without reading the body. The rejection still
    /// carries the headers (and the `trailer-`-prefixed metadata) that
    /// arrived, so a caller can see what the intermediary actually sent.
    #[tokio::test]
    async fn connect_unary_content_type_rejection_carries_response_metadata() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let response = Response::builder()
            .status(http::StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/html")
            .header("x-from-headers", "yes")
            .header("trailer-x-from-trailers", "also")
            .body(Full::new(Bytes::new()))
            .unwrap();

        let config = ClientConfig::new("http://localhost".parse().unwrap());
        let err = parse_connect_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("text/html is not a Connect response");

        assert_eq!(err.code, ErrorCode::Unknown);
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");
        assert_eq!(err.trailers().get("x-from-trailers").unwrap(), "also");
    }

    /// Same contract for gRPC: an error in HTTP/2 trailers is a failed RPC
    /// and must come back as `Err` from `message()` — not the silent
    /// `Ok(None)` that callers mistake for a clean close.
    #[tokio::test]
    async fn grpc_trailer_error_returned_from_message() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let data = Envelope::data(StringValue::from("hello").encode_to_bytes()).encode();
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "11".parse().unwrap()); // OUT_OF_RANGE
        trailers.insert(
            "grpc-message",
            "requested position no longer retained".parse().unwrap(),
        );
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::data(data)), Ok(Frame::trailers(trailers))];
        let body = StreamBody::new(futures::stream::iter(frames));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let msg = stream
            .message()
            .await
            .expect("data envelope should decode")
            .expect("stream should yield the data message first");
        assert_eq!(msg.view().value, "hello");

        let err = stream
            .message()
            .await
            .expect_err("gRPC trailer error must surface as Err, not Ok(None)");
        assert_eq!(err.code, ErrorCode::OutOfRange);
        assert_eq!(
            err.message.as_deref(),
            Some("requested position no longer retained")
        );

        let again = stream
            .message()
            .await
            .expect_err("terminal error is sticky");
        assert_eq!(again.code, ErrorCode::OutOfRange);
        assert!(stream.trailers().is_some());
    }

    /// A gRPC stream ending with `grpc-status: 0` is the one true clean end —
    /// `Ok(None)`, no error. Runs with an unexpired deadline set, so an
    /// implementation that errors eagerly on any deadline would fail here.
    #[tokio::test]
    async fn grpc_ok_trailers_end_as_ok_none() {
        use std::time::Duration;

        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::trailers(trailers))];
        let body = StreamBody::new(futures::stream::iter(frames));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: Some(std::time::Instant::now() + Duration::from_secs(5)),
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        assert!(stream.message().await.unwrap().is_none());
        assert!(stream.error().is_none());
        assert!(stream.trailers().is_some());
    }

    /// A body cut inside an envelope is `internal` even with `grpc-status: 0`.
    #[tokio::test]
    async fn grpc_ok_trailers_after_truncated_frame_is_internal() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        // One complete message, then a cut payload or a cut prefix.
        let complete: &[u8] = &[0, 0, 0, 0, 0];
        for tail in [&[0u8, 0, 0, 0, 10, 1, 2, 3][..], &[0u8, 0, 0][..]] {
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", "0".parse().unwrap());
            let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> = vec![
                Ok(Frame::data(Bytes::from([complete, tail].concat()))),
                Ok(Frame::trailers(trailers)),
            ];
            let body = StreamBody::new(futures::stream::iter(frames));

            let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
                element_memory_limit: None,
                headers: http::HeaderMap::new(),
                body,
                frame: Bytes::new(),
                assembler: EnvelopeAssembler::new(1024),
                encoding: None,
                compression: CompressionRegistry::new(),
                codec_format: CodecFormat::Proto,
                protocol: Protocol::Grpc,
                max_message_size: 1024,
                deadline: None,
                end: None,
                saw_body_data: false,
                _phantom: PhantomData,
            };

            assert!(stream.message().await.unwrap().is_some());
            let err = stream.message().await.expect_err("truncation must fail");
            assert_eq!(err.code, ErrorCode::Internal);
            assert!(stream.trailers().is_some());
        }
    }

    /// gRPC EOF with no trailers at all is a protocol violation — it must
    /// not read as a clean end (it is indistinguishable from a mid-stream
    /// cut; grpc-go errors here too).
    #[tokio::test]
    async fn grpc_eof_without_trailers_errors() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body: Full::new(Bytes::new()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = stream
            .message()
            .await
            .expect_err("EOF without grpc-status must surface as Err");
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(
            err.to_string().contains("grpc-status"),
            "unexpected error: {err}"
        );

        let again = stream
            .message()
            .await
            .expect_err("missing-status error must be sticky");
        assert_eq!(again.code, ErrorCode::Internal);
    }

    /// `grpc-status: 0` in the response HEADERS only certifies a true
    /// Trailers-Only response (empty body). If data flowed afterwards,
    /// the real trailers are still required — a cut after eager headers
    /// must not read as success.
    #[tokio::test]
    async fn grpc_header_status_does_not_excuse_truncation_after_data() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut headers = http::HeaderMap::new();
        headers.insert("grpc-status", "0".parse().unwrap());
        let body = Full::new(Envelope::data(StringValue::from("hello").encode_to_bytes()).encode());
        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let msg = stream
            .message()
            .await
            .expect("data envelope should decode")
            .expect("stream should yield the data message first");
        assert_eq!(msg.view().value, "hello");

        let err = stream
            .message()
            .await
            .expect_err("truncation after data must surface as Err despite header status");
        assert_eq!(err.code, ErrorCode::Internal);
    }

    /// A gRPC Trailers-Only OK response — `grpc-status: 0` in the response
    /// HEADERS, empty body, no HTTP trailers — is how grpc-go ends a
    /// server-stream cleanly with zero messages. It must stay a clean
    /// `Ok(None)`, not a missing-status error.
    #[tokio::test]
    async fn grpc_trailers_only_ok_response_ends_cleanly() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut headers = http::HeaderMap::new();
        headers.insert("grpc-status", "0".parse().unwrap());
        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body: Full::new(Bytes::new()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        assert!(stream.message().await.unwrap().is_none());
        assert!(stream.error().is_none());
        // Stays clean on re-poll, too.
        assert!(stream.message().await.unwrap().is_none());
    }

    /// A Trailers-Only OK reply's header block, less `content-type`, is its
    /// trailers too.
    #[tokio::test]
    async fn grpc_web_trailers_only_ok_surfaces_headers_as_trailers() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut headers = http::HeaderMap::new();
        headers.insert("content-type", "application/grpc-web".parse().unwrap());
        headers.insert("grpc-status", "0".parse().unwrap());
        headers.insert("x-custom-trailer", "bing".parse().unwrap());
        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers,
            body: Full::new(Bytes::new()),
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::GrpcWeb,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        assert!(stream.message().await.unwrap().is_none());
        let trailers = stream
            .trailers()
            .expect("trailers-only headers are trailers");
        assert_eq!(trailers.get("x-custom-trailer").unwrap(), "bing");
        assert!(!trailers.contains_key("content-type"));
        assert_eq!(stream.headers().get("x-custom-trailer").unwrap(), "bing");
    }

    /// A Trailers-Only error keeps its headers and trailers on a bidi call.
    #[tokio::test]
    async fn bidi_trailers_only_error_keeps_headers_and_trailers() {
        use buffa_types::google::protobuf::StringValue;

        let response_task = tokio::spawn(async {
            Ok::<_, ConnectError>(
                Response::builder()
                    .status(http::StatusCode::OK)
                    .header("content-type", "application/grpc-web+proto")
                    .header("grpc-status", "16")
                    .header("grpc-message", "unauthenticated")
                    .header("x-custom-header", "foo")
                    .header("x-custom-trailer", "bing")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
        });
        let mut stream = bidi_stream_with_response_task(response_task, None);
        stream.recv.stream_config.protocol = Protocol::GrpcWeb;

        let err = stream
            .message::<StringValue>()
            .await
            .expect_err("trailers-only error status must surface");
        assert_eq!(err.code, ErrorCode::Unauthenticated);
        assert_eq!(
            stream.headers().unwrap().get("x-custom-header").unwrap(),
            "foo"
        );
        // The header block, less `content-type`.
        let trailers = stream.trailers().unwrap();
        assert_eq!(trailers.get("x-custom-trailer").unwrap(), "bing");
        assert_eq!(trailers.get("grpc-status").unwrap(), "16");
        assert!(!trailers.contains_key("content-type"));
        assert!(stream.headers().unwrap().contains_key("content-type"));
    }

    /// Trailers that arrive without any `grpc-status` are as broken as no
    /// trailers at all — the status is the termination signal, and its
    /// absence must not read as success (grpc-go maps this to an error).
    #[tokio::test]
    async fn grpc_trailers_without_status_errors() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let mut trailers = http::HeaderMap::new();
        trailers.insert("x-meta", "1".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::trailers(trailers))];
        let body = StreamBody::new(futures::stream::iter(frames));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = stream
            .message()
            .await
            .expect_err("trailers without grpc-status must surface as Err");
        // Unknown, not Internal: trailers arrived, just without a status —
        // grpc-go / connect-go / conformance-primary semantics.
        assert_eq!(err.code, ErrorCode::Unknown);
        // The malformed trailers are still inspectable.
        assert!(stream.trailers().is_some());

        let again = stream
            .message()
            .await
            .expect_err("missing-status error must be sticky");
        assert_eq!(again.code, ErrorCode::Unknown);
    }

    /// The whole-call deadline is ABSOLUTE across frame polls: a server
    /// trickling frames forever, each arriving well inside any plausible
    /// per-poll window, is stopped at the deadline. This pins the
    /// equivalence that licenses bounding each frame poll instead of the
    /// whole decode loop — a per-poll *relative* timeout would let every
    /// 40ms frame through and this test would fail (the trickled bytes
    /// eventually complete an envelope and yield `Ok(Some)`).
    #[tokio::test(start_paused = true)]
    async fn deadline_bounds_multi_frame_message() {
        use std::time::Duration;

        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        // One opaque byte every 40ms, forever (bounded at 32 so a
        // regression fails fast instead of hanging) — never enough to
        // matter before a 100ms absolute deadline.
        let frames: std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<Frame<Bytes>, std::convert::Infallible>> + Send>,
        > = Box::pin(futures::stream::unfold(0u32, |n| async move {
            if n >= 32 {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
            Some((
                Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from_static(&[0u8]))),
                n + 1,
            ))
        }));
        let body = StreamBody::new(frames);

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: Some(std::time::Instant::now() + Duration::from_millis(100)),
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let start = tokio::time::Instant::now();
        let err = stream
            .message()
            .await
            .expect_err("absolute deadline must fire mid-trickle");
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
        assert!(
            start.elapsed() >= Duration::from_millis(100),
            "deadline must not fire early (elapsed {:?})",
            start.elapsed()
        );
        assert!(
            start.elapsed() <= Duration::from_millis(150),
            "deadline must be absolute across polls, not per-poll relative (elapsed {:?})",
            start.elapsed()
        );

        let again = stream
            .message()
            .await
            .expect_err("deadline error is sticky");
        assert_eq!(again.code, ErrorCode::DeadlineExceeded);
    }

    /// A present-but-garbage `grpc-status` is a protocol error (`unknown`,
    /// grpc-go parity) — it must not satisfy the status-presence check and
    /// read as a clean end.
    #[tokio::test]
    async fn grpc_malformed_status_errors() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "banana".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::trailers(trailers))];
        let body = StreamBody::new(futures::stream::iter(frames));

        let mut stream: ServerStream<_, StringValueView<'static>> = ServerStream {
            element_memory_limit: None,
            headers: http::HeaderMap::new(),
            body,
            frame: Bytes::new(),
            assembler: EnvelopeAssembler::new(1024),
            encoding: None,
            compression: CompressionRegistry::new(),
            codec_format: CodecFormat::Proto,
            protocol: Protocol::Grpc,
            max_message_size: 1024,
            deadline: None,
            end: None,
            saw_body_data: false,
            _phantom: PhantomData,
        };

        let err = stream
            .message()
            .await
            .expect_err("malformed grpc-status must surface as Err");
        assert_eq!(err.code, ErrorCode::Unknown);
        assert!(
            err.to_string().contains("malformed grpc-status"),
            "unexpected error: {err}"
        );

        let again = stream
            .message()
            .await
            .expect_err("malformed-status error must be sticky");
        assert_eq!(again.code, ErrorCode::Unknown);
    }

    #[cfg(feature = "client")]
    fn plaintext_client_with_https_base() -> (HttpClient, ClientConfig) {
        let client = HttpClient::plaintext();
        let config = ClientConfig::new("https://localhost:8080".parse().unwrap());
        (client, config)
    }

    #[test]
    fn transport_send_error_mapper_preserves_connect_error_in_source_chain() {
        #[derive(Debug)]
        struct WrappedTransportError(ConnectError);

        impl std::fmt::Display for WrappedTransportError {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "wrapped transport failure")
            }
        }

        impl std::error::Error for WrappedTransportError {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        let mapped = map_transport_send_error(
            WrappedTransportError(ConnectError::invalid_argument("bad client config")),
            "request failed",
        );
        assert_eq!(mapped.code, ErrorCode::InvalidArgument);
        assert_eq!(mapped.message.as_deref(), Some("bad client config"));
    }

    #[test]
    fn transport_send_error_mapper_preserves_source_when_no_connect_error_in_chain() {
        #[derive(Debug)]
        struct PlainTransportError;

        impl std::fmt::Display for PlainTransportError {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "connection reset by peer")
            }
        }

        impl std::error::Error for PlainTransportError {}

        let mapped = map_transport_send_error(PlainTransportError, "request failed");
        assert_eq!(mapped.code, ErrorCode::Unavailable);
        let source = std::error::Error::source(&mapped).expect("source must be preserved");
        assert_eq!(source.to_string(), "connection reset by peer");
    }

    /// A response body whose first poll fails with a typed `std::io::Error`,
    /// standing in for the reset a transport reports after the response
    /// headers have arrived.
    struct ResetOnFirstPollBody;

    impl Body for ResetOnFirstPollBody {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, std::io::Error>>> {
            std::task::Poll::Ready(Some(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            ))))
        }
    }

    /// Answers every request with the given status and content type and a
    /// [`ResetOnFirstPollBody`].
    #[derive(Clone)]
    struct ResetBodyTransport {
        status: http::StatusCode,
        content_type: &'static str,
    }

    impl ClientTransport for ResetBodyTransport {
        type ResponseBody = ResetOnFirstPollBody;
        type Error = std::io::Error;

        fn send(
            &self,
            _request: Request<ClientBody>,
        ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
            let status = self.status;
            let content_type = self.content_type;
            Box::pin(async move {
                Ok(Response::builder()
                    .status(status)
                    .header(http::header::CONTENT_TYPE, content_type)
                    .body(ResetOnFirstPollBody)
                    .unwrap())
            })
        }
    }

    /// The typed cause a body-read failure must surface: the same
    /// `io::Error` that `map_transport_send_error` keeps for a send-time
    /// failure, so a caller can downcast to the `ErrorKind` either way.
    fn assert_body_read_error_keeps_io_source(err: &ConnectError) {
        assert_eq!(err.code, ErrorCode::Internal, "{err:?}");
        assert!(
            err.message
                .as_deref()
                .unwrap()
                .contains("connection reset by peer"),
            "message must still carry the cause's text: {err:?}"
        );
        let source = std::error::Error::source(err)
            .unwrap_or_else(|| panic!("body-read failure must retain its cause: {err:?}"));
        let io = source
            .downcast_ref::<std::io::Error>()
            .unwrap_or_else(|| panic!("source must be the transport's io::Error: {source}"));
        assert_eq!(io.kind(), std::io::ErrorKind::ConnectionReset);
    }

    /// A reset while reading a unary response must surface the transport's
    /// typed error as `source()`, matching what `map_transport_send_error`
    /// keeps for a send-time failure — otherwise it is the one transport
    /// fault a caller cannot inspect.
    #[tokio::test]
    async fn call_unary_body_read_failure_keeps_the_io_error_as_source() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let transport = ResetBodyTransport {
            status: http::StatusCode::OK,
            content_type: "application/proto",
        };
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());
        let err = call_unary::<_, StringValue, StringValueView<'static>>(
            &transport,
            &config,
            Spec::client("/test.Service/Unary", StreamType::Unary),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("the body read must fail the call");
        assert_body_read_error_keeps_io_source(&err);
    }

    /// The streaming read path goes through `ServerStream::message` rather
    /// than `collect_body_bounded`, so the source has to be attached there
    /// as well.
    #[tokio::test]
    async fn server_stream_body_read_failure_keeps_the_io_error_as_source() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let transport = ResetBodyTransport {
            status: http::StatusCode::OK,
            content_type: "application/connect+proto",
        };
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());
        let mut stream = call_server_stream::<_, StringValue, StringValueView<'static>>(
            &transport,
            &config,
            Spec::client("/test.Service/ServerStream", StreamType::ServerStream),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect("headers arrive before the body fails");
        let err = stream
            .message::<StringValue>()
            .await
            .expect_err("the first body poll must fail the read");
        assert_body_read_error_keeps_io_source(&err);
    }

    /// The gRPC unary path reads the body in its own loop (it has to find a
    /// `grpc-status` in trailers), so it is a third `classify_body_read_error`
    /// site and must keep the source like the other two.
    #[tokio::test]
    async fn grpc_unary_body_read_failure_keeps_the_io_error_as_source() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let transport = ResetBodyTransport {
            status: http::StatusCode::OK,
            content_type: "application/grpc+proto",
        };
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap())
            .with_protocol(Protocol::Grpc);
        let err = call_unary::<_, StringValue, StringValueView<'static>>(
            &transport,
            &config,
            Spec::client("/test.Service/Unary", StreamType::Unary),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("the body read must fail the call");
        assert_body_read_error_keeps_io_source(&err);
    }

    /// On a non-2xx gRPC response the body is read only to look for a
    /// `grpc-status`, and the HTTP status is what the caller is told about;
    /// a read that dies part-way through must not displace it, so this one
    /// error shape stays source-less by design.
    #[tokio::test]
    async fn grpc_unary_body_read_failure_on_http_error_reports_the_status() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let transport = ResetBodyTransport {
            status: http::StatusCode::SERVICE_UNAVAILABLE,
            content_type: "application/grpc+proto",
        };
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap())
            .with_protocol(Protocol::Grpc);
        let err = call_unary::<_, StringValue, StringValueView<'static>>(
            &transport,
            &config,
            Spec::client("/test.Service/Unary", StreamType::Unary),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("a 503 must fail the call");
        assert_eq!(err.code, ErrorCode::Unavailable, "{err:?}");
        assert!(
            err.message.as_deref().unwrap().contains("503"),
            "the HTTP status must win over the read failure: {err:?}"
        );
        assert!(std::error::Error::source(&err).is_none(), "{err:?}");
    }

    /// The real transport, end to end: a server that sends the response head
    /// and part of a chunked body, then closes the socket. `hyper` reports
    /// that as a body-read error, and the caller must get it back as the
    /// `hyper::Error` itself, not just its text.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_mid_body_close_keeps_the_hyper_error_as_source() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Consume the request head; the body is small enough to have
            // arrived with it.
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\n\
                      content-type: application/proto\r\n\
                      transfer-encoding: chunked\r\n\r\n\
                      5\r\nhello\r\n",
                )
                .await
                .unwrap();
            // Drop without the terminating chunk: an incomplete message.
        });

        let config = ClientConfig::new(format!("http://{addr}").parse().unwrap());
        let err = call_unary::<_, StringValue, StringValueView<'static>>(
            &HttpClient::plaintext(),
            &config,
            Spec::client("/test.Service/Unary", StreamType::Unary),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("a body cut short must fail the call");
        server.await.unwrap();

        assert_eq!(err.code, ErrorCode::Internal, "{err:?}");
        let source = std::error::Error::source(&err)
            .unwrap_or_else(|| panic!("hyper's read error must be retained: {err:?}"));
        assert!(
            source.downcast_ref::<hyper::Error>().is_some(),
            "source must be the transport's hyper::Error, got: {source}"
        );
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn call_unary_preserves_transport_connect_error() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (client, config) = plaintext_client_with_https_base();
        let err = call_unary::<_, StringValue, StringValueView<'static>>(
            &client,
            &config,
            Spec::client("/test.Service/Unary", StreamType::Unary),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("transport config error must surface from unary call");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("with_tls"));
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn call_unary_get_preserves_transport_connect_error() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (client, config) = plaintext_client_with_https_base();
        let err = call_unary_get::<_, StringValue, StringValueView<'static>>(
            &client,
            &config,
            Spec::client("/test.Service/UnaryGet", StreamType::Unary),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("transport config error must surface from unary GET");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("with_tls"));
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn call_server_stream_preserves_transport_connect_error() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (client, config) = plaintext_client_with_https_base();
        let err = call_server_stream::<_, StringValue, StringValueView<'static>>(
            &client,
            &config,
            Spec::client("/test.Service/ServerStream", StreamType::ServerStream),
            StringValue::from("hello"),
            CallOptions::default(),
        )
        .await
        .expect_err("transport config error must surface from server stream");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("with_tls"));
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn call_bidi_stream_preserves_transport_connect_error() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (client, config) = plaintext_client_with_https_base();
        let mut stream = call_bidi_stream::<_, StringValue, StringValueView<'static>>(
            &client,
            &config,
            Spec::client("/test.Service/Bidi", StreamType::BidiStream),
            CallOptions::default(),
        )
        .await
        .expect("constructing bidi stream should succeed until the first receive");
        let err = stream
            .message()
            .await
            .expect_err("transport config error must surface from bidi receive");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("with_tls"));
        assert_eq!(
            stream.error().map(|e| e.code),
            Some(ErrorCode::InvalidArgument)
        );
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn call_client_stream_preserves_transport_connect_error() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (client, config) = plaintext_client_with_https_base();
        let err = call_client_stream::<_, StringValue, StringValueView<'static>>(
            &client,
            &config,
            Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
            futures::stream::iter([StringValue::from("hello")]),
            CallOptions::default(),
        )
        .await
        .expect_err("transport config error must surface from client stream");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("with_tls"));
    }

    // A transport whose `send()` future never resolves. It signals when it is
    // first polled and again when it is dropped, so a test can assert that
    // abandoning `call_client_stream` actually drops the in-flight transport
    // send future rather than leaking it in a detached task.
    #[cfg(feature = "client")]
    #[derive(Clone)]
    struct PendingSendTransport {
        started: std::sync::Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        dropped: std::sync::Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    }

    #[cfg(feature = "client")]
    struct PendingSendFuture {
        // Hold the request (and thus the stream-backed body) without ever
        // reading it, so any request messages stay unread inside the body.
        // Dropping this future drops the request too.
        _request: Request<ClientBody>,
        started: Option<tokio::sync::oneshot::Sender<()>>,
        dropped: Option<tokio::sync::oneshot::Sender<()>>,
    }

    #[cfg(feature = "client")]
    impl std::future::Future for PendingSendFuture {
        type Output = Result<Response<Full<Bytes>>, std::io::Error>;

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            if let Some(tx) = self.started.take() {
                let _ = tx.send(());
            }
            std::task::Poll::Pending
        }
    }

    #[cfg(feature = "client")]
    impl Drop for PendingSendFuture {
        fn drop(&mut self) {
            if let Some(tx) = self.dropped.take() {
                let _ = tx.send(());
            }
        }
    }

    #[cfg(feature = "client")]
    impl ClientTransport for PendingSendTransport {
        type ResponseBody = Full<Bytes>;
        type Error = std::io::Error;

        fn send(
            &self,
            request: Request<ClientBody>,
        ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
            // Single-shot: the streaming call paths invoke `send` exactly once.
            // Panic loudly rather than silently swallow the started/dropped
            // signals if that ever stops holding, which would otherwise hang the
            // test.
            let started = Some(
                self.started
                    .lock()
                    .unwrap()
                    .take()
                    .expect("PendingSendTransport::send called more than once"),
            );
            let dropped = Some(
                self.dropped
                    .lock()
                    .unwrap()
                    .take()
                    .expect("PendingSendTransport::send called more than once"),
            );
            Box::pin(PendingSendFuture {
                _request: request,
                started,
                dropped,
            })
        }
    }

    #[cfg(feature = "client")]
    fn pending_send_transport() -> (
        PendingSendTransport,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let transport = PendingSendTransport {
            started: std::sync::Arc::new(std::sync::Mutex::new(Some(started_tx))),
            dropped: std::sync::Arc::new(std::sync::Mutex::new(Some(dropped_tx))),
        };
        (transport, started_rx, dropped_rx)
    }

    // When the call deadline fires while the transport is still waiting for
    // response headers, the in-flight transport send must be dropped with the
    // call — nothing may keep polling it.
    #[cfg(feature = "client")]
    #[tokio::test(start_paused = true)]
    async fn client_stream_deadline_drops_transport_send() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (transport, started_rx, dropped_rx) = pending_send_transport();
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());

        let mut call = Box::pin(
            call_client_stream::<_, StringValue, StringValueView<'static>>(
                &transport,
                &config,
                Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
                futures::stream::empty::<StringValue>(),
                CallOptions::default().with_timeout(Duration::from_millis(100)),
            ),
        );

        // Drive the call until the transport send future is actually polled, so
        // the drop we assert below is provably the deadline path abandoning an
        // in-flight send rather than an unpolled future.
        tokio::select! {
            res = &mut call => panic!("call resolved before the transport was polled: {res:?}"),
            started = started_rx => started.expect("transport send future was never polled"),
        }

        // Now let the deadline fire.
        let err = call
            .await
            .expect_err("deadline must fire while the transport waits for headers");
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);

        // The transport send future must be dropped now that the caller has
        // stopped waiting.
        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("transport send future was not dropped after the deadline fired")
            .expect("drop signal sender vanished without firing");
    }

    // When the caller drops the `call_client_stream` future (cancellation)
    // while the transport is still waiting for response headers, the in-flight
    // transport send must likewise be dropped. Cancellation is a distinct path
    // from deadline expiry — no deadline machinery fires here, so dropping the
    // call future must stop the in-flight send on its own.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn client_stream_cancellation_drops_transport_send() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (transport, started_rx, dropped_rx) = pending_send_transport();
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());

        let mut call = Box::pin(
            call_client_stream::<_, StringValue, StringValueView<'static>>(
                &transport,
                &config,
                Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
                futures::stream::empty::<StringValue>(),
                CallOptions::default(),
            ),
        );

        // Drive the call until the transport send future is polled, then
        // abandon it. `call` completing here would be a bug (the transport
        // never resolves), so treat that as a failure.
        tokio::select! {
            _ = &mut call => panic!("call completed though the transport never responded"),
            started = started_rx => started.expect("transport send future was never polled"),
        }
        drop(call);

        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("transport send future was not dropped after caller cancellation")
            .expect("drop signal sender vanished without firing");
    }

    // The earlier abandonment tests use an empty request stream. This one
    // abandons the call while the stream-backed request body still holds
    // unsent messages — the transport holds the request but never polls the
    // body. Proves an unfinished upload does not prevent the deadline from
    // dropping the in-flight send.
    #[cfg(feature = "client")]
    #[tokio::test(start_paused = true)]
    async fn client_stream_deadline_drops_send_with_unread_request_body() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let (transport, started_rx, dropped_rx) = pending_send_transport();
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());

        // Plenty of messages the transport will never pull from the body.
        let requests: Vec<StringValue> = (0..256)
            .map(|i| StringValue::from(format!("m{i}")))
            .collect();

        let mut call = Box::pin(
            call_client_stream::<_, StringValue, StringValueView<'static>>(
                &transport,
                &config,
                Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
                stream_iter(requests),
                CallOptions::default().with_timeout(Duration::from_millis(100)),
            ),
        );

        // Drive the call until the transport send future is polled: by now the
        // caller is parked mid-drain on channel backpressure.
        tokio::select! {
            res = &mut call => panic!("call resolved before the transport was polled: {res:?}"),
            started = started_rx => started.expect("transport send future was never polled"),
        }

        let err = call
            .await
            .expect_err("deadline must fire while the upload is unfinished");
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);

        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("transport send future was not dropped despite the unread request body")
            .expect("drop signal sender vanished without firing");
    }

    /// Replies with a fixed 200 response, whatever the request.
    #[cfg(feature = "client")]
    #[derive(Clone)]
    struct FixedResponseTransport {
        content_type: &'static str,
        body: Bytes,
    }

    #[cfg(feature = "client")]
    impl ClientTransport for FixedResponseTransport {
        type ResponseBody = Full<Bytes>;
        type Error = std::io::Error;

        fn send(
            &self,
            _request: Request<ClientBody>,
        ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
            let response = Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, self.content_type)
                .header("x-request-id", "abc123")
                .body(Full::new(self.body.clone()))
                .unwrap();
            Box::pin(async move { Ok(response) })
        }
    }

    /// A DATA envelope carrying a `StringValue("ok")`, then an END_STREAM
    /// envelope with empty (`{}`) trailers — the Connect client-stream
    /// terminus.
    #[cfg(feature = "client")]
    fn well_formed_connect_client_stream_body() -> Bytes {
        use buffa::Message;
        use buffa_types::google::protobuf::StringValue;

        let data =
            crate::envelope::Envelope::data(Bytes::from(StringValue::from("ok").encode_to_vec()))
                .encode();
        let end = crate::envelope::Envelope::end_stream(Bytes::from_static(b"{}")).encode();
        let mut body = BytesMut::new();
        body.extend_from_slice(&data);
        body.extend_from_slice(&end);
        body.freeze()
    }

    // Success path: a well-formed Connect client-streaming response decodes
    // normally through the directly-awaited transport send.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn client_stream_returns_well_formed_response() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let transport = FixedResponseTransport {
            content_type: "application/connect+proto",
            body: well_formed_connect_client_stream_body(),
        };
        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());

        let response = call_client_stream::<_, StringValue, StringValueView<'static>>(
            &transport,
            &config,
            Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
            stream_iter([StringValue::from("req")]),
            CallOptions::default(),
        )
        .await
        .expect("well-formed client-streaming response must decode");
        assert_eq!(response.view().value, "ok");
    }

    /// The Connect client-streaming path is gated on content-type like the
    /// other Connect shapes (#275): a 200 whose body happens to frame as
    /// Connect is still refused when its content-type says the peer is not
    /// speaking Connect, and the rejection carries the response headers.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn client_stream_rejects_non_connect_content_type() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());
        for (content_type, expected_code) in [
            ("text/html", ErrorCode::Unknown),
            ("application/grpc+proto", ErrorCode::Unknown),
            ("application/connect+json", ErrorCode::Internal),
        ] {
            let transport = FixedResponseTransport {
                content_type,
                body: well_formed_connect_client_stream_body(),
            };
            let err = call_client_stream::<_, StringValue, StringValueView<'static>>(
                &transport,
                &config,
                Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
                stream_iter([StringValue::from("req")]),
                CallOptions::default(),
            )
            .await
            .expect_err("a non-Connect content-type must be refused before the body is read");

            assert_eq!(err.code, expected_code, "content-type {content_type}");
            let expected_message = format!(
                "unexpected content-type: {content_type} (expected application/connect+proto)"
            );
            assert_eq!(err.message.as_deref(), Some(expected_message.as_str()));
            assert_eq!(err.response_headers()["x-request-id"], "abc123");
        }
    }

    // A transport send failure surfaces through the
    // `map_transport_send_error(e, "request failed")` branch.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn client_stream_transport_send_error_still_surfaces() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        #[derive(Clone)]
        struct FailingTransport;

        impl ClientTransport for FailingTransport {
            type ResponseBody = Full<Bytes>;
            type Error = std::io::Error;

            fn send(
                &self,
                _request: Request<ClientBody>,
            ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
                Box::pin(async { Err(std::io::Error::other("boom")) })
            }
        }

        let config = ClientConfig::new("http://localhost:8080".parse().unwrap());
        let err = call_client_stream::<_, StringValue, StringValueView<'static>>(
            &FailingTransport,
            &config,
            Spec::client("/test.Service/ClientStream", StreamType::ClientStream),
            stream_iter([StringValue::from("req")]),
            CallOptions::default(),
        )
        .await
        .expect_err("transport send failure must surface");
        assert_eq!(err.code, ErrorCode::Unavailable);
        let message = err.message.as_deref().unwrap_or_default();
        assert!(message.contains("request failed"), "unexpected: {message}");
        assert!(message.contains("boom"), "unexpected: {message}");
    }

    #[cfg(feature = "client")]
    #[tokio::test]
    async fn http_client_plaintext_rejects_https() {
        let client = HttpClient::plaintext();
        let req = Request::builder()
            .uri("https://localhost:8080/foo")
            .body(full_body(Bytes::new()))
            .unwrap();
        let err = client.send(req).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("with_tls"));
    }

    #[cfg(all(feature = "client", feature = "client-tls"))]
    #[tokio::test]
    async fn http_client_with_tls_rejects_http() {
        let tls_config = std::sync::Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
        );
        let client = HttpClient::with_tls(tls_config);
        let req = Request::builder()
            .uri("http://localhost:8080/foo")
            .body(full_body(Bytes::new()))
            .unwrap();
        let err = client.send(req).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap().contains("plaintext"));
    }

    #[cfg(all(feature = "client", feature = "client-tls"))]
    #[test]
    fn http_client_with_tls_construction() {
        // Just verify construction with a minimal config doesn't panic.
        // Full TLS round-trip is in tests/streaming integration tests.
        let tls_config = std::sync::Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
        );
        let _client = HttpClient::with_tls(tls_config);
    }

    // ========================================================================
    // format_timeout tests
    // ========================================================================

    #[test]
    fn test_format_timeout_connect() {
        assert_eq!(
            format_timeout(Duration::from_millis(5000), Protocol::Connect),
            "5000"
        );
        assert_eq!(
            format_timeout(Duration::from_secs(0), Protocol::Connect),
            "0"
        );
    }

    #[test]
    fn test_format_timeout_connect_caps_at_10_digits() {
        // At the spec boundary (10 digits, ≈ 115 days).
        assert_eq!(
            format_timeout(Duration::from_millis(9_999_999_999), Protocol::Connect),
            "9999999999"
        );
        // Over the boundary → clamp at spec max. Without this, a large
        // Duration (e.g. from a test harness) produces an 11+ digit header
        // that both our own server and connect-go reject as malformed,
        // silently dropping the timeout.
        assert_eq!(
            format_timeout(Duration::from_secs(365 * 86400), Protocol::Connect),
            "9999999999"
        );
        assert_eq!(
            format_timeout(Duration::MAX, Protocol::Connect),
            "9999999999"
        );
    }

    #[test]
    fn connect_huge_timeout_clamps_before_deadline() {
        let encoded = encoded_timeout(Duration::MAX, Protocol::Connect);
        assert_eq!(encoded.header_value(), "9999999999");
        assert_eq!(
            encoded.duration(),
            Duration::from_millis(CONNECT_TIMEOUT_MAX_MILLIS)
        );
        assert!(client_deadline(Some(Duration::MAX), Protocol::Connect).is_some());
    }

    #[test]
    fn test_format_timeout_grpc_seconds() {
        assert_eq!(
            format_timeout(Duration::from_secs(30), Protocol::Grpc),
            "30S"
        );
    }

    #[test]
    fn test_format_timeout_grpc_milliseconds() {
        assert_eq!(
            format_timeout(Duration::from_millis(500), Protocol::Grpc),
            "500m"
        );
    }

    #[test]
    fn test_format_timeout_grpc_microseconds() {
        assert_eq!(
            format_timeout(Duration::from_micros(100), Protocol::Grpc),
            "100u"
        );
    }

    #[test]
    fn test_format_timeout_grpc_nanoseconds() {
        assert_eq!(
            format_timeout(Duration::from_nanos(999), Protocol::Grpc),
            "999n"
        );
    }

    #[test]
    fn test_format_timeout_grpc_zero() {
        assert_eq!(format_timeout(Duration::from_secs(0), Protocol::Grpc), "0n");
    }

    #[test]
    fn test_format_timeout_grpc_8_digit_limit() {
        // 99999999 seconds fits in 8 digits
        assert_eq!(
            format_timeout(Duration::from_secs(99_999_999), Protocol::Grpc),
            "99999999S"
        );
        // 100000000 seconds exceeds 8 digits — truncated to seconds
        assert_eq!(
            format_timeout(Duration::from_secs(100_000_000), Protocol::Grpc),
            "99999999S"
        );
    }

    #[test]
    fn grpc_huge_timeout_clamps_before_deadline() {
        let encoded = encoded_timeout(Duration::MAX, Protocol::Grpc);
        assert_eq!(encoded.header_value(), "99999999S");
        assert_eq!(
            encoded.duration(),
            Duration::from_secs(GRPC_TIMEOUT_MAX_SECONDS)
        );
        assert!(client_deadline(Some(Duration::MAX), Protocol::Grpc).is_some());
    }

    #[test]
    fn test_format_timeout_grpc_web_same_as_grpc() {
        assert_eq!(
            format_timeout(Duration::from_millis(500), Protocol::GrpcWeb),
            "500m"
        );
    }

    #[test]
    fn test_format_timeout_grpc_subsecond_nanosecond_residue() {
        // Instant arithmetic naturally produces sub-microsecond residue.
        // 100ms + 1ns must NOT truncate to "0S" (secs=0) — that would
        // tell the server the deadline already expired.
        assert_eq!(
            format_timeout(Duration::from_nanos(100_000_001), Protocol::Grpc),
            "100000u" // 100ms, 1ns truncated
        );
        let encoded = encoded_timeout(Duration::from_nanos(100_000_001), Protocol::Grpc);
        assert_eq!(encoded.duration(), Duration::from_micros(100_000));
        // Boundary: exactly 1ns over the 8-digit nano limit.
        assert_eq!(
            format_timeout(Duration::from_nanos(100_000_000), Protocol::Grpc),
            "100m" // exact millisecond, no-loss branch
        );
        // Longer duration with ns residue falls back to millis.
        assert_eq!(
            format_timeout(Duration::from_nanos(200_000_000_001), Protocol::Grpc),
            "200000m" // 200s, 1ns truncated; micros=200M would overflow 8 digits
        );
    }

    // ========================================================================
    // grpc_percent_decode tests
    // ========================================================================

    #[test]
    fn test_grpc_percent_decode_passthrough() {
        assert_eq!(grpc_percent_decode("hello world"), "hello world");
    }

    #[test]
    fn test_grpc_percent_decode_percent() {
        assert_eq!(grpc_percent_decode("100%25"), "100%");
    }

    #[test]
    fn test_grpc_percent_decode_newlines() {
        assert_eq!(grpc_percent_decode("a%0Ab"), "a\nb");
        assert_eq!(grpc_percent_decode("a%0D%0Ab"), "a\r\nb");
    }

    #[test]
    fn test_grpc_percent_decode_utf8_multibyte() {
        // café encoded as percent-encoded UTF-8 bytes
        assert_eq!(grpc_percent_decode("caf%C3%A9"), "café");
        // Unicode BMP: ☺ = U+263A = E2 98 BA
        assert_eq!(grpc_percent_decode("%E2%98%BA"), "☺");
        // Non-BMP: 😈 = U+1F608 = F0 9F 98 88
        assert_eq!(grpc_percent_decode("%F0%9F%98%88"), "😈");
    }

    #[test]
    fn test_grpc_percent_decode_partial_percent() {
        // Incomplete percent sequences are passed through
        assert_eq!(grpc_percent_decode("100%"), "100%");
        assert_eq!(grpc_percent_decode("a%2"), "a%2");
    }

    #[test]
    fn test_grpc_percent_decode_invalid_hex() {
        assert_eq!(grpc_percent_decode("a%ZZb"), "a%ZZb");
    }

    // ========================================================================
    // parse_grpc_error_from_trailers tests
    // ========================================================================

    #[test]
    fn test_parse_grpc_error_ok_returns_none() {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        assert!(parse_grpc_error_from_trailers(&trailers).is_none());
    }

    #[test]
    fn test_parse_grpc_error_missing_status_returns_none() {
        let trailers = http::HeaderMap::new();
        assert!(parse_grpc_error_from_trailers(&trailers).is_none());
    }

    #[test]
    fn test_parse_grpc_error_with_code_and_message() {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("5"));
        trailers.insert(
            "grpc-message",
            http::HeaderValue::from_static("not%20found"),
        );
        let err = parse_grpc_error_from_trailers(&trailers).unwrap();
        assert_eq!(err.code, ErrorCode::NotFound);
        assert_eq!(err.message.as_deref(), Some("not found"));
    }

    #[test]
    fn test_parse_grpc_error_unknown_code() {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("99"));
        let err = parse_grpc_error_from_trailers(&trailers).unwrap();
        assert_eq!(err.code, ErrorCode::Unknown);
    }

    #[test]
    fn test_parse_grpc_error_custom_trailers() {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("13"));
        trailers.insert("x-custom", http::HeaderValue::from_static("value"));
        let err = parse_grpc_error_from_trailers(&trailers).unwrap();
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.trailers().get("x-custom").unwrap().to_str().unwrap(),
            "value"
        );
    }

    // grpc_status encode/decode tests are in the grpc_status module

    // ========================================================================
    // parse_grpc_web_trailer_frame_with_compression tests
    // ========================================================================

    #[test]
    fn test_parse_grpc_web_trailer_uncompressed() {
        let payload = b"grpc-status: 0\r\n";
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0x80);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);

        let headers = parse_grpc_web_trailer_frame_with_compression(&frame, None).unwrap();
        assert_eq!(headers.get("grpc-status").unwrap().to_str().unwrap(), "0");
    }

    #[test]
    fn test_parse_grpc_web_trailer_with_error() {
        let payload = b"grpc-status: 13\r\ngrpc-message: internal error\r\n";
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0x80);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);

        let headers = parse_grpc_web_trailer_frame_with_compression(&frame, None).unwrap();
        assert_eq!(headers.get("grpc-status").unwrap().to_str().unwrap(), "13");
        assert_eq!(
            headers.get("grpc-message").unwrap().to_str().unwrap(),
            "internal error"
        );
    }

    #[test]
    fn test_parse_grpc_web_trailer_truncated() {
        // Less than 5 bytes
        assert!(parse_grpc_web_trailer_frame_with_compression(&[0x80, 0, 0], None).is_none());
    }

    #[test]
    fn test_parse_grpc_web_trailer_not_trailer() {
        // Flag byte 0x00 — not a trailer
        let frame = [0x00, 0, 0, 0, 5, b'h', b'e', b'l', b'l', b'o'];
        assert!(parse_grpc_web_trailer_frame_with_compression(&frame, None).is_none());
    }

    #[test]
    fn test_parse_grpc_web_trailer_compressed_no_registry() {
        // Flag 0x81 (compressed trailer) but no compression registry
        let payload = b"grpc-status: 0\r\n";
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0x81);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        // Without compression registry, should return None
        assert!(parse_grpc_web_trailer_frame_with_compression(&frame, None).is_none());
    }

    #[test]
    fn test_parse_grpc_web_trailer_floods_do_not_panic() {
        // A hostile server can pack far more distinct trailer names than
        // `HeaderMap` can hold (`MAX_SIZE = 1 << 15 = 32_768`) into a payload
        // that stays under the 1 MiB byte cap. Each `hN:` line is short, so
        // 40_000 distinct names is only ~300 KiB. The parser must not panic.
        let mut payload = String::new();
        for i in 0..40_000u32 {
            payload.push_str(&format!("h{i}:\n"));
        }
        let payload = payload.into_bytes();
        assert!(
            payload.len() < 1024 * 1024,
            "payload must stay under byte cap"
        );

        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0x80);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);

        // Before the fix this panicked with "size overflows MAX_SIZE".
        let headers = parse_grpc_web_trailer_frame_with_compression(&frame, None)
            .expect("flood frame is well-formed and should parse");
        // The map fills up to the type's hard ceiling and stops: it accepts
        // entries (the loop didn't drop everything) but never exceeds the cap.
        assert!(headers.keys_len() > 0, "early trailers should be retained");
        assert!(headers.keys_len() <= 1 << 15);
    }

    #[test]
    fn test_append_metadata_capped_copies_entries() {
        let mut metadata = HashMap::new();
        metadata.insert("grpc-status".to_string(), vec!["0".to_string()]);
        metadata.insert(
            "x-custom".to_string(),
            vec!["a".to_string(), "b".to_string()],
        );
        let mut trailers = http::HeaderMap::new();
        append_metadata_capped(&mut trailers, metadata);
        assert_eq!(trailers.get("grpc-status").unwrap(), "0");
        assert_eq!(trailers.get_all("x-custom").iter().count(), 2);
    }

    #[test]
    fn test_append_metadata_capped_does_not_panic_on_flood() {
        // A Connect end-stream `metadata` map is deserialized from server JSON,
        // so its key count is attacker-controlled. Feeding more distinct keys
        // than the `HeaderMap` ceiling (`MAX_SIZE = 1 << 15`) must cap rather
        // than panic with "size overflows MAX_SIZE".
        let mut metadata = HashMap::new();
        for i in 0..40_000u32 {
            metadata.insert(format!("h{i}"), vec![String::new()]);
        }
        let mut trailers = http::HeaderMap::new();
        append_metadata_capped(&mut trailers, metadata);
        assert!(trailers.keys_len() > 0, "early entries should be retained");
        assert!(trailers.keys_len() <= 1 << 15);
    }

    #[test]
    fn test_parse_grpc_web_trailer_newline_only() {
        // Some implementations use \n instead of \r\n
        let payload = b"grpc-status: 0\n";
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0x80);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);

        let headers = parse_grpc_web_trailer_frame_with_compression(&frame, None).unwrap();
        assert_eq!(headers.get("grpc-status").unwrap().to_str().unwrap(), "0");
    }

    #[tokio::test]
    async fn grpc_unary_rejects_second_message_before_decompression() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut body = BytesMut::new();
        body.extend_from_slice(&Envelope::data(Bytes::new()).encode());
        body.extend_from_slice(&Envelope::compressed(Bytes::from_static(b"not-gzip")).encode());

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc+proto")
            .body(Full::new(body.freeze()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);
        assert_eq!(
            err.message.as_deref(),
            Some("received multiple response messages where exactly one was expected")
        );
    }

    #[tokio::test]
    async fn grpc_web_unary_stops_reading_after_trailer_frame() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let mut body = BytesMut::new();
        body.extend_from_slice(&Envelope::data(Bytes::from_static(b"\x0a\x02hi")).encode());
        let trailer_payload = b"grpc-status: 0\r\n";
        body.extend_from_slice(&[0x80]);
        body.extend_from_slice(&(trailer_payload.len() as u32).to_be_bytes());
        body.extend_from_slice(trailer_payload);

        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tx.send(Ok(body.freeze())).await.unwrap();
        tx.send(Ok(Bytes::from_static(b"server is still writing")))
            .await
            .unwrap();

        // Keep the sender alive: a complete trailers frame must finish the
        // response without waiting for EOF or consuming the queued bytes.
        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc-web+proto")
            .body(ChannelBody { rx })
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);

        let response = tokio::time::timeout(
            Duration::from_secs(1),
            parse_grpc_unary_response::<_, StringValueView<'static>>(
                response,
                &config,
                &CallOptions::default(),
                None,
            ),
        )
        .await
        .expect("parser should stop after the gRPC-Web trailer frame")
        .unwrap();
        assert_eq!(
            response.trailers().get("grpc-status").unwrap(),
            http::HeaderValue::from_static("0")
        );
    }

    #[tokio::test]
    async fn grpc_unary_trailers_only_status_wins_over_http_status() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // A proxy pairs a non-200 status with a trailers-only gRPC error in the
        // initial headers. The gRPC code is the one reported, which for this
        // pairing is not the code the HTTP status maps to (500 is `unknown`).
        let response = Response::builder()
            .status(http::StatusCode::INTERNAL_SERVER_ERROR)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "3")
            .header("grpc-message", "malformed request")
            .header("x-request-id", "abc123")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a trailers-only gRPC error must surface as an error");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert_eq!(err.message.as_deref(), Some("malformed request"));
        assert_eq!(
            err.response_headers().get("x-request-id").unwrap(),
            "abc123"
        );
        // Response headers are not trailing metadata, so nothing from the
        // header block may surface through `trailers()`.
        assert!(
            err.trailers().is_empty(),
            "initial headers must not be reported as trailers: {:?}",
            err.trailers()
        );
    }

    #[tokio::test]
    async fn grpc_unary_html_error_page_reports_http_status_with_detail() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // The commonest real failure: an nginx or load-balancer error page. The
        // HTTP status is what says the request may be retried, so it is the
        // code reported, with the content-type rejection kept as detail.
        let response = Response::builder()
            .status(http::StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "text/html")
            .header("x-request-id", "abc123")
            .body(Full::new(Bytes::from_static(
                b"<html><body>502 Bad Gateway</body></html>",
            )))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("an HTML error page is an error");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "HTTP error 502: unexpected content-type: text/html (expected application/grpc+proto)"
            )
        );
        assert_eq!(
            err.response_headers().get("x-request-id").unwrap(),
            "abc123"
        );
    }

    #[tokio::test]
    async fn grpc_unary_error_page_without_content_type_reports_http_status() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // No content-type at all is equally not a gRPC reply, and the body must
        // not be parsed for a status it cannot contain.
        let response = Response::builder()
            .status(http::StatusCode::BAD_GATEWAY)
            .body(Full::new(Bytes::from_static(
                b"<html><body>502 Bad Gateway</body></html>",
            )))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("an error page without a content-type is an error");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(err.message.as_deref(), Some("HTTP error 502"));
    }

    #[tokio::test]
    async fn grpc_unary_undecodable_body_keeps_response_headers() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // An error page served under a gRPC content-type: the first bytes read
        // as an oversized length prefix, so the framing error is what surfaces.
        // The proxy's headers have to survive it.
        let response = Response::builder()
            .status(http::StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("x-request-id", "abc123")
            .body(Full::new(Bytes::from_static(
                b"<html><body>502 Bad Gateway</body></html>",
            )))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("an undecodable body is an error");
        // The same 502 as the `text/html` case, differing only in the
        // content-type the proxy kept, so it has to reach the same verdict.
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert!(
            err.message
                .as_deref()
                .is_some_and(|m| m.starts_with("HTTP error 502: envelope decode failed")),
            "unexpected message: {:?}",
            err.message
        );
        assert_eq!(
            err.response_headers().get("x-request-id").unwrap(),
            "abc123"
        );
    }

    #[tokio::test]
    async fn grpc_unary_trailers_only_without_content_type_keeps_grpc_status() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // A proxy that omits `content-type` from its local reply but still
        // sends a gRPC status is speaking gRPC well enough for that status to
        // be the answer; an absent content-type is not evidence otherwise.
        let response = Response::builder()
            .status(http::StatusCode::SERVICE_UNAVAILABLE)
            .header("grpc-status", "14")
            .header("grpc-message", "upstream connect error")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a trailers-only gRPC error must surface as an error");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(err.message.as_deref(), Some("upstream connect error"));
    }

    #[tokio::test]
    async fn grpc_unary_ignores_header_status_when_body_present() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        // Conformance `trailers-only/ignore-header-if-body-present`: a status
        // in the initial headers is only the status of a trailers-only
        // response. With a message in the body and no trailers, the status is
        // missing, not `9`.
        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "9")
            .body(Full::new(
                Envelope::data(StringValue::from("hi").encode_to_bytes()).encode(),
            ))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a response with body data and no trailers has no status");
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.message.as_deref(),
            Some("gRPC response missing grpc-status trailer")
        );
    }

    #[tokio::test]
    async fn grpc_unary_ignores_header_status_when_trailer_present() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        use http_body::Frame;
        use http_body_util::StreamBody;

        // Conformance `trailers-only/ignore-header-if-trailer-present`: the
        // HTTP/2 trailer wins over the header.
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "9".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> = vec![
            Ok(Frame::data(
                Envelope::data(StringValue::from("hi").encode_to_bytes()).encode(),
            )),
            Ok(Frame::trailers(trailers)),
        ];

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "8")
            .body(StreamBody::new(futures::stream::iter(frames)))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("the trailer status must be reported");
        assert_eq!(err.code, ErrorCode::FailedPrecondition);
    }

    #[tokio::test]
    async fn grpc_web_unary_ignores_header_status_when_body_present() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        // Conformance `trailers-only/ignore-header-if-body-present` for
        // gRPC-Web: the trailer frame in the body wins over the header.
        let mut body = BytesMut::new();
        body.extend_from_slice(&Envelope::data(StringValue::from("hi").encode_to_bytes()).encode());
        let trailer_payload = b"grpc-status: 9\r\n";
        body.extend_from_slice(&[0x80]);
        body.extend_from_slice(&(trailer_payload.len() as u32).to_be_bytes());
        body.extend_from_slice(trailer_payload);

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc-web")
            .header("grpc-status", "8")
            .body(Full::new(body.freeze()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("the trailer-frame status must be reported");
        assert_eq!(err.code, ErrorCode::FailedPrecondition);
    }

    #[tokio::test]
    async fn grpc_unary_non_200_with_body_reports_http_status() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        use http_body::Frame;
        use http_body_util::StreamBody;

        // A body means the header status does not apply, and a non-200 is an
        // error however successful the trailers claim the call was.
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> = vec![
            Ok(Frame::data(
                Envelope::data(StringValue::from("hi").encode_to_bytes()).encode(),
            )),
            Ok(Frame::trailers(trailers)),
        ];

        let response = Response::builder()
            .status(http::StatusCode::INTERNAL_SERVER_ERROR)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "3")
            .body(StreamBody::new(futures::stream::iter(frames)))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a non-200 response is an error");
        assert_eq!(err.code, ErrorCode::Unknown);
        assert_eq!(err.message.as_deref(), Some("HTTP error 500"));
    }

    #[tokio::test]
    async fn grpc_web_unary_trailers_only_status_wins_over_http_status() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // The header check is protocol-agnostic, so gRPC-Web reads a
        // trailers-only error the same way plain gRPC does.
        let response = Response::builder()
            .status(http::StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/grpc-web")
            .header("grpc-status", "14")
            .header("grpc-message", "upstream connect error")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a trailers-only gRPC-Web error must surface as an error");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(err.message.as_deref(), Some("upstream connect error"));
    }

    #[tokio::test]
    async fn grpc_unary_malformed_grpc_status_on_non_200_is_unknown() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // A present-but-unparseable status must not read as the HTTP status
        // either: it is a protocol error in its own right.
        let response = Response::builder()
            .status(http::StatusCode::INTERNAL_SERVER_ERROR)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "banana")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a malformed gRPC status must not read as success");
        assert_eq!(err.code, ErrorCode::Unknown);
        assert_eq!(
            err.message.as_deref(),
            Some("protocol error: malformed grpc-status: \"banana\"")
        );
    }

    #[tokio::test]
    async fn grpc_unary_non_200_without_grpc_status_uses_http_status() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let response = Response::builder()
            .status(http::StatusCode::SERVICE_UNAVAILABLE)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a non-200 response without a gRPC status is an error");
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert_eq!(err.message.as_deref(), Some("HTTP error 503"));
    }

    #[tokio::test]
    async fn grpc_unary_rejects_trailer_flag_in_body() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use http_body::Frame;
        use http_body_util::StreamBody;

        // 0x80 is the gRPC-Web trailer marker and is not a gRPC envelope flag.
        // Honouring it here would replace the HTTP/2 trailers with whatever the
        // body claims.
        let trailer_payload = b"grpc-status: 5\r\n";
        let mut body = BytesMut::new();
        body.extend_from_slice(&[0x80]);
        body.extend_from_slice(&(trailer_payload.len() as u32).to_be_bytes());
        body.extend_from_slice(trailer_payload);

        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> = vec![
            Ok(Frame::data(body.freeze())),
            Ok(Frame::trailers(trailers)),
        ];

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc+proto")
            .body(StreamBody::new(futures::stream::iter(frames)))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("the trailer flag must be rejected on plain gRPC");
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "invalid gRPC response framing: envelope flag 0x80 (gRPC-Web trailer marker) is not valid on a plain gRPC response"
            )
        );
    }

    #[tokio::test]
    async fn grpc_unary_framing_error_names_the_offending_flag_byte() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        // Any byte with the high bit set takes the trailer branch, so the
        // error has to report the byte received rather than a bare 0x80.
        let mut body = BytesMut::new();
        body.extend_from_slice(&[0xC1]);
        body.extend_from_slice(&0u32.to_be_bytes());

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc+proto")
            .body(Full::new(body.freeze()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("a high-bit flag byte must be rejected on plain gRPC");
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "invalid gRPC response framing: envelope flag 0xc1 (gRPC-Web trailer marker) is not valid on a plain gRPC response"
            )
        );
    }

    #[tokio::test]
    async fn grpc_web_unary_parses_trailer_frame_after_message() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;

        let mut body = BytesMut::new();
        body.extend_from_slice(&Envelope::data(StringValue::from("hi").encode_to_bytes()).encode());
        let trailer_payload = b"grpc-status: 0\r\nx-trailer: v\r\n";
        body.extend_from_slice(&[0x80]);
        body.extend_from_slice(&(trailer_payload.len() as u32).to_be_bytes());
        body.extend_from_slice(trailer_payload);

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc-web+proto")
            .body(Full::new(body.freeze()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);

        let response = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect("gRPC-Web trailer frames must still be parsed");
        assert_eq!(response.view().value, "hi");
        assert_eq!(response.trailers().get("x-trailer").unwrap(), "v");
    }

    #[tokio::test]
    async fn grpc_unary_accepts_bare_application_grpc_with_parameters() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        use http_body::Frame;
        use http_body_util::StreamBody;

        let data = Envelope::data(StringValue::from("hi").encode_to_bytes()).encode();
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
            vec![Ok(Frame::data(data)), Ok(Frame::trailers(trailers))];

        let response = Response::builder()
            .header(
                http::header::CONTENT_TYPE,
                "application/grpc; charset=utf-8",
            )
            .body(StreamBody::new(futures::stream::iter(frames)))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let response = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect("bare application/grpc must be accepted as proto");
        assert_eq!(response.view().value, "hi");
        assert_eq!(response.trailers().get("grpc-status").unwrap(), "0");
    }

    #[tokio::test]
    async fn grpc_unary_rejects_grpc_web_content_type() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc-web+proto")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("gRPC client must reject gRPC-Web content type");
        // Cross-family mismatches are `unknown` (not a gRPC response at all),
        // matching connect-go; only same-family codec mismatches are
        // `internal`.
        assert_eq!(err.code, ErrorCode::Unknown);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "unexpected content-type: application/grpc-web+proto (expected application/grpc+proto)"
            )
        );
    }

    #[tokio::test]
    async fn grpc_unary_rejects_mismatched_codec_content_type() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let response = Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc+json")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err = parse_grpc_unary_response::<_, StringValueView<'static>>(
            response,
            &config,
            &CallOptions::default(),
            None,
        )
        .await
        .expect_err("gRPC client must reject mismatched response codec");
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "unexpected content-type: application/grpc+json (expected application/grpc+proto)"
            )
        );
    }

    #[test]
    fn grpc_response_content_type_rejects_non_grpc_as_unknown() {
        let mut headers = http::HeaderMap::new();
        headers.insert(http::header::CONTENT_TYPE, "text/html".parse().unwrap());
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);

        let err =
            validate_grpc_response_content_type(&headers, config.protocol, config.codec_format)
                .expect_err("non-gRPC content type must be rejected");
        assert_eq!(err.code, ErrorCode::Unknown);
        assert_eq!(
            err.message.as_deref(),
            Some("unexpected content-type: text/html (expected application/grpc+proto)")
        );
        assert!(
            err.response_headers()
                .contains_key(http::header::CONTENT_TYPE)
        );
    }

    #[test]
    fn grpc_response_content_type_accepts_missing_header() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);
        validate_grpc_response_content_type(
            &http::HeaderMap::new(),
            config.protocol,
            config.codec_format,
        )
        .expect("missing content-type must remain accepted");
    }

    #[test]
    fn grpc_response_content_type_accepts_bare_for_json_codec() {
        // Proxies that synthesize trailers-only error replies (e.g. Envoy)
        // send bare `application/grpc` regardless of the request subtype, so
        // the bare type is accepted for every codec (connect-go accepts it
        // only for proto).
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            "application/grpc".parse().unwrap(),
        );
        let config = ClientConfig::new("http://localhost".parse().unwrap())
            .with_protocol(Protocol::Grpc)
            .with_codec_format(CodecFormat::Json);
        validate_grpc_response_content_type(&headers, config.protocol, config.codec_format)
            .expect("bare application/grpc must be accepted for a json-codec client");
    }

    #[test]
    fn grpc_web_response_content_type_accepts_bare() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            "application/grpc-web".parse().unwrap(),
        );
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);
        validate_grpc_response_content_type(&headers, config.protocol, config.codec_format)
            .expect("bare application/grpc-web must be accepted as proto");
    }

    #[test]
    fn grpc_web_response_content_type_rejects_grpc_as_unknown() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            "application/grpc+proto".parse().unwrap(),
        );
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);

        let err =
            validate_grpc_response_content_type(&headers, config.protocol, config.codec_format)
                .expect_err("gRPC-Web client must reject plain gRPC content type");
        assert_eq!(err.code, ErrorCode::Unknown);
        assert_eq!(
            err.message.as_deref(),
            Some(
                "unexpected content-type: application/grpc+proto (expected application/grpc-web+proto)"
            )
        );
    }

    // ========================================================================
    // Content type helper tests
    // ========================================================================

    #[test]
    fn test_unary_request_content_type_connect() {
        let config = ClientConfig::new("http://localhost".parse().unwrap());
        assert_eq!(unary_request_content_type(&config), "application/proto");

        let config = config.with_codec_format(CodecFormat::Json);
        assert_eq!(unary_request_content_type(&config), "application/json");
    }

    /// The knob has to be load-bearing in both directions: the same bytes
    /// rejected under the default budget and accepted once it is raised.
    /// A one-sided assertion would pass even if the limit were never read.
    #[test]
    fn response_element_memory_limit_is_load_bearing() {
        use buffa_types::google::protobuf::__buffa::view::{ListValueView, ValueView};
        use buffa_types::google::protobuf::{ListValue, Value};

        // Element footprint is charged, not contents, so this is small on
        // the wire and large decoded. Sized from the view type, since that
        // is what `decode_response_view` materialises.
        let n = crate::test_budget::elements_over_default_budget::<ValueView<'_>>();
        let list = ListValue {
            values: (0..n).map(|_| Value::default()).collect(),
            ..Default::default()
        };
        let encoded = Bytes::from(buffa::Message::encode_to_vec(&list));

        let defaults = CallOptions::default();
        let err = decode_response_view::<ListValueView<'static>>(
            encoded.clone(),
            CodecFormat::Proto,
            &defaults.decode_options(),
        )
        .unwrap_err();
        // Assert the SETTER names: an earlier version of this hint cited the
        // getters, which do not raise anything.
        let message = err.message.as_deref().unwrap_or_default();
        assert!(
            message.contains("CallOptions::with_element_memory_limit")
                && message.contains("ClientConfig::with_default_element_memory_limit"),
            "an over-budget response must name the setters that fix it, got {message:?}"
        );

        let raised = CallOptions::default().with_element_memory_limit(usize::MAX);
        let view = decode_response_view::<ListValueView<'static>>(
            encoded,
            CodecFormat::Proto,
            &raised.decode_options(),
        )
        .expect("raising the budget must admit the same bytes");
        assert_eq!(view.reborrow().values.len(), n);
    }

    /// A response that is merely malformed must not point at a limit — that
    /// would send someone chasing a setting that cannot help.
    #[test]
    fn a_malformed_response_does_not_name_a_limit() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;

        let err = decode_response_view::<StringValueView<'static>>(
            Bytes::from_static(&[0xFF, 0xFF, 0xFF]),
            CodecFormat::Proto,
            &CallOptions::default().decode_options(),
        )
        .unwrap_err();
        assert!(
            !err.message
                .as_deref()
                .unwrap_or_default()
                .contains("element_memory_limit"),
            "got {:?}",
            err.message
        );
    }

    /// Per-call wins over the config default, and the config default applies
    /// when the call says nothing — the same precedence `max_message_size`
    /// already has.
    #[test]
    fn element_memory_limit_precedence_matches_max_message_size() {
        let config = ClientConfig::new("http://example.com".parse().unwrap())
            .with_default_element_memory_limit(1024);

        let inherited = effective_options(&config, CallOptions::default());
        assert_eq!(inherited.element_memory_limit(), Some(1024));

        let overridden = effective_options(
            &config,
            CallOptions::default().with_element_memory_limit(4096),
        );
        assert_eq!(overridden.element_memory_limit(), Some(4096));

        let unset = ClientConfig::new("http://example.com".parse().unwrap());
        assert_eq!(
            effective_options(&unset, CallOptions::default()).element_memory_limit(),
            None,
            "unset must stay unset so the decode uses buffa's default"
        );
    }

    #[cfg(not(feature = "json"))]
    #[test]
    fn decode_response_view_json_is_unimplemented_without_feature() {
        use buffa::Message;
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        // Proto-only client: the response-decode JSON arm is compiled out and
        // surfaces `Unimplemented` instead of attempting serde. The
        // request-encode paths are the symmetric `return Err(Unimplemented)`
        // guards that fire before any transport I/O.
        let err = decode_response_view::<StringValueView>(
            Bytes::from_static(b"\"x\""),
            CodecFormat::Json,
            &buffa::DecodeOptions::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);

        // Proto decoding still works.
        let bytes = StringValue::from("ok").encode_to_bytes();
        assert!(
            decode_response_view::<StringValueView>(
                bytes,
                CodecFormat::Proto,
                &buffa::DecodeOptions::new()
            )
            .is_ok()
        );
    }

    #[test]
    fn test_unary_request_content_type_grpc() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);
        assert_eq!(
            unary_request_content_type(&config),
            "application/grpc+proto"
        );

        let config = config.with_codec_format(CodecFormat::Json);
        assert_eq!(unary_request_content_type(&config), "application/grpc+json");
    }

    #[test]
    fn test_streaming_request_content_type() {
        let config = ClientConfig::new("http://localhost".parse().unwrap());
        assert_eq!(
            streaming_request_content_type(&config),
            "application/connect+proto"
        );

        let config = config.with_protocol(Protocol::Grpc);
        assert_eq!(
            streaming_request_content_type(&config),
            "application/grpc+proto"
        );

        let config = config.with_protocol(Protocol::GrpcWeb);
        assert_eq!(
            streaming_request_content_type(&config),
            "application/grpc-web+proto"
        );
    }

    // ========================================================================
    // http_status_to_error_code tests
    // ========================================================================

    #[test]
    fn test_http_status_to_error_code() {
        assert_eq!(
            http_status_to_error_code(http::StatusCode::BAD_REQUEST),
            ErrorCode::Internal
        );
        assert_eq!(
            http_status_to_error_code(http::StatusCode::UNAUTHORIZED),
            ErrorCode::Unauthenticated
        );
        assert_eq!(
            http_status_to_error_code(http::StatusCode::FORBIDDEN),
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            http_status_to_error_code(http::StatusCode::NOT_FOUND),
            ErrorCode::Unimplemented
        );
        assert_eq!(
            http_status_to_error_code(http::StatusCode::SERVICE_UNAVAILABLE),
            ErrorCode::Unavailable
        );
        assert_eq!(
            http_status_to_error_code(http::StatusCode::INTERNAL_SERVER_ERROR),
            ErrorCode::Unknown
        );
    }

    // ========================================================================
    // add_unary_request_headers tests
    // ========================================================================

    #[test]
    fn test_add_unary_request_headers_connect() {
        let config = ClientConfig::new("http://localhost".parse().unwrap());
        let builder = http::Request::builder();
        let builder = add_unary_request_headers(builder, &config, None, None);
        let req = builder.body(()).unwrap();
        assert_eq!(
            req.headers().get("content-type").unwrap(),
            "application/proto"
        );
        assert_eq!(req.headers().get("connect-protocol-version").unwrap(), "1");
        assert!(req.headers().get("te").is_none());
    }

    #[test]
    fn test_add_unary_request_headers_grpc() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);
        let builder = http::Request::builder();
        let builder = add_unary_request_headers(builder, &config, None, None);
        let req = builder.body(()).unwrap();
        assert_eq!(
            req.headers().get("content-type").unwrap(),
            "application/grpc+proto"
        );
        assert_eq!(req.headers().get("te").unwrap(), "trailers");
        assert!(req.headers().get("connect-protocol-version").is_none());
    }

    #[test]
    fn test_add_unary_request_headers_grpc_web() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::GrpcWeb);
        let builder = http::Request::builder();
        let builder = add_unary_request_headers(builder, &config, None, None);
        let req = builder.body(()).unwrap();
        assert_eq!(
            req.headers().get("content-type").unwrap(),
            "application/grpc-web+proto"
        );
        assert!(req.headers().get("te").is_none());
        assert!(req.headers().get("connect-protocol-version").is_none());
    }

    #[test]
    fn test_add_unary_request_headers_with_timeout() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);
        let builder = http::Request::builder();
        let builder =
            add_unary_request_headers(builder, &config, Some(Duration::from_millis(500)), None);
        let req = builder.body(()).unwrap();
        assert_eq!(req.headers().get("grpc-timeout").unwrap(), "500m");
    }

    #[test]
    fn unary_request_advertises_the_registry_preference_order() {
        struct Named(&'static str);
        impl crate::compression::CompressionProvider for Named {
            fn name(&self) -> &'static str {
                self.0
            }
            fn compress(&self, data: &[u8]) -> Result<Bytes, ConnectError> {
                Ok(Bytes::copy_from_slice(data))
            }
            fn decompressor<'a>(
                &self,
                data: &'a [u8],
            ) -> Result<Box<dyn std::io::Read + 'a>, ConnectError> {
                Ok(Box::new(data))
            }
        }

        let registry = CompressionRegistry::new()
            .register(Named("a"))
            .register(Named("b"));
        for (protocol, header) in [
            (Protocol::Connect, "accept-encoding"),
            (Protocol::Grpc, "grpc-accept-encoding"),
            (Protocol::GrpcWeb, "grpc-accept-encoding"),
        ] {
            let sent = |registry: &CompressionRegistry| {
                let config = ClientConfig::new("http://localhost".parse().unwrap())
                    .with_protocol(protocol)
                    .with_compression(registry.clone());
                add_unary_request_headers(http::Request::builder(), &config, None, None)
                    .body(())
                    .unwrap()
                    .headers()
                    .get(header)
                    .cloned()
            };
            assert_eq!(sent(&registry).unwrap(), "a, b", "{protocol:?}");
            let preferred = registry.clone().with_preference(["b", "a"]);
            assert_eq!(sent(&preferred).unwrap(), "b, a", "{protocol:?}");
        }
    }

    // ========================================================================
    // procedure_uri / Spec plumbing
    // ========================================================================

    /// `Spec::procedure` carries the leading slash, so the request path is
    /// base + procedure with any trailing slash on the base collapsed —
    /// the same wire path the old `{base}/{service}/{method}` produced.
    #[test]
    fn procedure_uri_joins_base_and_procedure() {
        const P: &str = "/pkg.Svc/Do";
        for base in [
            "http://h:8080",
            "http://h:8080/",
            "http://h:8080/prefix/",
            "https://[::1]:8443/prefix",
        ] {
            let config = ClientConfig::new(base.parse().unwrap());
            let uri = procedure_uri(&config, P, None).unwrap();
            let want = format!("{}/pkg.Svc/Do", base.trim_end_matches('/'));
            assert_eq!(uri.to_string(), want, "base {base}");
        }
        let config = ClientConfig::new("http://h".parse().unwrap());
        let uri = procedure_uri(&config, P, Some("connect=v1&encoding=proto")).unwrap();
        assert_eq!(uri.path(), P);
        assert_eq!(uri.query(), Some("connect=v1&encoding=proto"));
        // A query on the *base* URI is dropped rather than spliced into the
        // path (string concatenation used to produce "/?a=1/pkg.Svc/Do").
        let config = ClientConfig::new("http://h/?a=1".parse().unwrap());
        let uri = procedure_uri(&config, P, None).unwrap();
        assert_eq!((uri.path(), uri.query()), (P, None));
    }

    /// `check_client_spec` accepts exactly a client-side spec of the entry
    /// point's stream shape, and each caller bug it rejects gets an
    /// `Internal` error that says what to do instead — in every build
    /// profile, not just debug.
    #[test]
    fn check_client_spec_table() {
        use StreamType::*;
        for st in [Unary, ClientStream, ServerStream, BidiStream] {
            let ok = Spec::client("/pkg.Svc/M", st);
            assert!(
                check_client_spec(ok, st, entry_point_for(st)).is_ok(),
                "{st:?}"
            );
        }
        // Wrong entry point: names the right one.
        let err = check_client_spec(
            Spec::client("/pkg.Svc/Watch", ServerStream),
            Unary,
            "call_unary",
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        let msg = err.message.as_deref().unwrap_or_default();
        assert!(
            msg.contains("call_unary called with a ServerStream Spec for /pkg.Svc/Watch")
                && msg.contains("use call_server_stream"),
            "{msg}"
        );
        // Server-side spec on a client call.
        let err =
            check_client_spec(Spec::server("/pkg.Svc/M", Unary), Unary, "call_unary").unwrap_err();
        assert!(
            err.message
                .as_deref()
                .unwrap_or_default()
                .contains("server-side Spec"),
            "{err:?}"
        );
        // Malformed procedures share `spec::procedure_is_well_formed` with
        // `Spec::client`'s debug assertion (tested in spec.rs); a `Spec` that
        // fails it cannot be built here in a debug test binary.
    }

    /// End to end through a public entry point: the check runs before any
    /// transport work, so no request is attempted.
    #[cfg(feature = "client")]
    #[tokio::test]
    async fn wrong_stream_type_spec_is_internal_error_before_send() {
        use buffa_types::google::protobuf::__buffa::view::StringValueView;
        use buffa_types::google::protobuf::StringValue;
        let config = ClientConfig::new("http://unused.invalid".parse().unwrap());
        let err = call_unary::<_, StringValue, StringValueView<'static>>(
            &HttpClient::plaintext(),
            &config,
            Spec::client("/pkg.Svc/Watch", StreamType::ServerStream),
            StringValue::from("x"),
            CallOptions::default(),
        )
        .await
        .expect_err("mismatched spec must fail fast");
        assert_eq!(err.code, ErrorCode::Internal, "{err:?}");
    }

    // ========================================================================
    // with_deadline (client-side timeout enforcement)
    // ========================================================================

    #[tokio::test]
    async fn with_deadline_none_passes_through() {
        let result: Result<i32, ConnectError> = with_deadline(None, async { Ok(42) }).await;
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test]
    async fn with_deadline_completes_before_deadline() {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let result: Result<i32, ConnectError> =
            with_deadline(Some(deadline), async { Ok(42) }).await;
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test(start_paused = true)]
    async fn with_deadline_fires_on_slow_future() {
        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        let slow = async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok::<i32, ConnectError>(42)
        };
        let result = with_deadline(Some(deadline), slow).await;
        let err = result.unwrap_err();
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn with_deadline_already_passed_returns_immediately() {
        // Deadline in the past — should return DeadlineExceeded without
        // polling the future (or at most once).
        let deadline = std::time::Instant::now() - Duration::from_secs(1);
        let result: Result<i32, ConnectError> =
            with_deadline(Some(deadline), std::future::pending()).await;
        let err = result.unwrap_err();
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
    }

    #[tokio::test]
    async fn with_deadline_propagates_inner_error() {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let failing = async { Err::<i32, _>(ConnectError::internal("inner")) };
        let result = with_deadline(Some(deadline), failing).await;
        let err = result.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
    }

    // ========================================================================
    // ChannelBody (bidi request body)
    // ========================================================================

    #[tokio::test]
    async fn channel_body_delivers_frames_then_eof() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };

        tx.send(Ok(Bytes::from_static(b"hello"))).await.unwrap();
        tx.send(Ok(Bytes::from_static(b"world"))).await.unwrap();
        drop(tx); // close send side

        let collected = body.collect().await.unwrap().to_bytes();
        assert_eq!(&collected[..], b"helloworld");
    }

    #[tokio::test]
    async fn channel_body_surfaces_error() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut body = ChannelBody { rx };

        tx.send(Err(ConnectError::internal("boom"))).await.unwrap();
        drop(tx);

        let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        assert!(matches!(frame, Some(Err(_))));
    }

    // ========================================================================
    // collect_body_bounded
    // ========================================================================

    #[tokio::test]
    async fn collect_body_bounded_within_limit() {
        let body = Full::new(Bytes::from_static(b"hello"));
        let got = collect_body_bounded(body, 10, None).await.unwrap();
        assert_eq!(&got[..], b"hello");
    }

    #[tokio::test]
    async fn collect_body_bounded_at_exact_limit() {
        let body = Full::new(Bytes::from_static(b"hello"));
        let got = collect_body_bounded(body, 5, None).await.unwrap();
        assert_eq!(&got[..], b"hello");
    }

    #[tokio::test]
    async fn collect_body_bounded_exceeds_limit() {
        let body = Full::new(Bytes::from_static(b"hello world"));
        let err = collect_body_bounded(body, 5, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ResourceExhausted);
    }

    #[tokio::test]
    async fn collect_body_bounded_empty() {
        let body = Full::new(Bytes::new());
        let got = collect_body_bounded(body, 0, None).await.unwrap();
        assert!(got.is_empty());
    }

    #[tokio::test]
    async fn collect_body_bounded_multi_frame_exceeds_mid_stream() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        tx.send(Ok(Bytes::from_static(b"aaa"))).await.unwrap();
        tx.send(Ok(Bytes::from_static(b"bbb"))).await.unwrap();
        tx.send(Ok(Bytes::from_static(b"ccc"))).await.unwrap();
        drop(tx);
        // limit 7: first two frames (6 bytes) fit, third (3 more → 9) exceeds
        let err = collect_body_bounded(body, 7, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ResourceExhausted);
    }

    #[tokio::test]
    async fn collect_body_bounded_multi_frame_within_limit() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        tx.send(Ok(Bytes::from_static(b"foo"))).await.unwrap();
        tx.send(Ok(Bytes::from_static(b"bar"))).await.unwrap();
        drop(tx);
        let got = collect_body_bounded(body, 10, None).await.unwrap();
        assert_eq!(&got[..], b"foobar");
    }

    /// A one-frame body must be handed back by reference count, not copied.
    /// This is the point of the single-frame path. `src` holds the second
    /// reference, so the pointer comparison cannot pass by coincidence.
    #[tokio::test]
    async fn collect_body_bounded_single_frame_does_not_copy() {
        let src = Bytes::from(vec![9u8; 4096]);

        let got = collect_body_bounded(Full::new(src.clone()), 8192, None)
            .await
            .unwrap();

        assert_eq!(got.len(), 4096);
        assert!(
            std::ptr::addr_eq(got.as_ptr(), src.as_ptr()),
            "single-frame body must not be copied"
        );
    }

    /// An empty frame ahead of the only data frame adds nothing, so the data
    /// frame is still returned by reference count.
    #[tokio::test]
    async fn collect_body_bounded_leading_empty_frame_does_not_copy() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        let src = Bytes::from(vec![7u8; 64]);
        tx.send(Ok(Bytes::new())).await.unwrap();
        tx.send(Ok(src.clone())).await.unwrap();
        drop(tx);

        let got = collect_body_bounded(body, 128, None).await.unwrap();
        assert_eq!(got, src);
        assert!(
            std::ptr::addr_eq(got.as_ptr(), src.as_ptr()),
            "an empty frame must not force a copy"
        );
    }

    /// An empty frame after the only data frame must not promote the body to
    /// a buffer either.
    #[tokio::test]
    async fn collect_body_bounded_trailing_empty_frame_does_not_copy() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        let src = Bytes::from(vec![7u8; 64]);
        tx.send(Ok(src.clone())).await.unwrap();
        tx.send(Ok(Bytes::new())).await.unwrap();
        drop(tx);

        let got = collect_body_bounded(body, 128, None).await.unwrap();
        assert_eq!(got, src);
        assert!(
            std::ptr::addr_eq(got.as_ptr(), src.as_ptr()),
            "an empty frame must not force a copy"
        );
    }

    /// A body of several frames is joined into a new buffer, even when the
    /// frames are contiguous slices of one allocation, and a frame after the
    /// second is appended to it. `base` stays alive, so the address
    /// comparison cannot pass by coincidence.
    #[tokio::test]
    async fn collect_body_bounded_multi_frame_joins_into_a_new_buffer() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        let base = Bytes::from(b"foobarbaz".to_vec());
        for range in [0..3, 3..6, 6..9] {
            tx.send(Ok(base.slice(range))).await.unwrap();
        }
        drop(tx);

        let got = collect_body_bounded(body, 100, None).await.unwrap();
        assert_eq!(got, base);
        assert!(
            !base[..].as_ptr_range().contains(&got.as_ptr()),
            "a body of several frames must not alias its first frame"
        );
    }

    #[tokio::test]
    async fn collect_body_bounded_propagates_body_error() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        tx.send(Err(ConnectError::internal("io"))).await.unwrap();
        drop(tx);
        let err = collect_body_bounded(body, 1024, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
    }

    /// The race this fixes: a server enforcing the same deadline aborts the
    /// stream, and its RST_STREAM can arrive before the local timer fires.
    /// The body read then fails first, and the caller sees a transport fault
    /// for what is really a timeout.
    #[tokio::test]
    async fn a_body_error_after_the_deadline_is_deadline_exceeded() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        tx.send(Err(ConnectError::internal("io"))).await.unwrap();
        drop(tx);

        let elapsed = std::time::Instant::now() - Duration::from_millis(1);
        let err = collect_body_bounded(body, 1024, Some(elapsed))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
        // The transport cause survives the reclassification: a genuine
        // transport fault that merely happened after the deadline is still
        // diagnosable, both in the message and as the typed source.
        assert!(
            err.message.as_deref().unwrap_or_default().contains("io"),
            "got {:?}",
            err.message
        );
        let source = std::error::Error::source(&err).expect("read error must stay attached");
        assert_eq!(
            source.downcast_ref::<ConnectError>().map(|e| e.code),
            Some(ErrorCode::Internal)
        );
    }

    /// A transport fault after the deadline is `deadline_exceeded`; before
    /// it, or with another code, the error is unchanged.
    #[test]
    fn a_send_failure_after_the_deadline_is_deadline_exceeded() {
        let reset = || std::io::Error::other("stream reset");
        let now = std::time::Instant::now();
        let elapsed = Some(now - Duration::from_millis(1));
        let pending = Some(now + Duration::from_secs(60));

        let err = classify_send_error(reset(), "request failed", elapsed);
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
        let message = err.message.as_deref().unwrap_or_default();
        assert!(
            message.contains("request failed: stream reset"),
            "{message}"
        );
        let source = std::error::Error::source(&err).expect("send error must stay attached");
        assert_eq!(
            source.downcast_ref::<ConnectError>().map(|e| e.code),
            Some(ErrorCode::Unavailable)
        );

        for deadline in [pending, None] {
            let err = classify_send_error(reset(), "request failed", deadline);
            assert_eq!(err.code, ErrorCode::Unavailable);
        }

        let classified = ConnectError::permission_denied("no");
        let err = classify_send_error(classified, "request failed", elapsed);
        assert_eq!(err.code, ErrorCode::PermissionDenied);
    }

    /// The same rule on a bidi call whose response never starts.
    #[tokio::test]
    async fn bidi_send_failure_after_the_deadline_is_deadline_exceeded() {
        use buffa_types::google::protobuf::StringValue;

        let deadline = Some(std::time::Instant::now() - Duration::from_millis(1));
        let response_task = tokio::spawn(async move {
            Err::<Response<Full<Bytes>>, _>(classify_send_error(
                std::io::Error::other("stream reset"),
                "request failed",
                deadline,
            ))
        });
        // Let the task finish before `message()` polls it.
        tokio::task::yield_now().await;
        let mut stream = bidi_stream_with_response_task(response_task, deadline);
        let err = stream.message::<StringValue>().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
        assert!(std::error::Error::source(&err).is_some(), "{err:?}");
    }

    /// The contrast with the test above: a `deadline_exceeded` that the local
    /// timer produced has no transport error behind it, so it must not grow
    /// a source just because the body-read one did.
    #[tokio::test(start_paused = true)]
    async fn a_deadline_fired_by_the_local_timer_has_no_source() {
        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        let err = with_deadline(Some(deadline), std::future::pending::<Result<(), _>>())
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::DeadlineExceeded);
        assert!(std::error::Error::source(&err).is_none(), "{err:?}");
    }

    /// The other half, and the reason this is a deadline check rather than a
    /// blanket remap: with the deadline still in the future the same failure
    /// is a real transport error and must stay `internal`.
    #[tokio::test]
    async fn a_body_error_before_the_deadline_stays_internal() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        tx.send(Err(ConnectError::internal("io"))).await.unwrap();
        drop(tx);

        let future = std::time::Instant::now() + Duration::from_secs(60);
        let err = collect_body_bounded(body, 1024, Some(future))
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
    }

    /// A call with no deadline can never be past one, and must not pick up
    /// the timeout wording either — `collect_body_bounded_propagates_body_error`
    /// already covers the code, so this covers the message.
    #[tokio::test]
    async fn a_body_error_without_a_deadline_is_not_described_as_a_timeout() {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let body = ChannelBody { rx };
        tx.send(Err(ConnectError::internal("io"))).await.unwrap();
        drop(tx);

        let err = collect_body_bounded(body, 1024, None).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(
            !err.message
                .as_deref()
                .unwrap_or_default()
                .contains("deadline"),
            "got {:?}",
            err.message
        );
    }

    #[test]
    fn test_add_streaming_request_headers_grpc() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);
        let builder = http::Request::builder();
        let builder = add_streaming_request_headers(builder, &config, None);
        let req = builder.body(()).unwrap();
        assert_eq!(
            req.headers().get("content-type").unwrap(),
            "application/grpc+proto"
        );
        assert_eq!(req.headers().get("te").unwrap(), "trailers");
    }

    // ========================================================================
    // ClientConfig builder tests
    // ========================================================================

    #[test]
    fn test_client_config_protocol() {
        let config =
            ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Grpc);
        assert_eq!(config.protocol, Protocol::Grpc);
    }

    #[test]
    fn test_client_config_default_protocol() {
        let config = ClientConfig::new("http://localhost".parse().unwrap());
        assert_eq!(config.protocol, Protocol::Connect);
    }

    // ========================================================================
    // add_unary_request_headers — Content-Encoding only when actually compressed
    // ========================================================================

    fn headers_for(protocol: Protocol, applied_encoding: Option<&str>) -> http::HeaderMap {
        let config = ClientConfig::new("http://localhost".parse().unwrap())
            .with_protocol(protocol)
            .compress_requests("gzip");
        let builder = http::Request::builder();
        add_unary_request_headers(builder, &config, None, applied_encoding)
            .body(())
            .unwrap()
            .headers()
            .clone()
    }

    #[test]
    fn connect_unary_no_content_encoding_when_compression_skipped() {
        // Compression policy skipped this small body → NO Content-Encoding header.
        let headers = headers_for(Protocol::Connect, None);
        assert!(
            !headers.contains_key(http::header::CONTENT_ENCODING),
            "Content-Encoding must not be set when compression policy skipped the body"
        );
    }

    #[test]
    fn connect_unary_content_encoding_when_compressed() {
        let headers = headers_for(Protocol::Connect, Some("gzip"));
        assert_eq!(headers.get(http::header::CONTENT_ENCODING).unwrap(), "gzip");
    }

    #[test]
    fn grpc_unary_encoding_header_independent_of_applied() {
        // gRPC's grpc-encoding declares the algorithm used WHEN the envelope
        // flag is set — it's fine to send even if the policy didn't compress
        // this particular message. It's driven by config, not applied.
        let headers = headers_for(Protocol::Grpc, None);
        assert_eq!(headers.get("grpc-encoding").unwrap(), "gzip");
    }

    // ========================================================================
    // effective_options + merge_headers
    // ========================================================================

    fn test_config() -> ClientConfig {
        ClientConfig::new("http://localhost:8080".parse().unwrap())
    }

    #[test]
    fn effective_options_uses_config_defaults_when_options_unset() {
        let config = test_config()
            .with_default_timeout(Duration::from_secs(30))
            .with_default_max_message_size(1024)
            .with_default_header("x-trace-id", "cfg-trace");

        let eff = effective_options(&config, CallOptions::default());

        assert_eq!(eff.timeout, Some(Duration::from_secs(30)));
        assert_eq!(eff.max_message_size, Some(1024));
        assert_eq!(eff.headers.get("x-trace-id").unwrap(), "cfg-trace");
    }

    #[test]
    fn effective_options_options_override_config_defaults() {
        let config = test_config()
            .with_default_timeout(Duration::from_secs(30))
            .with_default_max_message_size(1024);

        let options = CallOptions::default()
            .with_timeout(Duration::from_secs(5))
            .with_max_message_size(512);

        let eff = effective_options(&config, options);

        assert_eq!(eff.timeout, Some(Duration::from_secs(5)));
        assert_eq!(eff.max_message_size, Some(512));
    }

    #[test]
    fn effective_options_compress_has_no_config_default() {
        let config = test_config();
        let options = CallOptions::default().with_compress(true);
        let eff = effective_options(&config, options);
        assert_eq!(eff.compress, Some(true));
    }

    #[test]
    fn merge_headers_options_override_config_same_name() {
        let mut cfg = http::HeaderMap::new();
        cfg.insert("x-token", "cfg-token".parse().unwrap());

        let mut opts = http::HeaderMap::new();
        opts.insert("x-token", "opt-token".parse().unwrap());

        let merged = merge_headers(&cfg, opts);
        let vals: Vec<_> = merged.get_all("x-token").iter().collect();
        assert_eq!(vals.len(), 1);
        assert_eq!(vals[0], "opt-token");
    }

    #[test]
    fn merge_headers_config_only_names_preserved() {
        let mut cfg = http::HeaderMap::new();
        cfg.insert("x-cfg-only", "kept".parse().unwrap());

        let mut opts = http::HeaderMap::new();
        opts.insert("x-opt-only", "also-kept".parse().unwrap());

        let merged = merge_headers(&cfg, opts);
        assert_eq!(merged.get("x-cfg-only").unwrap(), "kept");
        assert_eq!(merged.get("x-opt-only").unwrap(), "also-kept");
    }

    #[test]
    fn merge_headers_options_multivalue_replaces_config() {
        let mut cfg = http::HeaderMap::new();
        cfg.append("x-thing", "cfg-a".parse().unwrap());
        cfg.append("x-thing", "cfg-b".parse().unwrap());

        let mut opts = http::HeaderMap::new();
        opts.append("x-thing", "opt-1".parse().unwrap());
        opts.append("x-thing", "opt-2".parse().unwrap());

        let merged = merge_headers(&cfg, opts);
        let vals: Vec<_> = merged
            .get_all("x-thing")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(vals, vec!["opt-1", "opt-2"]);
    }

    #[test]
    fn merge_headers_empty_config_fast_path() {
        let cfg = http::HeaderMap::new();
        let mut opts = http::HeaderMap::new();
        opts.insert("x", "y".parse().unwrap());

        let merged = merge_headers(&cfg, opts);
        assert_eq!(merged.get("x").unwrap(), "y");
    }

    #[test]
    fn merge_headers_empty_options_fast_path() {
        let mut cfg = http::HeaderMap::new();
        cfg.insert("x", "y".parse().unwrap());
        let opts = http::HeaderMap::new();

        let merged = merge_headers(&cfg, opts);
        assert_eq!(merged.get("x").unwrap(), "y");
    }

    // ========================================================================
    // call_unary_get query encoding (Connect GET protocol)
    // ========================================================================

    /// The order the conformance suite checks for: `connect`, `base64`,
    /// `compression`, `encoding`, `message`. Servers accept any order; the
    /// recommended order keeps the variable-length `message` last so the
    /// prefix is stable for shared caches.
    fn assert_connect_get_param_order(query: &str) {
        const RANK: &[&str] = &["connect", "base64", "compression", "encoding", "message"];
        let mut last = 0;
        for pair in query.split('&') {
            let key = pair.split_once('=').map_or(pair, |(k, _)| k);
            let rank = RANK
                .iter()
                .position(|k| *k == key)
                .unwrap_or_else(|| panic!("unknown query parameter {key:?} in {query:?}"));
            assert!(
                rank >= last,
                "parameter {key:?} out of recommended order in {query:?}",
            );
            last = rank;
        }
    }

    #[test]
    fn get_query_param_order_proto() {
        let q = build_connect_get_query(true, None, "proto", "AAAA");
        assert_eq!(q, "connect=v1&base64=1&encoding=proto&message=AAAA");
        assert_connect_get_param_order(&q);
    }

    #[test]
    fn get_query_param_order_json_uncompressed() {
        let q = build_connect_get_query(false, None, "json", "%7B%7D");
        assert_eq!(q, "connect=v1&encoding=json&message=%7B%7D");
        assert_connect_get_param_order(&q);
    }

    #[test]
    fn get_query_param_order_compressed() {
        let q = build_connect_get_query(true, Some("gzip"), "proto", "H4sI");
        assert_eq!(
            q,
            "connect=v1&base64=1&compression=gzip&encoding=proto&message=H4sI",
        );
        assert_connect_get_param_order(&q);
    }

    #[test]
    fn get_query_param_order_json_compressed() {
        // Compressed JSON forces base64 (compressed bytes are binary).
        let q = build_connect_get_query(true, Some("gzip"), "json", "H4sI");
        assert_eq!(
            q,
            "connect=v1&base64=1&compression=gzip&encoding=json&message=H4sI",
        );
        assert_connect_get_param_order(&q);
    }

    #[test]
    fn get_base64_encoding_matches_rfc4648_urlsafe_no_pad() {
        // Verify we use the exact encoding the spec requires: RFC 4648 §5
        // URL-safe base64, no padding. Matches connect-go's
        // base64.RawURLEncoding.EncodeToString.
        use base64::Engine;
        let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"\xfa\xfb\xfc");
        // Standard base64 would be +vv8 (with +/). URL-safe: -_ instead.
        // 0xfa = 11111010, 0xfb = 11111011, 0xfc = 11111100
        // → 111110 101111 101111 1100(00) = 62 47 47 48 in b64 alphabet
        // URL-safe: 62='-', 47='v', 48='w' (wait, let me just check the output)
        assert!(!encoded.contains('+'), "URL-safe must not contain +");
        assert!(!encoded.contains('/'), "URL-safe must not contain /");
        assert!(!encoded.contains('='), "no-pad must not contain =");

        // Round-trip: our server's decode_get_message must accept this.
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&encoded)
            .unwrap();
        assert_eq!(decoded, b"\xfa\xfb\xfc");
    }

    // ========================================================================
    // parse_connect_client_stream_envelopes tests
    // ========================================================================

    /// A second data envelope is rejected before its payload is touched: the
    /// second envelope here is flagged compressed but contains garbage, so if
    /// the parser tried to decompress it the error would be a decompression
    /// failure rather than the multiple-messages error asserted below.
    #[cfg(feature = "gzip")]
    #[test]
    fn client_stream_response_rejects_second_message_before_decompression() {
        let registry = crate::compression::CompressionRegistry::default();

        let mut body = Envelope::data(Bytes::from_static(b"first"))
            .encode()
            .to_vec();
        body.extend_from_slice(
            &Envelope::compressed(Bytes::from_static(b"not gzip data")).encode(),
        );
        body.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"{}")).encode());

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            Some("gzip"),
            1024 * 1024,
            &http::HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);
        assert!(
            err.to_string().contains("multiple data messages"),
            "unexpected error: {err}"
        );
    }

    /// A malformed compressed response payload surfaces as `data_loss` on
    /// the client: the compression provider classifies malformed input as
    /// `invalid_argument` (sender fault), and on the response path the
    /// sender is the server, so the code is remapped rather than blaming
    /// the caller.
    #[cfg(feature = "gzip")]
    #[test]
    fn malformed_compressed_response_payload_is_data_loss() {
        let registry = crate::compression::CompressionRegistry::default();

        let mut body = Envelope::compressed(Bytes::from_static(b"not gzip data"))
            .encode()
            .to_vec();
        body.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"{}")).encode());

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            Some("gzip"),
            1024 * 1024,
            &http::HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::DataLoss, "unexpected error: {err}");
    }

    /// A corrupt END_STREAM payload fails before any trailing metadata can
    /// be parsed, so the response headers are the only context the caller
    /// gets — they must be there.
    #[cfg(feature = "gzip")]
    #[test]
    fn client_stream_end_stream_decompression_failure_carries_headers() {
        use crate::envelope::flags;

        let registry = crate::compression::CompressionRegistry::default();

        let mut body = Envelope::data(Bytes::from_static(b"only"))
            .encode()
            .to_vec();
        body.extend_from_slice(
            &Envelope {
                flags: flags::COMPRESSED | flags::END_STREAM,
                data: Bytes::from_static(b"not gzip data"),
            }
            .encode(),
        );

        let mut resp_headers = http::HeaderMap::new();
        resp_headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            Some("gzip"),
            1024 * 1024,
            &resp_headers,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::DataLoss, "unexpected error: {err}");
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");
    }

    /// The response-path remap touches only the two decompression codes:
    /// `invalid_argument` → `data_loss`, `unimplemented` → `internal`;
    /// everything else passes through unchanged.
    #[test]
    fn response_decompression_error_remap() {
        let e = map_response_decompression_error(ConnectError::invalid_argument("corrupt"));
        assert_eq!(e.code, ErrorCode::DataLoss);
        let e = map_response_decompression_error(ConnectError::unimplemented("unknown encoding"));
        assert_eq!(e.code, ErrorCode::Internal);
        let e = map_response_decompression_error(ConnectError::resource_exhausted("too big"));
        assert_eq!(e.code, ErrorCode::ResourceExhausted);
    }

    /// Scanning stops at the END_STREAM envelope: the single message and the
    /// metadata trailers are returned, and trailing bytes after END_STREAM
    /// are ignored rather than decoded.
    #[test]
    fn client_stream_response_stops_at_end_stream() {
        let registry = crate::compression::CompressionRegistry::new();

        let mut body = Envelope::data(Bytes::from_static(b"only"))
            .encode()
            .to_vec();
        body.extend_from_slice(
            &Envelope::end_stream(Bytes::from_static(b"{\"metadata\":{\"x-extra\":[\"1\"]}}"))
                .encode(),
        );
        body.extend_from_slice(&[0xAA_u8; 256]);

        let (message, trailers) = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            None,
            1024,
            &http::HeaderMap::new(),
        )
        .unwrap();
        assert_eq!(&message[..], b"only");
        assert_eq!(trailers.get("x-extra").unwrap(), "1");
    }

    /// An END_STREAM envelope carrying an error surfaces it with the response
    /// headers and metadata trailers attached.
    #[test]
    fn client_stream_response_end_stream_error() {
        let registry = crate::compression::CompressionRegistry::new();

        let mut body = Envelope::data(Bytes::from_static(b"only"))
            .encode()
            .to_vec();
        body.extend_from_slice(
            &Envelope::end_stream(Bytes::from_static(
                b"{\"metadata\":{\"x-meta\":[\"m\"]},\"error\":{\"code\":\"resource_exhausted\",\"message\":\"too much\"}}",
            ))
            .encode(),
        );

        let mut resp_headers = http::HeaderMap::new();
        resp_headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            None,
            1024,
            &resp_headers,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::ResourceExhausted);
        assert_eq!(err.message.as_deref(), Some("too much"));
        assert_eq!(
            err.response_headers().get("x-from-headers").unwrap(),
            "yes",
            "response headers must be attached to the END_STREAM error"
        );
        assert_eq!(
            err.trailers().get("x-meta").unwrap(),
            "m",
            "END_STREAM metadata must be attached to the error as trailers"
        );
    }

    /// Malformed Connect END_STREAM JSON is a protocol error. It must not be
    /// treated as an empty successful end-stream payload.
    #[test]
    fn client_stream_response_malformed_end_stream_json_errors() {
        let registry = crate::compression::CompressionRegistry::new();

        let mut body = Envelope::data(Bytes::from_static(b"only"))
            .encode()
            .to_vec();
        body.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"not json")).encode());

        let mut resp_headers = http::HeaderMap::new();
        resp_headers.insert("x-from-headers", http::HeaderValue::from_static("yes"));

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            None,
            1024,
            &resp_headers,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(
            err.to_string()
                .contains("malformed Connect END_STREAM JSON"),
            "unexpected error: {err}"
        );
        assert_eq!(err.response_headers().get("x-from-headers").unwrap(), "yes");
        assert!(err.trailers().is_empty());
    }

    /// A body with no data envelope (END_STREAM only) is rejected.
    #[test]
    fn client_stream_response_requires_a_message() {
        let registry = crate::compression::CompressionRegistry::new();
        let body = Envelope::end_stream(Bytes::from_static(b"{}")).encode();

        let err = parse_connect_client_stream_envelopes(
            body,
            &registry,
            None,
            1024,
            &http::HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);
        assert!(
            err.to_string().contains("no data messages"),
            "unexpected error: {err}"
        );
    }

    /// Compressed data and END_STREAM envelopes decompress through the
    /// registry and behave like their uncompressed equivalents.
    #[cfg(feature = "gzip")]
    #[test]
    fn client_stream_response_compressed_envelopes() {
        use crate::compression::{CompressionProvider, GzipProvider};

        let registry = crate::compression::CompressionRegistry::default();
        let gzip = GzipProvider::default();

        let mut body = Envelope::compressed(gzip.compress(b"only").unwrap())
            .encode()
            .to_vec();
        let mut end_stream = Envelope::compressed(
            gzip.compress(b"{\"metadata\":{\"x-extra\":[\"1\"]}}")
                .unwrap(),
        )
        .encode()
        .to_vec();
        end_stream[0] |= 0x02; // also set the END_STREAM flag
        body.extend_from_slice(&end_stream);

        let (message, trailers) = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            Some("gzip"),
            1024 * 1024,
            &http::HeaderMap::new(),
        )
        .unwrap();
        assert_eq!(&message[..], b"only");
        assert_eq!(trailers.get("x-extra").unwrap(), "1");
    }

    /// A data envelope that only appears after the END_STREAM envelope does
    /// not count as the response message: the scan stops at END_STREAM, so
    /// the response is rejected for having no data message.
    #[test]
    fn client_stream_response_data_after_end_stream_is_not_a_message() {
        let registry = crate::compression::CompressionRegistry::new();

        let mut body = Envelope::end_stream(Bytes::from_static(b"{}"))
            .encode()
            .to_vec();
        body.extend_from_slice(&Envelope::data(Bytes::from_static(b"late")).encode());

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            None,
            1024,
            &http::HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);
        assert!(
            err.to_string().contains("no data messages"),
            "unexpected error: {err}"
        );
    }

    /// A data envelope followed by EOF, with no END_STREAM envelope, is a
    /// truncated response rather than a completed one: it is rejected with
    /// `internal` instead of succeeding with empty trailers, matching the
    /// `ServerStream` Connect EOF behavior.
    #[test]
    fn client_stream_response_requires_end_stream_after_message() {
        let registry = crate::compression::CompressionRegistry::new();

        let body = Envelope::data(Bytes::from_static(b"only")).encode();

        let err = parse_connect_client_stream_envelopes(
            body,
            &registry,
            None,
            1024,
            &http::HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.message.as_deref(),
            Some("Connect streaming response ended without END_STREAM envelope"),
        );
    }

    /// A data envelope followed by a truncated END_STREAM envelope (its
    /// declared payload never arrives) is also a truncated response: the
    /// partial envelope decodes to "needs more data", so END_STREAM is never
    /// observed and the response is rejected with `internal`.
    #[test]
    fn client_stream_response_requires_complete_end_stream_after_message() {
        let registry = crate::compression::CompressionRegistry::new();

        let mut body = Envelope::data(Bytes::from_static(b"only"))
            .encode()
            .to_vec();
        let end_stream = Envelope::end_stream(Bytes::from_static(b"{}")).encode();
        // Append everything but the final byte of the END_STREAM envelope.
        body.extend_from_slice(&end_stream[..end_stream.len() - 1]);

        let err = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            None,
            1024,
            &http::HeaderMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        assert_eq!(
            err.message.as_deref(),
            Some("Connect streaming response ended without END_STREAM envelope"),
        );
    }

    /// A data envelope followed by an empty END_STREAM envelope (`{}`) is a
    /// complete response: the message is returned with empty trailers.
    #[test]
    fn client_stream_response_end_stream_completes_the_response() {
        let registry = crate::compression::CompressionRegistry::new();

        let mut body = Envelope::data(Bytes::from_static(b"only"))
            .encode()
            .to_vec();
        body.extend_from_slice(&Envelope::end_stream(Bytes::from_static(b"{}")).encode());

        let (message, trailers) = parse_connect_client_stream_envelopes(
            Bytes::from(body),
            &registry,
            None,
            1024,
            &http::HeaderMap::new(),
        )
        .unwrap();
        assert_eq!(&message[..], b"only");
        assert!(trailers.is_empty());
    }
}

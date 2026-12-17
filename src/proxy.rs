use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, Version};
use hyper::body::{Body as _, Incoming};
use tracing::{Instrument, debug, info, trace, warn};

use crate::headers::{
    has_non_100_expect, has_unsupported_transfer_encoding, sanitize_response_headers,
    strip_hop_by_hop,
};
use crate::health;
use crate::metrics::{MethodBucket, UpstreamLayer};
use crate::response::{
    BodyReadError, PrefixBody, ResBody, collect_prefix_or_stream, drain_body, empty_body,
    full_body, prometheus_response, raw_json_response, status_response, text_response,
    uri_too_long_response,
};
use crate::state::{ClProxyOpts, ConnPermitGuard, CoreState, ProxyState};
use crate::transport::{HttpTarget, WsTarget};
use crate::websocket::{WsConn, WsMode};

const MAX_MOCK_DRAIN_BYTES: usize = 64 * 1024 * 1024;
const MAX_MOCK_INSPECT_BYTES: usize = 64 * 1024;

enum ConnPermit {
    /// HTTP-only server (`--el-ws-url` omitted): zero heap allocation and zero
    /// `Lifecycle` refcount churn per connection.
    Owned { _permit: ConnPermitGuard },
    /// WS-enabled server: shared by H1 `Upgrade` and the first H2 Extended `CONNECT` stream.
    Shared(WsConn),
}

/// Whether the data-plane `--listen` socket serves `/livez`, `/readyz`,
/// `/healthz`, and `/metrics` locally (`Serve`), or hides them behind `404`
/// because a dedicated `--admin-listen` listener owns the control plane (`Hidden`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ListenProbes {
    Serve,
    Hidden,
}

/// Connection-owned state. Requests clone one Arc; detached WebSocket relays
/// retain only the shared lifecycle token and permit (never `Arc<ProxyState>`).
pub(crate) struct Connection {
    state: Arc<ProxyState>,
    peer: SocketAddr,
    permit: ConnPermit,
    probes: ListenProbes,
}

impl Connection {
    pub(crate) fn new(
        state: Arc<ProxyState>,
        lifecycle: &crate::lifecycle::Lifecycle,
        peer: SocketAddr,
        permit: ConnPermitGuard,
        probes: ListenProbes,
    ) -> Self {
        let permit = if state.el_ws.is_some() {
            ConnPermit::Shared(WsConn::new(permit, lifecycle.clone()))
        } else {
            ConnPermit::Owned { _permit: permit }
        };
        Self {
            state,
            peer,
            permit,
            probes,
        }
    }

    pub(crate) async fn dispatch(
        self: Arc<Self>,
        req: Request<Incoming>,
    ) -> Result<Response<ResBody>, Infallible> {
        let is_head = req.method() == Method::HEAD;
        let version = req.version();
        let finish = |mut resp: Response<ResBody>| {
            strip_h2_head_body(is_head, version, &mut resp);
            Ok(resp)
        };
        // The same decision drives routing, metrics and access logs. GET/HEAD
        // probes (or all valid requests to probe paths when `--admin-listen`
        // is set), unconfigured CL/WS routes, and invalid targets return locally
        // without upstream metrics/spans.
        let forward = match classify_request(&req, self.probes) {
            Route::Probe(probe) => return Ok(probe.response(is_head, &self.state.core)),
            Route::NotFound => return finish(text_response(StatusCode::NOT_FOUND, "not found")),
            Route::Reject => {
                return finish(text_response(
                    StatusCode::BAD_REQUEST,
                    "invalid request target",
                ));
            }
            Route::Proxy(target) => {
                let Some(forward) = Forward::resolve(target, &self) else {
                    return finish(text_response(StatusCode::NOT_FOUND, "not found"));
                };
                forward
            }
        };
        let (layer, upstream_proto) = forward.layer_and_proto();
        let method_bucket = MethodBucket::classify(req.method());
        let access_ctx = tracing::enabled!(target: "access_log", tracing::Level::INFO)
            .then(|| (req.method().clone(), req.uri().path_and_query().cloned()));
        let otel_enabled = self.state.opts.otel_enabled;
        let span = if otel_enabled || tracing::enabled!(tracing::Level::DEBUG) {
            let span = tracing::info_span!(
                parent: None,
                "request",
                method = %req.method(),
                path = req.uri().path(),
                upstream = layer.as_str(),
                http.response.status_code = tracing::field::Empty,
            );
            if otel_enabled {
                crate::otel::attach_parent_context(&span, req.headers());
            }
            span
        } else {
            tracing::Span::none()
        };
        let start = std::time::Instant::now();
        // Move `span` into the instrumented future and record via `fut.span()` so
        // every request avoids `span.clone()` refcount churn and keeps one `Span`
        // (not two) live in `Connection::dispatch`'s async state machine.
        let (response, elapsed, status) = {
            let mut fut = std::pin::pin!(route(req, &self.state, forward).instrument(span));
            let response = fut.as_mut().await;
            let elapsed = start.elapsed();
            let status = response.status().as_u16();
            let span = fut.span();
            if !span.is_disabled() {
                // Pass `i64` so `tracing-opentelemetry` records an integer attribute (`Value::I64`)
                // per OTel HTTP semantic conventions without allocating a formatted `String`.
                span.record("http.response.status_code", i64::from(status));
                // On `otel` builds, keep this ungated on `otel_enabled` so library callers
                // with an external `tracing-opentelemetry` layer also receive `Status::Error`
                // on 5xx (no-op on default builds without the `otel` feature).
                if status >= 500 {
                    crate::otel::mark_span_error(span);
                }
            }
            (response, elapsed, status)
        };
        if let Some((method, pq)) = access_ctx {
            info!(
                target: "access_log",
                peer = %self.peer,
                ?version,
                %method,
                path = pq.as_ref().map_or("/", PathAndQuery::path),
                upstream = layer.as_str(),
                proto = upstream_proto.as_str(),
                status,
                latency_ms = elapsed.as_secs_f64() * 1000.0,
                "request"
            );
        }
        self.state
            .core
            .metrics
            .record_request(layer, method_bucket, status, elapsed);
        finish(response)
    }
}

/// Hyper's HTTP/2 server does not suppress bodies for `Method::HEAD` (unlike
/// HTTP/1.1, which preserves local `text_response` `Content-Length` while omitting
/// body bytes on the wire), so strip non-empty bodies on HTTP/2 `HEAD` while
/// keeping all response headers intact.
fn strip_h2_head_body(is_head: bool, version: Version, resp: &mut Response<ResBody>) {
    if is_head && version == Version::HTTP_2 && !resp.body().is_end_stream() {
        *resp.body_mut() = empty_body();
    }
}

/// Synchronous dispatcher for the optional dedicated `--admin-listen` listener,
/// serving only `/livez`, `/readyz`, `/healthz`, and `/metrics` without proxy
/// metrics, OTel spans, or access logs.
pub(crate) fn dispatch_admin<B>(state: &CoreState, req: &Request<B>) -> Response<ResBody> {
    let is_head = req.method() == Method::HEAD;
    let path = req.uri().path();
    let mut resp = if !path.starts_with('/') || req.method() == Method::CONNECT {
        text_response(StatusCode::BAD_REQUEST, "invalid request target")
    } else if let Some(probe) = Probe::from_path(path) {
        if req.method() == Method::GET || is_head {
            return probe.response(is_head, state);
        }
        let mut resp = text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        resp.headers_mut()
            .insert(http::header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        resp
    } else {
        text_response(StatusCode::NOT_FOUND, "not found")
    };
    strip_h2_head_body(is_head, req.version(), &mut resp);
    resp
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    Probe(Probe),
    NotFound,
    Reject,
    Proxy(Target),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Cl,
    El,
    WebSocket(WsMode),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probe {
    Health,
    Ready,
    Live,
    Metrics,
}

impl Probe {
    fn from_path(path: &str) -> Option<Self> {
        match path {
            "/healthz" => Some(Self::Health),
            "/readyz" => Some(Self::Ready),
            "/livez" => Some(Self::Live),
            "/metrics" => Some(Self::Metrics),
            _ => None,
        }
    }

    fn response(self, head: bool, state: &CoreState) -> Response<ResBody> {
        match self {
            Self::Health => health::report(state, head),
            Self::Ready => health::ready(state, head),
            Self::Live => text_response(StatusCode::OK, if head { "" } else { "ok" }),
            Self::Metrics => prometheus_response(if head {
                Bytes::new()
            } else {
                Bytes::from(state.metrics.render_prometheus())
            }),
        }
    }
}

fn classify_request<B>(req: &Request<B>, probes: ListenProbes) -> Route {
    let path = req.uri().path();
    if !path.starts_with('/') {
        return Route::Reject;
    }
    let is_connect = req.method() == Method::CONNECT;
    if is_connect && (is_cl_path(path) || !WsMode::is_extended_connect(req)) {
        return Route::Reject;
    }
    if let Some(probe) = Probe::from_path(path) {
        match probes {
            ListenProbes::Hidden => return Route::NotFound,
            ListenProbes::Serve if matches!(*req.method(), Method::GET | Method::HEAD) => {
                return Route::Probe(probe);
            }
            ListenProbes::Serve => {}
        }
    }
    if is_connect {
        Route::Proxy(Target::WebSocket(WsMode::ExtendedConnect))
    } else if is_cl_path(path) {
        // CL routes take precedence over upgrade headers.
        Route::Proxy(Target::Cl)
    } else if WsMode::is_upgrade(req) {
        Route::Proxy(Target::WebSocket(WsMode::Upgrade))
    } else {
        Route::Proxy(Target::El)
    }
}

fn is_cl_path(path: &str) -> bool {
    let Some(rest) = path.strip_prefix('/') else {
        return false;
    };
    let segment = rest.split_once('/').map_or(rest, |(first, _)| first);
    matches!(
        segment,
        "eth" | "teku" | "prysm" | "nimbus" | "lodestar" | "lighthouse"
    )
}

#[derive(Clone, Copy)]
enum UpstreamProto {
    Http,
    Ws,
}

impl UpstreamProto {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "HTTP",
            Self::Ws => "WS",
        }
    }
}

/// A [`Target`] bound to the configured upstream and connection resources it requires.
#[derive(Clone, Copy)]
enum Forward<'a> {
    Cl(&'a HttpTarget),
    El,
    WebSocket(WsMode, &'a WsTarget, &'a WsConn),
}

impl<'a> Forward<'a> {
    fn resolve(target: Target, conn: &'a Connection) -> Option<Self> {
        Some(match target {
            Target::Cl => Self::Cl(&conn.state.core.cl.as_ref()?.beacon),
            Target::El => Self::El,
            Target::WebSocket(mode) => match (&conn.state.el_ws, &conn.permit) {
                (Some(ws), ConnPermit::Shared(ws_conn)) => Self::WebSocket(mode, ws, ws_conn),
                _ => return None,
            },
        })
    }

    const fn layer_and_proto(self) -> (UpstreamLayer, UpstreamProto) {
        match self {
            Self::Cl(_) => (UpstreamLayer::Cl, UpstreamProto::Http),
            Self::El => (UpstreamLayer::El, UpstreamProto::Http),
            Self::WebSocket(..) => (UpstreamLayer::El, UpstreamProto::Ws),
        }
    }
}

async fn route(
    req: Request<Incoming>,
    state: &ProxyState,
    forward: Forward<'_>,
) -> Response<ResBody> {
    trace!(method = %req.method(), path = req.uri().path(), "routing request");
    match forward {
        Forward::Cl(beacon) => proxy_http(req, state, Some(beacon)).await,
        Forward::El => proxy_http(req, state, None).await,
        Forward::WebSocket(mode, ws, ws_conn) => {
            Box::pin(crate::websocket::upgrade(req, mode, ws, state, ws_conn)).await
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalMock {
    NodeHealth,
    ClSubscription,
    ElSyncing,
}

/// Pure Sans-IO classification of local mock eligibility for HTTP proxy requests.
/// Requests carrying a non-`100-continue` `Expect` header bypass local mocks so
/// upstream can enforce `417 Expectation Failed`.
fn classify_local_mock(
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    mock_eth_syncing: bool,
    cl: Option<&ClProxyOpts>,
) -> Option<LocalMock> {
    let mock = match cl {
        Some(cl)
            if cl.mock_node_health
                && matches!(*method, Method::GET | Method::HEAD)
                && path == "/eth/v1/node/health" =>
        {
            LocalMock::NodeHealth
        }
        Some(cl)
            if cl.mock_subscriptions
                && *method == Method::POST
                && matches!(
                    path,
                    "/eth/v1/validator/prepare_beacon_proposer"
                        | "/eth/v1/validator/beacon_committee_subscriptions"
                        | "/eth/v1/validator/sync_committee_subscriptions"
                ) =>
        {
            LocalMock::ClSubscription
        }
        None if mock_eth_syncing && *method == Method::POST => LocalMock::ElSyncing,
        _ => return None,
    };
    (!has_non_100_expect(headers)).then_some(mock)
}

fn resolve_http_target<'a>(
    method: &Method,
    path: &str,
    state: &'a ProxyState,
    cl_beacon: Option<&'a HttpTarget>,
) -> (&'a HttpTarget, UpstreamLayer, Option<&'static str>) {
    match cl_beacon {
        Some(beacon) => {
            let (target, path_override) = if let Some(mev) = &state.cl_proxy.mev_relay
                && *method == Method::POST
                && path == "/eth/v1/validator/register_validator"
            {
                (mev, Some("/eth/v1/builder/validators"))
            } else {
                (beacon, None)
            };
            (target, UpstreamLayer::Cl, path_override)
        }
        None => (&state.core.el, UpstreamLayer::El, None),
    }
}

async fn proxy_http(
    req: Request<Incoming>,
    state: &ProxyState,
    cl_beacon: Option<&HttpTarget>,
) -> Response<ResBody> {
    let (parts, body) = req.into_parts();
    if has_unsupported_transfer_encoding(&parts.headers) {
        return text_response(StatusCode::NOT_IMPLEMENTED, "unsupported transfer encoding");
    }

    let cl_proxy = cl_beacon.map(|_| &state.cl_proxy);
    let (body, deadline) = match classify_local_mock(
        &parts.method,
        parts.uri.path(),
        &parts.headers,
        state.opts.mock_eth_syncing,
        cl_proxy,
    ) {
        Some(LocalMock::NodeHealth) => return health::node_health(&state.core, parts.uri.query()),
        Some(LocalMock::ClSubscription) => {
            drop(parts);
            let deadline = tokio::time::Instant::now() + state.opts.proxy_timeout;
            if let Err(err) = drain_body(body, MAX_MOCK_DRAIN_BYTES, deadline).await {
                return body_read_error_response(err);
            }
            return raw_json_response(
                StatusCode::OK,
                Bytes::from_static(b"{\"code\":200,\"message\":\"success\"}"),
            );
        }
        Some(LocalMock::ElSyncing) => {
            let deadline = tokio::time::Instant::now() + state.opts.proxy_timeout;
            match collect_prefix_or_stream(body, MAX_MOCK_INSPECT_BYTES, deadline).await {
                Ok(PrefixBody::Complete(bytes)) => {
                    if let Some(mock_res) = try_mock_eth_syncing(&bytes) {
                        return mock_res;
                    }
                    (full_body(bytes), Some(deadline))
                }
                Ok(PrefixBody::Overflow { prefix, rest }) => {
                    (ResBody::prefixed(prefix, rest), Some(deadline))
                }
                Err(err) => return body_read_error_response(err),
            }
        }
        None => (ResBody::incoming(body), None),
    };

    let (target, layer, path_override) =
        resolve_http_target(&parts.method, parts.uri.path(), state, cl_beacon);
    // Select EL transport at dispatch, after any mock body inspection: local replies need
    // no transport lookup, and forwarded requests follow the latest verdict.
    execute_upstream(parts, body, state, target, layer, path_override, deadline).await
}

fn body_read_error_response(err: BodyReadError<hyper::Error>) -> Response<ResBody> {
    match err {
        BodyReadError::TooLarge => {
            text_response(StatusCode::PAYLOAD_TOO_LARGE, "request body exceeds limit")
        }
        BodyReadError::TimedOut => {
            text_response(StatusCode::REQUEST_TIMEOUT, "request body timed out")
        }
        BodyReadError::Body(err) => {
            debug!(error = %err, "failed to read request body");
            text_response(StatusCode::BAD_REQUEST, "failed to read request body")
        }
    }
}

fn try_mock_eth_syncing(bytes: &[u8]) -> Option<Response<ResBody>> {
    match crate::rpc::mock_syncing(bytes) {
        crate::rpc::MockResult::Forward => None,
        crate::rpc::MockResult::Silent => Some(status_response(StatusCode::NO_CONTENT)),
        crate::rpc::MockResult::Reply(body) => {
            Some(raw_json_response(StatusCode::OK, Bytes::from(body)))
        }
    }
}

/// Upstream response framing disposition classified once from `(status, is_head)`
/// after rejecting `1xx` responses.
#[derive(Clone, Copy)]
enum RespFraming {
    /// `204 No Content`: never carries a body; strips `Content-Length` and rejects
    /// unsupported `Transfer-Encoding` codings.
    NoContent,
    /// `205 Reset Content`: MUST NOT carry message content; rejects unsupported
    /// `Transfer-Encoding` and non-zero `Content-Length`, then drains with a 0-byte cap.
    ResetContent,
    /// `304 Not Modified` or `HEAD` (except `204`/`205`): carries no wire body and
    /// may advertise representation `Transfer-Encoding` as metadata (stripped on hop).
    BodylessMetadata,
    /// Normal response carrying a streamed message body.
    Stream,
}

impl RespFraming {
    const fn classify(status: StatusCode, is_head: bool) -> Self {
        match status {
            StatusCode::NO_CONTENT => Self::NoContent,
            StatusCode::RESET_CONTENT => Self::ResetContent,
            StatusCode::NOT_MODIFIED => Self::BodylessMetadata,
            _ if is_head => Self::BodylessMetadata,
            _ => Self::Stream,
        }
    }
}

async fn execute_upstream(
    mut parts: http::request::Parts,
    body: ResBody,
    state: &ProxyState,
    target: &HttpTarget,
    layer: UpstreamLayer,
    path_override: Option<&'static str>,
    deadline: Option<tokio::time::Instant>,
) -> Response<ResBody> {
    let Ok(rewritten) = target
        .upstream
        .rewrite_uri_with_path(parts.uri, path_override)
    else {
        return uri_too_long_response();
    };
    parts.uri = rewritten;
    // Strip hop-by-hop and Connection-nominated headers BEFORE injecting OTel
    // trace context so `Connection: traceparent` cannot strip outgoing spans.
    strip_hop_by_hop(&mut parts.headers);
    // `strip_hop_by_hop` drops `Content-Length` so Hyper recalculates framing,
    // but Hyper's HTTP/1.1 client omits `Content-Length` when `is_end_stream()`.
    // Restore `Content-Length: 0` on bodyless payload methods (matching Hyper's
    // HTTP/2 client and RFC 9110 §8.6) so strict upstreams do not return `411`.
    if body.is_end_stream() && matches!(parts.method, Method::POST | Method::PUT | Method::PATCH) {
        parts
            .headers
            .insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    }
    if state.opts.otel_enabled {
        crate::otel::propagate_context(&mut parts.headers);
    }
    let is_head = parts.method == Method::HEAD;
    parts.extensions.clear();
    // The inbound version (e.g. HTTP/2) must not be forced onto the upstream
    // connection — normalize so the client uses whatever the upstream negotiates
    // (h1 for cleartext, h2 via ALPN for an https upstream).
    parts.version = Version::HTTP_11;
    let upstream_req = Request::from_parts(parts, body);

    let deadline =
        deadline.unwrap_or_else(|| tokio::time::Instant::now() + state.opts.proxy_timeout);
    let resp = match tokio::time::timeout_at(
        deadline,
        target.transport.request(&state.core.client, upstream_req),
    )
    .await
    {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => return bad_gateway(layer, err),
        Err(_) => return bad_gateway(layer, "upstream timeout"),
    };

    let (mut resp_parts, resp_body) = resp.into_parts();
    if resp_parts.status.is_informational() {
        return bad_gateway(layer, "unexpected 1xx upstream response");
    }
    let framing = RespFraming::classify(resp_parts.status, is_head);
    // RFC 9112 §6.1 / §6.3: `304` and non-204/205 `HEAD` responses carry no wire body
    // and may advertise representation transfer codings as metadata (stripped below on
    // the hop boundary); all other responses reject unsupported transfer codings.
    if !matches!(framing, RespFraming::BodylessMetadata)
        && has_unsupported_transfer_encoding(&resp_parts.headers)
    {
        return bad_gateway(layer, "unsupported upstream transfer-encoding");
    }
    // Normalize the upstream hop's version and clear client-side extensions
    // (`ReasonPhrase`, `OnUpgrade`) so HTTP/2 upstreams keep Hyper's HTTP/1.1
    // fast path and HTTP/1.0 upstreams cannot downgrade downstream keep-alive.
    resp_parts.version = Version::HTTP_11;
    resp_parts.extensions.clear();
    sanitize_response_headers(resp_parts.status, &mut resp_parts.headers);
    let body = match framing {
        RespFraming::ResetContent => {
            // RFC 9110 §15.3.6: `205 Reset Content` MUST NOT carry message content,
            // but valid upstreams may frame an empty body as chunked (`0\r\n\r\n`),
            // EOF, or an open H2 stream before `END_STREAM`. Reject non-zero
            // `Content-Length` upfront, then drain with a 0-byte cap (zero-poll on
            // `is_end_stream()`, preserves H1 keep-alive on empty chunked, and
            // rejects any non-empty payload as `502`).
            if resp_parts
                .headers
                .get(http::header::CONTENT_LENGTH)
                .is_some_and(|v| v != "0")
            {
                return bad_gateway(layer, "non-empty 205 upstream response");
            }
            if !resp_body.is_end_stream()
                && let Err(err) = Box::pin(drain_body(resp_body, 0, deadline)).await
            {
                return match err {
                    BodyReadError::TooLarge => {
                        bad_gateway(layer, "non-empty 205 upstream response")
                    }
                    BodyReadError::TimedOut => bad_gateway(layer, "upstream 205 body timeout"),
                    BodyReadError::Body(err) => {
                        bad_gateway(layer, format_args!("upstream 205 body error: {err}"))
                    }
                };
            }
            empty_body()
        }
        RespFraming::NoContent | RespFraming::BodylessMetadata => {
            // Collapse `HEAD` and bodyless statuses unconditionally so downstream
            // never wraps `Incoming` in `StreamBody`, re-inserts `content-length`
            // from an unclosed H2 `204`/`304`, or pipes forbidden `DATA` frames.
            empty_body()
        }
        RespFraming::Stream => ResBody::streaming(
            resp_body,
            response_idle_timeout(
                &resp_parts.headers,
                state.opts.proxy_timeout,
                state.opts.sse_idle_timeout,
            ),
            &state.core.metrics,
            layer,
        ),
    };
    Response::from_parts(resp_parts, body)
}

fn bad_gateway(layer: UpstreamLayer, error: impl std::fmt::Display) -> Response<ResBody> {
    warn!(
        upstream = layer.as_str(),
        proto = UpstreamProto::Http.as_str(),
        %error,
        "upstream proxy error"
    );
    text_response(StatusCode::BAD_GATEWAY, "bad gateway")
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers.get(http::header::CONTENT_TYPE).is_some_and(|v| {
        let bytes = v.as_bytes();
        let media = bytes
            .iter()
            .position(|&b| b == b';')
            .map_or(bytes, |idx| &bytes[..idx]);
        media
            .trim_ascii()
            .eq_ignore_ascii_case(b"text/event-stream")
    })
}

fn response_idle_timeout(
    headers: &HeaderMap,
    proxy_timeout: Duration,
    sse_idle_timeout: Option<Duration>,
) -> Option<Duration> {
    if is_event_stream(headers) {
        sse_idle_timeout
    } else {
        Some(proxy_timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_cl_path() {
        // Positive cases: Standard and client-specific CL prefixes
        assert!(is_cl_path("/eth"));
        assert!(is_cl_path("/eth/"));
        assert!(is_cl_path("/eth/v1/node/syncing"));

        assert!(is_cl_path("/teku"));
        assert!(is_cl_path("/teku/"));
        assert!(is_cl_path("/teku/v1/node/syncing"));

        assert!(is_cl_path("/prysm"));
        assert!(is_cl_path("/prysm/"));
        assert!(is_cl_path("/prysm/v1/node/syncing"));

        assert!(is_cl_path("/nimbus"));
        assert!(is_cl_path("/nimbus/"));
        assert!(is_cl_path("/nimbus/v1/node/syncing"));

        assert!(is_cl_path("/lodestar"));
        assert!(is_cl_path("/lodestar/"));
        assert!(is_cl_path("/lodestar/v1/node/syncing"));

        assert!(is_cl_path("/lighthouse"));
        assert!(is_cl_path("/lighthouse/"));
        assert!(is_cl_path("/lighthouse/v1/node/syncing"));

        // Negative cases
        assert!(!is_cl_path("/"));
        assert!(!is_cl_path(""));
        assert!(!is_cl_path("/healthz"));
        assert!(!is_cl_path("/readyz"));
        assert!(!is_cl_path("/livez"));
        assert!(!is_cl_path("/lighthousestuff"));
        assert!(!is_cl_path("/prys"));
        assert!(!is_cl_path("eth"));
    }

    #[test]
    fn routing_preserves_probe_and_cl_precedence() {
        for (path, probe) in [
            ("/healthz", Probe::Health),
            ("/readyz", Probe::Ready),
            ("/livez", Probe::Live),
            ("/metrics", Probe::Metrics),
        ] {
            for method in [
                Method::GET,
                Method::HEAD,
                Method::POST,
                Method::PUT,
                Method::DELETE,
                Method::OPTIONS,
                Method::CONNECT,
            ] {
                let is_probe_method = matches!(method, Method::GET | Method::HEAD);
                let is_connect = method == Method::CONNECT;
                let mut req = Request::builder()
                    .method(method)
                    .uri(format!("{path}?check=1"))
                    .body(())
                    .unwrap();
                let expected = if is_probe_method {
                    Route::Probe(probe)
                } else if is_connect {
                    Route::Reject
                } else {
                    Route::Proxy(Target::El)
                };
                assert_eq!(classify_request(&req, ListenProbes::Serve), expected);
                assert_eq!(
                    classify_request(&req, ListenProbes::Hidden),
                    if is_connect {
                        Route::Reject
                    } else {
                        Route::NotFound
                    }
                );
                if is_connect {
                    *req.version_mut() = Version::HTTP_2;
                    req.extensions_mut()
                        .insert(hyper::ext::Protocol::from_static("websocket"));
                    assert_eq!(
                        classify_request(&req, ListenProbes::Serve),
                        Route::Proxy(Target::WebSocket(WsMode::ExtendedConnect))
                    );
                    assert_eq!(
                        classify_request(&req, ListenProbes::Hidden),
                        Route::NotFound
                    );
                } else {
                    req.headers_mut()
                        .insert("connection", "keep-alive, Upgrade".parse().unwrap());
                    req.headers_mut()
                        .insert("upgrade", "WebSocket".parse().unwrap());
                    assert_eq!(
                        classify_request(&req, ListenProbes::Serve),
                        if is_probe_method {
                            expected
                        } else {
                            // Non-GET H1 upgrades are rejected early in `WsMode::response`.
                            Route::Proxy(Target::WebSocket(WsMode::Upgrade))
                        }
                    );
                    assert_eq!(
                        classify_request(&req, ListenProbes::Hidden),
                        Route::NotFound
                    );
                }
            }
        }
        for path in ["/eth", "/eth/v1/node/health", "/lighthouse/peers"] {
            let req = Request::builder()
                .method(Method::GET)
                .uri(path)
                .header("connection", "upgrade")
                .header("upgrade", "websocket")
                .body(())
                .unwrap();
            assert_eq!(
                classify_request(&req, ListenProbes::Serve),
                Route::Proxy(Target::Cl)
            );
            assert_eq!(
                classify_request(&req, ListenProbes::Hidden),
                Route::Proxy(Target::Cl)
            );

            let mut connect_req = Request::builder()
                .version(Version::HTTP_2)
                .method(Method::CONNECT)
                .uri(path)
                .header("connection", "upgrade")
                .header("upgrade", "websocket")
                .body(())
                .unwrap();
            connect_req
                .extensions_mut()
                .insert(hyper::ext::Protocol::from_static("websocket"));
            assert_eq!(
                classify_request(&connect_req, ListenProbes::Serve),
                Route::Reject
            );
        }
        // Origin-form `CONNECT /` with HTTP/1.1 Upgrade headers (and non-websocket
        // HTTP/2 CONNECT + Upgrade headers) must still be rejected as `Route::Reject`.
        for version in [Version::HTTP_10, Version::HTTP_11, Version::HTTP_2] {
            let mut bad_connect = Request::builder()
                .version(version)
                .method(Method::CONNECT)
                .uri("/")
                .header("connection", "Upgrade")
                .header("upgrade", "websocket")
                .body(())
                .unwrap();
            if version == Version::HTTP_2 {
                bad_connect
                    .extensions_mut()
                    .insert(hyper::ext::Protocol::from_static("other"));
            }
            assert_eq!(
                classify_request(&bad_connect, ListenProbes::Serve),
                Route::Reject
            );
        }

        let root_get = Request::builder()
            .method(Method::GET)
            .uri("/")
            .body(())
            .unwrap();
        assert_eq!(
            classify_request(&root_get, ListenProbes::Serve),
            Route::Proxy(Target::El)
        );

        let root_ws = Request::builder()
            .method(Method::GET)
            .uri("/")
            .header("connection", "keep-alive, Upgrade")
            .header("upgrade", "WebSocket")
            .body(())
            .unwrap();
        assert_eq!(
            classify_request(&root_ws, ListenProbes::Serve),
            Route::Proxy(Target::WebSocket(WsMode::Upgrade))
        );

        let asterisk = Request::builder()
            .method(Method::OPTIONS)
            .uri("*")
            .body(())
            .unwrap();
        assert_eq!(
            classify_request(&asterisk, ListenProbes::Serve),
            Route::Reject
        );
    }

    #[tokio::test]
    async fn test_try_mock_eth_syncing() {
        // Single eth_syncing request
        let req = r#"{"jsonrpc":"2.0","method":"eth_syncing","params":[],"id":100}"#;
        let res = try_mock_eth_syncing(req.as_bytes()).unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(res.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(body, r#"{"jsonrpc":"2.0","id":100,"result":false}"#);

        // Non-eth_syncing request should return None
        let req = r#"{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":101}"#;
        assert!(try_mock_eth_syncing(req.as_bytes()).is_none());

        // Notification eth_syncing returns 204 No Content with an empty body and no headers
        for notif in [
            r#"{"jsonrpc":"2.0","method":"eth_syncing"}"#,
            r#"[{"jsonrpc":"2.0","method":"eth_syncing"}]"#,
        ] {
            let res = try_mock_eth_syncing(notif.as_bytes()).unwrap();
            assert_eq!(res.status(), StatusCode::NO_CONTENT);
            assert!(res.body().is_end_stream());
            assert!(res.headers().is_empty());
        }

        // Batch eth_syncing request
        let batch = r#"[{"jsonrpc":"2.0","method":"eth_syncing","params":[],"id":1}]"#;
        let res = try_mock_eth_syncing(batch.as_bytes()).unwrap();
        let body = http_body_util::BodyExt::collect(res.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(body, r#"[{"jsonrpc":"2.0","id":1,"result":false}]"#);
    }

    #[test]
    fn response_idle_timeout_distinguishes_event_streams_and_disabled() {
        let proxy_timeout = Duration::from_secs(60);
        let sse_timeout = Some(Duration::from_secs(900));

        let mut plain = HeaderMap::new();
        assert_eq!(
            response_idle_timeout(&plain, proxy_timeout, sse_timeout),
            Some(proxy_timeout)
        );
        plain.insert("content-type", "application/json".parse().unwrap());
        assert_eq!(
            response_idle_timeout(&plain, proxy_timeout, sse_timeout),
            Some(proxy_timeout)
        );

        for ct in [
            "text/event-stream",
            "text/event-stream; charset=utf-8",
            "Text/Event-Stream ;charset=UTF-8",
        ] {
            let mut sse = HeaderMap::new();
            sse.insert("content-type", ct.parse().unwrap());
            assert_eq!(
                response_idle_timeout(&sse, proxy_timeout, sse_timeout),
                sse_timeout,
                "ct={ct}"
            );
            assert_eq!(
                response_idle_timeout(&sse, proxy_timeout, None),
                None,
                "ct={ct} disabled"
            );
        }
    }

    #[test]
    fn sanitize_before_idle_timeout_prevents_connection_nominated_sse_spoofing() {
        let mut headers = HeaderMap::new();
        headers.insert("connection", "content-type".parse().unwrap());
        headers.insert("content-type", "text/event-stream".parse().unwrap());
        sanitize_response_headers(StatusCode::OK, &mut headers);
        assert_eq!(
            response_idle_timeout(
                &headers,
                Duration::from_secs(60),
                Some(Duration::from_secs(900)),
            ),
            Some(Duration::from_secs(60))
        );
    }

    #[tokio::test]
    async fn connection_keeps_http_only_lifecycle_free_and_bypasses_unlimited_conn_limit() {
        use clap::Parser;

        // HTTP-only server (`--el-ws-url` omitted) keeps `ConnPermit::Owned` without
        // cloning `Lifecycle` per connection.
        let http_only = crate::Config::parse_from([
            "ethonyx",
            "--listen",
            "127.0.0.1:0",
            "--el-http-url",
            "http://127.0.0.1:8545",
            "--trust-upstream",
            "--max-connections",
            "1",
        ])
        .parse_validated()
        .unwrap();
        let (http_state, _) = ProxyState::start(
            http_only.core,
            http_only.mode.into_proxy().unwrap(),
            crate::metrics::ServerMetrics::disabled(),
        )
        .await
        .unwrap();
        let http_permit = http_state.try_acquire_permit().unwrap();
        let (_tx2, lc2, drain2) = crate::lifecycle::channel();
        let http_conn = Connection::new(
            http_state,
            &lc2,
            "127.0.0.1:12346".parse().unwrap(),
            http_permit,
            ListenProbes::Serve,
        );
        drop(lc2);
        tokio::time::timeout(Duration::from_millis(100), drain2.wait())
            .await
            .expect("HTTP-only Connection must not retain a Lifecycle token");
        assert!(Forward::resolve(Target::WebSocket(WsMode::Upgrade), &http_conn).is_none());

        // Unlimited `--max-connections 0` bypasses the semaphore completely.
        let unlimited = crate::Config::parse_from([
            "ethonyx",
            "--listen",
            "127.0.0.1:0",
            "--el-http-url",
            "http://127.0.0.1:8545",
            "--trust-upstream",
            "--max-connections",
            "0",
        ])
        .parse_validated()
        .unwrap();
        let (unlimited_state, _) = ProxyState::start(
            unlimited.core,
            unlimited.mode.into_proxy().unwrap(),
            crate::metrics::ServerMetrics::disabled(),
        )
        .await
        .unwrap();
        assert_eq!(unlimited_state.conn_limit.max(), None);
        assert_eq!(unlimited_state.conn_limit.available_permits(), None);
        let _u1 = unlimited_state.try_acquire_permit().unwrap();
        let _u2 = unlimited_state.conn_limit.acquire().await.unwrap();
    }

    #[tokio::test]
    async fn probes_match_head_headers_and_skip_bodies() {
        use clap::Parser;

        let cfg = crate::Config::parse_from([
            "ethonyx",
            "--listen",
            "127.0.0.1:0",
            "--el-http-url",
            "http://127.0.0.1:8545",
            "--trust-upstream",
        ]);
        let parsed = cfg.parse_validated().unwrap();
        let (state, _) = CoreState::start(parsed.core, crate::metrics::ServerMetrics::disabled())
            .await
            .unwrap();
        state.metrics.inc_saturated();

        for (head, has_body) in [(false, true), (true, false)] {
            let res = Probe::Metrics.response(head, &state);
            assert_eq!(res.status(), StatusCode::OK);
            assert_eq!(
                res.headers()[http::header::CONTENT_TYPE],
                "text/plain; version=0.0.4; charset=utf-8"
            );
            assert_eq!(res.body().is_end_stream(), !has_body, "head={head}");
        }

        // Every probe answers `HEAD` with the status and headers of its `GET` and no body.
        for probe in [Probe::Health, Probe::Ready, Probe::Live, Probe::Metrics] {
            let get = probe.response(false, &state);
            let head = probe.response(true, &state);
            assert_eq!(head.status(), get.status(), "{probe:?}");
            assert_eq!(head.headers(), get.headers(), "{probe:?}");
            assert!(!get.body().is_end_stream(), "{probe:?}");
            assert!(head.body().is_end_stream(), "{probe:?}");
        }
    }

    #[tokio::test]
    async fn dispatch_admin_serves_only_probes_and_strips_h2_head_bodies() {
        use clap::Parser;

        let parsed = crate::Config::parse_from([
            "ethonyx",
            "--listen",
            "127.0.0.1:0",
            "--el-http-url",
            "http://127.0.0.1:8545",
            "--trust-upstream",
        ])
        .parse_validated()
        .unwrap();
        let (state, _) = CoreState::start(parsed.core, crate::metrics::ServerMetrics::disabled())
            .await
            .unwrap();
        state.metrics.inc_saturated();

        // GET/HEAD probes (including query strings) succeed on H1 and H2.
        for path in ["/livez", "/readyz?foo=bar", "/healthz", "/metrics"] {
            for version in [Version::HTTP_11, Version::HTTP_2] {
                let get_req = Request::builder()
                    .version(version)
                    .method(Method::GET)
                    .uri(path)
                    .body(())
                    .unwrap();
                let get_resp = dispatch_admin(&state, &get_req);
                assert_eq!(get_resp.status(), StatusCode::OK, "{path} {version:?}");
                assert!(!get_resp.body().is_end_stream());

                let head_req = Request::builder()
                    .version(version)
                    .method(Method::HEAD)
                    .uri(path)
                    .body(())
                    .unwrap();
                let head_resp = dispatch_admin(&state, &head_req);
                assert_eq!(head_resp.status(), StatusCode::OK, "{path} {version:?}");
                assert!(head_resp.body().is_end_stream());
            }
        }

        // Non-GET/HEAD on probe paths -> 405 Method Not Allowed with `Allow: GET, HEAD`.
        for method in [Method::POST, Method::PUT, Method::DELETE, Method::OPTIONS] {
            let req = Request::builder()
                .method(method)
                .uri("/livez")
                .body(())
                .unwrap();
            let resp = dispatch_admin(&state, &req);
            assert_eq!(
                resp.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "{}",
                req.method()
            );
            assert_eq!(resp.headers()[http::header::ALLOW], "GET, HEAD");
        }

        // CONNECT and non-origin-form targets -> 400 Bad Request; H2 HEAD strips body.
        for (method, uri, version, expect_empty_body) in [
            (Method::CONNECT, "/livez", Version::HTTP_11, false),
            (Method::OPTIONS, "*", Version::HTTP_11, false),
            (Method::HEAD, "*", Version::HTTP_11, false),
            (Method::HEAD, "*", Version::HTTP_2, true),
        ] {
            let req = Request::builder()
                .version(version)
                .method(method)
                .uri(uri)
                .body(())
                .unwrap();
            let resp = dispatch_admin(&state, &req);
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            assert_eq!(resp.body().is_end_stream(), expect_empty_body);
        }

        // Unknown / proxy paths -> 404 Not Found; H2 HEAD strips body while H1 keeps Content-Length.
        for (method, uri, version, expect_empty_body) in [
            (Method::POST, "/", Version::HTTP_11, false),
            (Method::GET, "/eth/v1/node/health", Version::HTTP_11, false),
            (Method::HEAD, "/unknown", Version::HTTP_11, false),
            (Method::HEAD, "/unknown", Version::HTTP_2, true),
        ] {
            let req = Request::builder()
                .version(version)
                .method(method)
                .uri(uri)
                .body(())
                .unwrap();
            let resp = dispatch_admin(&state, &req);
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
            assert_eq!(resp.body().is_end_stream(), expect_empty_body);
        }
    }

    #[tokio::test]
    async fn classify_local_mock_and_resolve_http_target_cover_all_branches() {
        use clap::Parser;

        let parsed = crate::Config::parse_from([
            "ethonyx",
            "--listen",
            "127.0.0.1:0",
            "--el-http-url",
            "http://127.0.0.1:8545",
            "--cl-beacon-url",
            "http://127.0.0.1:5052",
            "--cl-mev-relay-url",
            "http://127.0.0.1:18550",
            "--mock-eth-syncing",
            "--mock-cl-node-health",
            "--mock-cl-subscriptions",
            "--trust-upstream",
        ])
        .parse_validated()
        .unwrap();
        let (state, _) = ProxyState::start(
            parsed.core,
            parsed.mode.into_proxy().unwrap(),
            crate::metrics::ServerMetrics::disabled(),
        )
        .await
        .unwrap();
        let cl_beacon = &state
            .core
            .cl
            .as_ref()
            .expect("CL must be configured")
            .beacon;
        let cl_proxy = &state.cl_proxy;
        let empty = HeaderMap::new();
        let mut expect_100 = HeaderMap::new();
        expect_100.insert(http::header::EXPECT, "100-continue".parse().unwrap());
        let mut expect_other = HeaderMap::new();
        expect_other.insert(http::header::EXPECT, "custom-token".parse().unwrap());

        // Local mock classification across CL node health, CL subscriptions, and EL syncing.
        for method in [Method::GET, Method::HEAD] {
            assert_eq!(
                classify_local_mock(&method, "/eth/v1/node/health", &empty, true, Some(cl_proxy)),
                Some(LocalMock::NodeHealth)
            );
            assert_eq!(
                classify_local_mock(
                    &method,
                    "/eth/v1/node/health",
                    &expect_100,
                    true,
                    Some(cl_proxy)
                ),
                Some(LocalMock::NodeHealth)
            );
            assert_eq!(
                classify_local_mock(
                    &method,
                    "/eth/v1/node/health",
                    &expect_other,
                    true,
                    Some(cl_proxy)
                ),
                None
            );
        }
        assert_eq!(
            classify_local_mock(
                &Method::POST,
                "/eth/v1/node/health",
                &empty,
                true,
                Some(cl_proxy)
            ),
            None
        );
        for path in [
            "/eth/v1/validator/prepare_beacon_proposer",
            "/eth/v1/validator/beacon_committee_subscriptions",
            "/eth/v1/validator/sync_committee_subscriptions",
        ] {
            assert_eq!(
                classify_local_mock(&Method::POST, path, &empty, true, Some(cl_proxy)),
                Some(LocalMock::ClSubscription)
            );
            assert_eq!(
                classify_local_mock(&Method::POST, path, &expect_other, true, Some(cl_proxy)),
                None
            );
            assert_eq!(
                classify_local_mock(&Method::GET, path, &empty, true, Some(cl_proxy)),
                None
            );
        }
        assert_eq!(
            classify_local_mock(&Method::POST, "/", &empty, true, None),
            Some(LocalMock::ElSyncing)
        );
        assert_eq!(
            classify_local_mock(&Method::POST, "/", &expect_100, true, None),
            Some(LocalMock::ElSyncing)
        );
        assert_eq!(
            classify_local_mock(&Method::POST, "/", &expect_other, true, None),
            None
        );
        assert_eq!(
            classify_local_mock(&Method::POST, "/", &empty, false, None),
            None
        );
        assert_eq!(
            classify_local_mock(&Method::GET, "/", &empty, true, None),
            None
        );

        // HTTP target resolution: MEV relay rewrite on POST register_validator only;
        // Beacon on all other CL methods/paths; EL when cl is None.
        let (target, layer, override_path) = resolve_http_target(
            &Method::POST,
            "/eth/v1/validator/register_validator",
            &state,
            Some(cl_beacon),
        );
        assert!(std::ptr::eq(target, cl_proxy.mev_relay.as_ref().unwrap()));
        assert_eq!(layer, UpstreamLayer::Cl);
        assert_eq!(override_path, Some("/eth/v1/builder/validators"));

        let (target, layer, override_path) = resolve_http_target(
            &Method::GET,
            "/eth/v1/validator/register_validator",
            &state,
            Some(cl_beacon),
        );
        assert!(std::ptr::eq(target, cl_beacon));
        assert_eq!(layer, UpstreamLayer::Cl);
        assert_eq!(override_path, None);

        let (target, layer, override_path) = resolve_http_target(
            &Method::POST,
            "/eth/v1/beacon/blocks",
            &state,
            Some(cl_beacon),
        );
        assert!(std::ptr::eq(target, cl_beacon));
        assert_eq!(layer, UpstreamLayer::Cl);
        assert_eq!(override_path, None);

        let (target, layer, override_path) = resolve_http_target(&Method::POST, "/", &state, None);
        assert!(std::ptr::eq(target, &state.core.el));
        assert_eq!(layer, UpstreamLayer::El);
        assert_eq!(override_path, None);

        // Disabled CL mocks and absent MEV relay fall through to Beacon without mocking.
        let default_cl = crate::Config::parse_from([
            "ethonyx",
            "--listen",
            "127.0.0.1:0",
            "--el-http-url",
            "http://127.0.0.1:8545",
            "--cl-beacon-url",
            "http://127.0.0.1:5052",
            "--trust-upstream",
        ])
        .parse_validated()
        .unwrap();
        let (default_state, _) = ProxyState::start(
            default_cl.core,
            default_cl.mode.into_proxy().unwrap(),
            crate::metrics::ServerMetrics::disabled(),
        )
        .await
        .unwrap();
        let plain_beacon = &default_state
            .core
            .cl
            .as_ref()
            .expect("CL must be configured")
            .beacon;
        let plain_proxy = &default_state.cl_proxy;
        assert_eq!(
            classify_local_mock(
                &Method::GET,
                "/eth/v1/node/health",
                &empty,
                false,
                Some(plain_proxy),
            ),
            None
        );
        assert_eq!(
            classify_local_mock(
                &Method::POST,
                "/eth/v1/validator/prepare_beacon_proposer",
                &empty,
                false,
                Some(plain_proxy),
            ),
            None
        );
        let (target, layer, override_path) = resolve_http_target(
            &Method::POST,
            "/eth/v1/validator/register_validator",
            &default_state,
            Some(plain_beacon),
        );
        assert!(std::ptr::eq(target, plain_beacon));
        assert_eq!(layer, UpstreamLayer::Cl);
        assert_eq!(override_path, None);
    }
}

//! The Model Context Protocol, served on each `--mcp-listen` endpoint:
//! tools that let an agent run commands and handle files in the sandbox.
//!
//! The transport is MCP's Streamable HTTP at [`PATH`], without sessions or
//! server-initiated messages: every request gets one JSON response. Both
//! eras of the protocol are served. A request whose `_meta` names its
//! protocol version is served as 2026-07-28 specifies; `initialize` starts
//! the handshake of the 2025 revisions.

mod tools;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde_json::{Map, Value, json};

use crate::Daemon;
use crate::auth::Token;
use crate::listen::{Acceptor, ConnectionLimit, Guarded, Timeout, Tracked};

/// Where the MCP endpoint is served.
pub const PATH: &str = "/mcp";

const MODERN: &str = "2026-07-28";
/// Revisions that start with `initialize`, newest first.
const LEGACY: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];

/// Large enough for a `write_file` of several MiB, base64 included.
const MAX_BODY: usize = 16 << 20;
/// How long a connection may sit with no request open.
const IDLE: Duration = Duration::from_secs(300);

const META_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const META_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const META_SERVER: &str = "io.modelcontextprotocol/serverInfo";

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const HEADER_MISMATCH: i64 = -32020;
const UNSUPPORTED_VERSION: i64 = -32022;

const INSTRUCTIONS: &str = "Tools for the sandbox this server runs in. `run` starts a shell command and waits up to \
`wait_seconds` for it; a command still running then keeps running in the background, and `read_output` continues \
from the returned `next_offset`. Paths are relative to the sandbox's root directory.";

pub async fn serve(
    acceptor: Acceptor,
    daemon: Arc<Daemon>,
    token: Token,
    limit: ConnectionLimit,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
    use tower::Service as _;

    let app = Router::new()
        .route(PATH, post(handle).get(not_allowed).delete(not_allowed))
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(token, guard))
        .with_state(daemon);
    let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
    builder.http1().timer(TokioTimer::new()).header_read_timeout(IDLE);
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(Some(Duration::from_secs(20)))
        .keep_alive_timeout(Duration::from_secs(10));
    let graceful = hyper_util::server::graceful::GracefulShutdown::new();
    tokio::pin!(shutdown);
    loop {
        let (conn, slot) = tokio::select! {
            c = limit.accept(|| acceptor.accept()) => c,
            () = &mut shutdown => break,
        };
        let conn = Guarded::new(conn, slot, Timeout::Http(Some(IDLE)), Some(IDLE));
        let app = app.clone();
        let streams = conn.streams();
        let service = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
            let open = Some(streams.open());
            let response = app.clone().call(req.map(Body::new));
            async move {
                let response = response.await?;
                Ok::<_, std::convert::Infallible>(response.map(|body| Body::new(Tracked::new(body, open))))
            }
        });
        let conn = graceful.watch(builder.serve_connection(TokioIo::new(conn), service).into_owned());
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                tracing::debug!(error = %e, "MCP connection ended with an error");
            }
        });
    }
    graceful.shutdown().await;
    Ok(())
}

/// Checks the bearer token, and refuses browser requests where no token
/// guards the endpoint: a web page could otherwise reach a local listener
/// through DNS rebinding.
async fn guard(State(token): State<Token>, req: Request, next: Next) -> Response {
    if !token.enabled() {
        if req.headers().contains_key(header::ORIGIN) {
            return error(StatusCode::FORBIDDEN, Value::Null, INVALID_REQUEST, "browser origins need a bearer token");
        }
        return next.run(req).await;
    }
    let authorization = req.headers().get_all(header::AUTHORIZATION).iter().filter_map(|v| v.to_str().ok());
    if token.authorized(authorization, []) {
        return next.run(req).await;
    }
    let mut resp = error(StatusCode::UNAUTHORIZED, Value::Null, INVALID_REQUEST, "missing or invalid bearer token");
    resp.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    resp
}

/// No server-initiated stream and no session to end.
async fn not_allowed() -> Response {
    (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response()
}

async fn handle(State(daemon): State<Arc<Daemon>>, headers: HeaderMap, body: Bytes) -> Response {
    let message = match serde_json::from_slice::<Value>(&body) {
        Ok(Value::Object(m)) => m,
        Ok(Value::Array(_)) => {
            return error(StatusCode::BAD_REQUEST, Value::Null, INVALID_REQUEST, "batches are not supported");
        }
        Ok(_) => return error(StatusCode::BAD_REQUEST, Value::Null, INVALID_REQUEST, "expected a JSON-RPC message"),
        Err(e) => return error(StatusCode::BAD_REQUEST, Value::Null, PARSE_ERROR, &format!("invalid JSON: {e}")),
    };
    let method = message.get("method").and_then(Value::as_str);
    if message.get("id").is_some_and(|id| !id.is_string() && !id.is_number()) {
        return error(StatusCode::BAD_REQUEST, Value::Null, INVALID_REQUEST, "id must be a string or a number");
    }
    let Some(id) = message.get("id").cloned() else {
        // Notifications, and responses to requests this server never sends.
        return match method.is_some() || message.contains_key("result") || message.contains_key("error") {
            true => StatusCode::ACCEPTED.into_response(),
            false => error(StatusCode::BAD_REQUEST, Value::Null, INVALID_REQUEST, "expected a request or notification"),
        };
    };
    let Some(method) = method else {
        return error(StatusCode::BAD_REQUEST, id, INVALID_REQUEST, "a request needs a method");
    };
    let params = match message.get("params") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(p)) => p.clone(),
        Some(_) => return error(StatusCode::BAD_REQUEST, id, INVALID_PARAMS, "params must be an object"),
    };
    let modern = params.get("_meta").and_then(|m| m.get(META_VERSION)).is_some();
    let outcome = match modern {
        true => modern_request(&daemon, &headers, method, &params).await,
        false => legacy_request(&daemon, &headers, method, &params).await,
    };
    match outcome {
        Ok(mut result) => {
            if modern {
                result.insert("resultType".into(), "complete".into());
                result.insert("_meta".into(), json!({ META_SERVER: server_info() }));
            }
            let body = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            (StatusCode::OK, [(header::CONTENT_TYPE, "application/json")], body.to_string()).into_response()
        }
        Err(e) => {
            // The 2025 revisions answer JSON-RPC errors with 200, and their
            // clients treat other statuses as transport failures; only an
            // unsupported version header gets 400.
            let status = match modern || e.code == UNSUPPORTED_VERSION {
                true => e.status,
                false => StatusCode::OK,
            };
            error_with(status, id, e.code, &e.message, e.data)
        }
    }
}

/// A JSON-RPC error and the HTTP status 2026-07-28 gives it.
struct RpcError {
    status: StatusCode,
    code: i64,
    message: String,
    data: Option<Value>,
}

impl RpcError {
    fn new(status: StatusCode, code: i64, message: impl Into<String>) -> Self {
        RpcError { status, code, message: message.into(), data: None }
    }

    fn unsupported(requested: &str) -> Self {
        let supported: Vec<&str> = std::iter::once(MODERN).chain(LEGACY).collect();
        RpcError {
            data: Some(json!({ "supported": supported, "requested": requested })),
            ..Self::new(StatusCode::BAD_REQUEST, UNSUPPORTED_VERSION, "unsupported protocol version")
        }
    }

    fn mismatch(header: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, HEADER_MISMATCH, format!("the {header} header does not match the request"))
    }

    fn unknown_method(method: &str) -> Self {
        Self::new(StatusCode::NOT_FOUND, METHOD_NOT_FOUND, format!("unknown method {method:?}"))
    }
}

type Outcome = Result<Map<String, Value>, RpcError>;

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// A 2026-07-28 request: its version in `_meta`, matched by the headers.
async fn modern_request(daemon: &Daemon, headers: &HeaderMap, method: &str, params: &Map<String, Value>) -> Outcome {
    let meta = params.get("_meta").and_then(Value::as_object);
    let version = meta.and_then(|m| m.get(META_VERSION)).and_then(Value::as_str).unwrap_or_default();
    if version != MODERN {
        return Err(RpcError::unsupported(version));
    }
    if header_value(headers, "mcp-protocol-version") != Some(version) {
        return Err(RpcError::mismatch("MCP-Protocol-Version"));
    }
    if header_value(headers, "mcp-method") != Some(method) {
        return Err(RpcError::mismatch("Mcp-Method"));
    }
    if !meta.is_some_and(|m| m.get(META_CAPABILITIES).is_some_and(Value::is_object)) {
        return Err(RpcError::new(StatusCode::BAD_REQUEST, INVALID_PARAMS, format!("_meta needs {META_CAPABILITIES}")));
    }
    match method {
        "server/discover" => Ok(object(json!({
            "supportedVersions": [MODERN],
            "capabilities": { "tools": {} },
            "instructions": INSTRUCTIONS,
            "ttlMs": 0,
            "cacheScope": "public",
        }))),
        "tools/list" => Ok(object(json!({ "tools": tools::list(), "ttlMs": 0, "cacheScope": "public" }))),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or_default();
            if header_value(headers, "mcp-name").map(decode_header) != Some(name.into()) {
                return Err(RpcError::mismatch("Mcp-Name"));
            }
            call(daemon, params).await
        }
        _ => Err(RpcError::unknown_method(method)),
    }
}

/// A request of the 2025 revisions, which open with `initialize`.
async fn legacy_request(daemon: &Daemon, headers: &HeaderMap, method: &str, params: &Map<String, Value>) -> Outcome {
    if let Some(v) = header_value(headers, "mcp-protocol-version").filter(|v| !LEGACY.contains(v)) {
        return Err(RpcError::unsupported(v));
    }
    match method {
        "initialize" => {
            let requested = params.get("protocolVersion").and_then(Value::as_str).unwrap_or_default();
            let version = LEGACY.into_iter().find(|v| *v == requested).unwrap_or(LEGACY[0]);
            Ok(object(json!({
                "protocolVersion": version,
                "capabilities": { "tools": {} },
                "serverInfo": server_info(),
                "instructions": INSTRUCTIONS,
            })))
        }
        "ping" => Ok(Map::new()),
        "tools/list" => Ok(object(json!({ "tools": tools::list() }))),
        "tools/call" => call(daemon, params).await,
        _ => Err(RpcError::unknown_method(method)),
    }
}

async fn call(daemon: &Daemon, params: &Map<String, Value>) -> Outcome {
    let name = params.get("name").and_then(Value::as_str).unwrap_or_default();
    let arguments = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
    match tools::call(daemon, name, arguments).await {
        Some(result) => Ok(result),
        None => Err(RpcError::new(StatusCode::OK, INVALID_PARAMS, format!("unknown tool {name:?}"))),
    }
}

/// A header value, decoding the `=?base64?...?=` form clients use for
/// values that are not plain ASCII.
fn decode_header(v: &str) -> String {
    use base64::Engine as _;
    v.strip_prefix("=?base64?")
        .and_then(|rest| rest.strip_suffix("?="))
        .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64).ok())
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_else(|| v.to_string())
}

fn server_info() -> Value {
    json!({ "name": "axed", "title": "AXE", "version": env!("CARGO_PKG_VERSION") })
}

fn object(v: Value) -> Map<String, Value> {
    match v {
        Value::Object(m) => m,
        _ => Map::new(),
    }
}

fn error(status: StatusCode, id: Value, code: i64, message: &str) -> Response {
    error_with(status, id, code, message, None)
}

fn error_with(status: StatusCode, id: Value, code: i64, message: &str, data: Option<Value>) -> Response {
    let mut error = json!({ "code": code, "message": message });
    if let Some(data) = data {
        error["data"] = data;
    }
    let body = json!({ "jsonrpc": "2.0", "id": id, "error": error });
    (status, [(header::CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

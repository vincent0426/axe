//! The Agent Sandbox filesystem and runtime REST API (`/v1/files`,
//! `/v1/health`, `/v1/metadata`), wire-compatible with sandboxd.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use axe::Error;
use axe::fs::{Entry, ExtractLimits, Kind, ListLimits, Opened, Transfer, WriteMode};
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, Version, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use futures::{Stream, StreamExt, TryStreamExt};
use serde::Serialize;
use tokio::net::TcpListener;

use super::sendfile;
use crate::Daemon;
use crate::auth::{TOKEN_HEADER, Token};
use crate::fileio::{self, Sink, blocking};
use crate::listen::{ConnectionLimit, Tracked};
use crate::timefmt::rfc3339;

/// sandboxd's cap on a recursive listing. A flat listing has none.
const MAX_RECURSIVE_ENTRIES: usize = 10_000;
/// Bounds the names a listing returns, which grow with depth squared.
const MAX_LIST_NAME_BYTES: usize = 32 << 20;
const DOWNLOAD_CHUNK: usize = 1 << 20;
const EXTRACT_LIMITS: ExtractLimits = ExtractLimits { max_entries: 100_000, max_bytes: 1 << 30 };

/// Serves the REST API until `shutdown`, then lets open requests finish.
///
/// hyper's header-read timeout, set to `--http-idle-timeout`, starts each
/// time an HTTP/1 connection waits for a request, so it closes idle
/// keep-alive connections and clients that trickle headers alike, and never
/// interrupts a request being processed. A connection with no request open
/// that receives nothing but HTTP/2 keepalive for the same span is closed
/// too. Stuck writes and stalled uploads time out after the same span.
pub async fn serve(
    listener: TcpListener,
    daemon: Arc<Daemon>,
    token: Token,
    limit: ConnectionLimit,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
    use tower::Service as _;

    let idle = daemon.agent_sandbox.idle_timeout;
    let app = Router::new()
        .route("/v1/health", any(health))
        .route("/readyz", any(health))
        .route("/v1/metadata", any(metadata))
        .route("/v1/files", any(files))
        .route("/v1/files/", any(files))
        .route("/v1/files/{*path}", any(files))
        .fallback(|| async { go_error(StatusCode::NOT_FOUND, "404 page not found") })
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn_with_state(token, authenticate))
        .with_state(daemon);
    let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
    // Queued writes keep body chunks intact by pointer, which sendfile's
    // placeholders rely on.
    builder.http1().timer(TokioTimer::new()).header_read_timeout(idle).writev(true);
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(Some(Duration::from_secs(20)))
        .keep_alive_timeout(Duration::from_secs(10));
    let listener = sendfile::Listener { tcp: listener, limit, idle };
    let graceful = hyper_util::server::graceful::GracefulShutdown::new();
    tokio::pin!(shutdown);
    loop {
        let (conn, regions) = tokio::select! {
            c = listener.accept() => c,
            () = &mut shutdown => break,
        };
        let app = app.clone();
        let streams = conn.streams();
        let service = hyper::service::service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
            req.extensions_mut().insert(regions.clone());
            let open = Some(streams.open());
            let response = app.clone().call(req.map(Body::new));
            async move {
                let response = response.await?;
                Ok::<_, std::convert::Infallible>(response.map(|body| Body::new(Tracked::new(body, open))))
            }
        });
        let conn = builder.serve_connection(TokioIo::new(conn), service).into_owned();
        let conn = graceful.watch(conn);
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                tracing::debug!(error = %e, "REST connection ended with an error");
            }
        });
    }
    graceful.shutdown().await;
    Ok(())
}

struct ApiError(StatusCode, &'static str, String);

impl From<Error> for ApiError {
    #[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
    fn from(e: Error) -> Self {
        let (code, name, msg) = crate::errors::http(&e);
        ApiError(StatusCode::from_u16(code).expect("valid status"), name, msg)
    }
}

impl ApiError {
    fn bad(msg: impl Into<String>) -> Self {
        ApiError(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", msg.into())
    }
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    message: &'a str,
}

#[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
fn json(status: StatusCode, value: &impl Serialize) -> Response {
    let mut body = serde_json::to_vec(value).expect("serializable");
    body.push(b'\n');
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        json(self.0, &ErrorBody { code: self.1, message: &self.2 })
    }
}

type ApiResult = Result<Response, ApiError>;

async fn authenticate(State(token): State<Token>, req: Request, next: Next) -> Response {
    if matches!(req.uri().path(), "/v1/health" | "/readyz") || !token.enabled() {
        return next.run(req).await;
    }
    let authorized = {
        let values =
            |name: &str| req.headers().get_all(name).iter().filter_map(|v| v.to_str().ok()).collect::<Vec<_>>();
        token.authorized(values(header::AUTHORIZATION.as_str()), values(TOKEN_HEADER))
    };
    if authorized {
        return next.run(req).await;
    }
    let mut resp =
        ApiError(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED", "missing or invalid bearer token".into()).into_response();
    resp.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static(r#"Bearer realm="sandboxd""#));
    resp
}

/// A plain-text error as Go's `http.Error` writes it.
fn go_error(status: StatusCode, message: &str) -> Response {
    let headers = [(header::CONTENT_TYPE, "text/plain; charset=utf-8"), (header::X_CONTENT_TYPE_OPTIONS, "nosniff")];
    (status, headers, format!("{message}\n")).into_response()
}

/// Go's `ServeMux` answer to a method no route takes. `allow` lists the
/// methods the path does take, sorted as Go sorts them.
fn method_not_allowed(allow: &'static str) -> Response {
    let mut resp = go_error(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    resp.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allow));
    resp
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    uptime_seconds: u64,
}

async fn health(State(d): State<Arc<Daemon>>, method: Method) -> Response {
    if method != Method::GET && method != Method::HEAD {
        return method_not_allowed("GET, HEAD");
    }
    if !d.ready.load(Ordering::SeqCst) {
        return ApiError(StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE", "sandboxd is shutting down".into())
            .into_response();
    }
    json(StatusCode::OK, &Health { status: "ok", uptime_seconds: d.started.elapsed().as_secs() })
}

const SENSITIVE: [&str; 10] =
    ["TOKEN", "SECRET", "PASSWORD", "PASSWD", "CRED", "KEY", "AUTH", "BEARER", "PRIVATE", "CERT"];

async fn metadata(State(d): State<Arc<Daemon>>, method: Method) -> Response {
    if method != Method::GET && method != Method::HEAD {
        return method_not_allowed("GET, HEAD");
    }
    let env: std::collections::BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .filter(|(k, _)| k.starts_with(&d.agent_sandbox.metadata_env_prefix))
        .filter(|(k, _)| {
            let upper = k.to_uppercase();
            !SENSITIVE.iter().any(|s| upper.contains(s))
        })
        .collect();
    json(StatusCode::OK, &serde_json::json!({ "env": env }))
}

#[derive(Serialize)]
struct FileEntry {
    name: String,
    size: u64,
    #[serde(rename = "type")]
    kind: &'static str,
    modified_at: String,
    mode: String,
}

impl From<Entry> for FileEntry {
    fn from(e: Entry) -> Self {
        FileEntry {
            name: e.name,
            size: e.size,
            kind: if e.kind == Kind::Directory { "directory" } else { "file" },
            modified_at: rfc3339(e.modified),
            mode: format!("{:04o}", e.mode),
        }
    }
}

#[derive(Serialize)]
struct DirectoryListing {
    path: String,
    entries: Vec<FileEntry>,
}

/// Query parameters, kept in arrival order for validation messages.
struct Query(Vec<(String, String)>);

impl Query {
    /// Parses the query as Go's `url.ParseQuery` does: pairs with a `;` or
    /// a malformed escape are dropped.
    fn parse(uri: &Uri) -> Self {
        let pairs = uri.query().unwrap_or_default().split('&').filter(|p| !p.is_empty() && !p.contains(';'));
        Query(
            pairs
                .filter_map(|p| {
                    let (k, v) = p.split_once('=').unwrap_or((p, ""));
                    Some((decode_query(k)?, decode_query(v)?))
                })
                .collect(),
        )
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    fn bool(&self, key: &str) -> Result<bool, ApiError> {
        match self.get(key) {
            None | Some("") => Ok(false),
            Some("1" | "t" | "T" | "TRUE" | "true" | "True") => Ok(true),
            Some("0" | "f" | "F" | "FALSE" | "false" | "False") => Ok(false),
            Some(v) => Err(ApiError::bad(format!("{key} {v:?} must be a boolean"))),
        }
    }

    fn kind(&self) -> Result<Option<Kind>, ApiError> {
        match self.get("type") {
            None => Ok(None),
            Some("file") => Ok(Some(Kind::File)),
            Some("directory") => Ok(Some(Kind::Directory)),
            Some(v) => Err(ApiError::bad(format!(r#"type {v:?} must be "file" or "directory""#))),
        }
    }
}

/// A query key or value as Go's `url.QueryUnescape` decodes it.
fn decode_query(s: &str) -> Option<String> {
    let plus = s.replace('+', " ");
    Some(String::from_utf8_lossy(&percent_decode(&plus)?).into_owned())
}

/// Decodes `%XX` escapes. `None` for a `%` not followed by two hex digits,
/// which Go refuses.
fn percent_decode(s: &str) -> Option<Vec<u8>> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] != b'%' {
            out.push(b[i]);
            i += 1;
            continue;
        }
        let hex = |at: usize| b.get(at).and_then(|c| (*c as char).to_digit(16));
        out.push((hex(i + 1)? * 16 + hex(i + 2)?) as u8);
        i += 3;
    }
    Some(out)
}

/// The decoded `{path}` after `/v1/files/`.
fn file_path(uri: &Uri) -> Result<String, ApiError> {
    let raw = uri.path().strip_prefix("/v1/files").unwrap_or_default().trim_start_matches('/');
    let decoded = percent_decode(raw).ok_or_else(|| ApiError::bad("invalid URL escape in path"))?;
    String::from_utf8(decoded).map_err(|_| ApiError::bad("path is not valid UTF-8"))
}

async fn files(State(d): State<Arc<Daemon>>, req: Request) -> Response {
    let result = match *req.method() {
        Method::GET | Method::HEAD => get_file(d, req).await,
        Method::PUT => put_file(d, req).await,
        Method::DELETE => delete_file(d, req).await,
        Method::POST => post_file(d, req).await,
        _ => return method_not_allowed("DELETE, GET, HEAD, POST, PUT"),
    };
    result.unwrap_or_else(IntoResponse::into_response)
}

async fn get_file(d: Arc<Daemon>, req: Request) -> ApiResult {
    let query = Query::parse(req.uri());
    let want = query.kind()?;
    let stat = query.bool("stat")?;
    let recursive = query.bool("recursive")?;
    let max_depth = match query.get("max_depth").filter(|v| !v.is_empty()) {
        None => None,
        Some(v) => Some(
            v.trim_start_matches('+')
                .parse::<usize>()
                .ok()
                .filter(|n| *n >= 1)
                .ok_or_else(|| ApiError::bad(format!("max_depth {v:?} must be a positive integer")))?,
        ),
    };
    let path = file_path(req.uri())?;

    let p = path.clone();
    let opened = blocking(&d.agent_sandbox.root, move |root| root.open(&p)).await?;
    let entry = match &opened {
        Opened::File(_, e) | Opened::Directory(e) => e.clone(),
    };
    match (want, entry.kind) {
        (Some(Kind::File), Kind::Directory) => {
            return Err(Error::Conflict("path is a directory, not a file".into()).into());
        }
        (Some(Kind::Directory), Kind::File) => {
            return Err(Error::Conflict("path is a file, not a directory".into()).into());
        }
        _ => {}
    }
    if stat {
        return Ok(json(StatusCode::OK, &FileEntry::from(entry)));
    }
    match opened {
        Opened::Directory(_) => {
            let depth = if recursive { max_depth } else { Some(1) };
            let max_entries = if depth == Some(1) { usize::MAX } else { MAX_RECURSIVE_ENTRIES };
            let limit = ListLimits { max_entries, max_name_bytes: MAX_LIST_NAME_BYTES };
            let p = path.clone();
            let entries = blocking(&d.agent_sandbox.root, move |root| root.list(&p, depth, limit)).await?;
            let listing = DirectoryListing {
                path: if path.starts_with('/') { path } else { format!("/{path}") },
                entries: entries.into_iter().map(FileEntry::from).collect(),
            };
            Ok(json(StatusCode::OK, &listing))
        }
        Opened::File(file, entry) => {
            // HTTP/2 copies body chunks into its own frames, so only HTTP/1
            // can send placeholders.
            let regions = (req.version() <= Version::HTTP_11)
                .then(|| req.extensions().get::<sendfile::Regions>().cloned())
                .flatten();
            serve_file(req.headers(), regions, file, &entry).await
        }
    }
}

/// Streams a file with the conditional and range semantics of Go's
/// `http.ServeContent`, which sandboxd uses: the file has no ETag, its
/// modification time is unknown when it is exactly the epoch, and several
/// ranges make a `multipart/byteranges` body.
#[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
async fn serve_file(
    headers: &HeaderMap,
    regions: Option<sendfile::Regions>,
    file: std::fs::File,
    entry: &Entry,
) -> ApiResult {
    let size = entry.size;
    let last_modified = (entry.modified != SystemTime::UNIX_EPOCH)
        .then(|| httpdate::fmt_http_date(crate::timefmt::clamp(entry.modified)));
    let builder = |status| {
        let b = Response::builder().status(status);
        match &last_modified {
            Some(lm) => b.header(header::LAST_MODIFIED, lm),
            None => b,
        }
    };
    let octets = |b: axum::http::response::Builder| b.header(header::CONTENT_TYPE, "application/octet-stream");
    let range = match preconditions(headers, entry.modified) {
        Precondition::Failed => return Ok(empty(octets(builder(StatusCode::PRECONDITION_FAILED)))),
        Precondition::NotModified => return Ok(empty(builder(StatusCode::NOT_MODIFIED))),
        Precondition::Serve(range) => range,
    };
    let ranges = match range.map(|r| parse_range(r, size)).unwrap_or(Ok(Vec::new())) {
        Ok(r) if r.iter().fold(0u64, |sum, r| sum.saturating_add(r.length)) > size => Vec::new(),
        Ok(r) => r,
        // Some clients send a range with every request; an empty file
        // answers them in full rather than with 416.
        Err(RangeError::NoOverlap) if size == 0 => Vec::new(),
        Err(e) => return Ok(range_error(e, size)),
    };
    let base = builder(StatusCode::OK).header(header::ACCEPT_RANGES, "bytes");
    let (base, start, len) = match ranges.as_slice() {
        [] => (octets(base), 0, size),
        [r] => {
            let base = octets(base.status(StatusCode::PARTIAL_CONTENT));
            (base.header(header::CONTENT_RANGE, r.content_range(size)), r.start, r.length)
        }
        _ => return Ok(multipart(base, file, &ranges, size)),
    };
    let base = base.header(header::CONTENT_LENGTH, len);
    if let Some(regions) = regions {
        return Ok(base.body(sendfile::body(regions, file, start, len)).expect("valid response"));
    }
    Ok(base
        .body(Body::from_stream(fileio::read_at(Arc::new(file), start, len, DOWNLOAD_CHUNK)))
        .expect("valid response"))
}

#[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
fn empty(builder: axum::http::response::Builder) -> Response {
    builder.body(Body::empty()).expect("valid response")
}

/// A 416 as Go's `http.Error` writes it.
#[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
fn range_error(e: RangeError, size: u64) -> Response {
    let mut b = Response::builder()
        .status(StatusCode::RANGE_NOT_SATISFIABLE)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    let message = match e {
        RangeError::Invalid => "invalid range\n",
        RangeError::NoOverlap => {
            b = b.header(header::CONTENT_RANGE, format!("bytes */{size}"));
            "invalid range: failed to overlap\n"
        }
    };
    b.body(Body::from(message)).expect("valid response")
}

/// A `multipart/byteranges` body laid out as Go's `mime/multipart` writes it.
#[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
fn multipart(base: axum::http::response::Builder, file: std::fs::File, ranges: &[ByteRange], size: u64) -> Response {
    let mut boundary = [0u8; 30];
    // A boundary that happens to repeat only makes the body ambiguous to
    // parse, so a failed getrandom is not worth refusing the download for.
    let _ = rustix::rand::getrandom(&mut boundary, rustix::rand::GetRandomFlags::empty());
    let boundary = hex::encode(boundary);
    let heads: Vec<bytes::Bytes> = ranges
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let sep = if i == 0 { "" } else { "\r\n" };
            let range = r.content_range(size);
            format!("{sep}--{boundary}\r\nContent-Range: {range}\r\nContent-Type: application/octet-stream\r\n\r\n")
                .into()
        })
        .collect();
    let tail = bytes::Bytes::from(format!("\r\n--{boundary}--\r\n"));
    let len = heads.iter().map(|h| h.len() as u64).sum::<u64>()
        + ranges.iter().map(|r| r.length).sum::<u64>()
        + tail.len() as u64;
    let file = Arc::new(file);
    let parts = heads.into_iter().zip(ranges.to_vec()).map(move |(head, r)| {
        futures::stream::once(std::future::ready(Ok(head))).chain(fileio::read_at(
            Arc::clone(&file),
            r.start,
            r.length,
            DOWNLOAD_CHUNK,
        ))
    });
    let body = futures::stream::iter(parts).flatten().chain(futures::stream::once(std::future::ready(Ok(tail))));
    base.status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, format!("multipart/byteranges; boundary={boundary}"))
        .header(header::CONTENT_LENGTH, len)
        .body(Body::from_stream(body))
        .expect("valid response")
}

/// What Go's `checkPreconditions` decides for a file with no ETag.
#[derive(Debug, PartialEq)]
enum Precondition<'a> {
    Failed,
    NotModified,
    /// Serve the file, honouring this `Range` header if there is one.
    Serve(Option<&'a [u8]>),
}

fn header_value(headers: &HeaderMap, name: header::HeaderName) -> Option<&[u8]> {
    headers.get(name).map(|v| v.as_bytes()).filter(|v| !v.is_empty())
}

fn http_date(v: &[u8]) -> Option<i64> {
    let t = httpdate::parse_http_date(std::str::from_utf8(v).ok()?).ok()?;
    Some(unix_seconds(t))
}

/// Whole seconds since the epoch, rounded down, as Go's `Time.Unix`.
fn unix_seconds(t: SystemTime) -> i64 {
    match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => -(e.duration().as_secs() as i64) - i64::from(e.duration().subsec_nanos() > 0),
    }
}

fn preconditions(headers: &HeaderMap, modified: SystemTime) -> Precondition<'_> {
    // Go treats a modification time of exactly the epoch as unknown.
    let known = modified != SystemTime::UNIX_EPOCH;
    let mtime = unix_seconds(modified);
    let unmodified = match header_value(headers, header::IF_MATCH) {
        Some(v) => Some(lists_any(v)),
        None => header_value(headers, header::IF_UNMODIFIED_SINCE)
            .filter(|_| known)
            .and_then(http_date)
            .map(|since| mtime <= since),
    };
    if unmodified == Some(false) {
        return Precondition::Failed;
    }
    match header_value(headers, header::IF_NONE_MATCH) {
        Some(v) if lists_any(v) => return Precondition::NotModified,
        Some(_) => {}
        None => {
            let since = header_value(headers, header::IF_MODIFIED_SINCE).filter(|_| known).and_then(http_date);
            if since.is_some_and(|since| mtime <= since) {
                return Precondition::NotModified;
            }
        }
    }
    let range = header_value(headers, header::RANGE).filter(|_| match header_value(headers, header::IF_RANGE) {
        None => true,
        // An ETag never matches, since the file has none.
        Some(v) => scan_etag(v).is_none() && http_date(v) == Some(mtime),
    });
    Precondition::Serve(range)
}

/// Go's `textproto.TrimString`.
fn trim(mut v: &[u8]) -> &[u8] {
    let space = |c: &u8| matches!(c, b' ' | b'\t' | b'\n' | b'\r');
    while v.first().is_some_and(space) {
        v = &v[1..];
    }
    while v.last().is_some_and(space) {
        v = &v[..v.len() - 1];
    }
    v
}

/// Go's `scanETag`: the rest of `v` after a leading entity tag, or `None`
/// if it does not start with one.
fn scan_etag(v: &[u8]) -> Option<&[u8]> {
    let v = trim(v);
    let start = if v.starts_with(b"W/") { 2 } else { 0 };
    if v.len() < start + 2 || v[start] != b'"' {
        return None;
    }
    for (i, &c) in v.iter().enumerate().skip(start + 1) {
        match c {
            b'"' => return Some(&v[i + 1..]),
            0x21 | 0x23..=0x7e | 0x80.. => {}
            _ => return None,
        }
    }
    None
}

/// Whether an `If-Match` or `If-None-Match` list matches a resource with
/// no ETag, which only `*` does. Go stops at the first malformed entry.
fn lists_any(mut v: &[u8]) -> bool {
    loop {
        v = trim(v);
        match v.first() {
            None => return false,
            Some(b',') => v = &v[1..],
            Some(b'*') => return true,
            Some(_) => match scan_etag(v) {
                Some(rest) => v = rest,
                None => return false,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ByteRange {
    start: u64,
    length: u64,
}

impl ByteRange {
    /// `bytes first-last/size`, where a zero-length range prints a last byte
    /// before its first, as Go does.
    fn content_range(&self, size: u64) -> String {
        format!("bytes {}-{}/{size}", self.start, i128::from(self.start) + i128::from(self.length) - 1)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RangeError {
    Invalid,
    NoOverlap,
}

/// Go's `parseRange` for a non-empty `Range` header.
fn parse_range(spec: &[u8], size: u64) -> Result<Vec<ByteRange>, RangeError> {
    let spec = std::str::from_utf8(spec).map_err(|_| RangeError::Invalid)?;
    let ranges = spec.strip_prefix("bytes=").ok_or(RangeError::Invalid)?;
    // strconv.ParseInt: an optional sign, then decimal digits, within i64.
    let int = |s: &str| s.parse::<i64>().ok().and_then(|n| u64::try_from(n).ok()).ok_or(RangeError::Invalid);
    let trim = |s: &str| s.trim_matches([' ', '\t', '\n', '\r']).to_string();
    let mut out = Vec::new();
    let mut no_overlap = false;
    for ra in ranges.split(',') {
        let ra = trim(ra);
        if ra.is_empty() {
            continue;
        }
        let (start, end) = ra.split_once('-').ok_or(RangeError::Invalid)?;
        let (start, end) = (trim(start), trim(end));
        if start.is_empty() {
            if end.is_empty() || end.starts_with('-') {
                return Err(RangeError::Invalid);
            }
            let suffix = int(&end)?.min(size);
            out.push(ByteRange { start: size - suffix, length: suffix });
            continue;
        }
        let first = int(&start)?;
        if first >= size {
            no_overlap = true;
            continue;
        }
        let last = match end.as_str() {
            "" => size - 1,
            end => {
                let last = int(end)?;
                if first > last {
                    return Err(RangeError::Invalid);
                }
                last.min(size - 1)
            }
        };
        out.push(ByteRange { start: first, length: last - first + 1 });
    }
    if no_overlap && out.is_empty() {
        return Err(RangeError::NoOverlap);
    }
    Ok(out)
}

#[allow(clippy::expect_used, reason = "response parts and validated values are constant or checked just above")]
fn parse_mode(v: Option<&str>, default: u32) -> Result<u32, ApiError> {
    let Some(v) = v else { return Ok(default) };
    let b = v.as_bytes();
    if b.len() == 4 && b[0] == b'0' && b[1..].iter().all(|c| (b'0'..=b'7').contains(c)) {
        Ok(u32::from_str_radix(v, 8).expect("validated octal"))
    } else {
        Err(ApiError::bad(format!("mode {v:?} must match ^0[0-7]{{3}}$")))
    }
}

type BodyStream = std::pin::Pin<Box<dyn Stream<Item = std::io::Result<bytes::Bytes>> + Send>>;

/// The upload body, failing once the client sends nothing for `stall`.
async fn upload_body(req: Request, stall: Option<Duration>) -> Result<BodyStream, ApiError> {
    let body = within(stall, file_part(req))
        .await
        .map_err(|_| ApiError::bad("upload stalled before the file part began"))??;
    Ok(Box::pin(futures::stream::unfold(Some(body), move |body| async move {
        let mut body = body?;
        match within(stall, body.next()).await {
            Ok(Some(item)) => Some((item, Some(body))),
            Ok(None) => None,
            Err(_) => Some((Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "upload stalled")), None)),
        }
    })))
}

/// Writes the upload body to `sink`, copying each chunk out and dropping it
/// before the write so hyper can reuse its read buffer; see
/// [`Sink::write_all`].
async fn write_body(sink: Sink, body: BodyStream, what: &'static str) -> Result<Sink, ApiError> {
    let body = body.map_err(|e| ApiError::bad(format!("read body: {e}")));
    Ok(sink.write_all(body, what, ApiError::from).await?.0)
}

async fn within<F: std::future::Future>(
    limit: Option<Duration>,
    f: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, f).await,
        None => Ok(f.await),
    }
}

/// The upload body: raw, or the `file` part of a multipart form.
async fn file_part(req: Request) -> Result<BodyStream, ApiError> {
    let is_multipart = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("multipart/form-data"));
    if !is_multipart {
        return Ok(Box::pin(req.into_body().into_data_stream().map_err(std::io::Error::other)));
    }
    let mut form =
        Multipart::from_request(req, &()).await.map_err(|e| ApiError::bad(format!("invalid multipart body: {e}")))?;
    // A field borrows the form, so one task owns both: it finds the `file`
    // part, reports whether it exists, then forwards the part's chunks. The
    // one-slot channel keeps upload backpressure intact.
    let (found_tx, found_rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    // The task holds the request body; it must end with its consumer, or a
    // client that stops sending would keep the task and its connection
    // waiting forever.
    let task = AbortOnDrop(tokio::spawn(async move {
        let mut field = loop {
            match form.next_field().await {
                Ok(Some(field)) if field.name() == Some("file") => break field,
                Ok(Some(_)) => continue,
                Ok(None) => {
                    let _ = found_tx.send(Err(r#"multipart body is missing the required "file" part"#.into()));
                    return;
                }
                Err(e) => {
                    let _ = found_tx.send(Err(format!("invalid multipart body: {e}")));
                    return;
                }
            }
        };
        let _ = found_tx.send(Ok(()));
        loop {
            let item = match field.chunk().await {
                Ok(Some(c)) => Ok(c),
                Ok(None) => return,
                Err(e) => Err(std::io::Error::other(e)),
            };
            let failed = item.is_err();
            if tx.send(item).await.is_err() || failed {
                return;
            }
        }
    }));
    match found_rx.await {
        Ok(Ok(())) => Ok(Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx).map(move |item| {
            let _producer = &task;
            item
        }))),
        Ok(Err(msg)) => Err(ApiError::bad(msg)),
        Err(_) => Err(ApiError::bad("invalid multipart body")),
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn put_file(d: Arc<Daemon>, req: Request) -> ApiResult {
    let query = Query::parse(req.uri());
    let want = query.kind()?;
    let extract = match query.get("extract") {
        None => false,
        Some("tar") => true,
        Some(v) => return Err(ApiError::bad(format!(r#"extract {v:?} must be "tar""#))),
    };
    let default_mode = if want == Some(Kind::Directory) || extract { 0o755 } else { 0o644 };
    let mode = parse_mode(query.get("mode"), default_mode)?;
    let append = query.bool("append")?;
    let if_none_match: Vec<_> = req.headers().get_all(header::IF_NONE_MATCH).iter().collect();
    let create_only = match if_none_match.as_slice() {
        [] => false,
        [v] if v.to_str().is_ok_and(|v| v.trim() == "*") => true,
        _ => return Err(ApiError::bad(r#"If-None-Match must be "*""#)),
    };
    let path = file_path(req.uri())?;

    if extract {
        if append || create_only || want.is_some() {
            return Err(ApiError::bad("extract cannot be used with append, type, or If-None-Match"));
        }
        let body = upload_body(req, d.agent_sandbox.idle_timeout).await?;
        let reader = tokio_util::io::SyncIoBridge::new(tokio_util::io::StreamReader::new(body));
        blocking(&d.agent_sandbox.root, move |root| root.extract_tar(&path, mode, reader, EXTRACT_LIMITS)).await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    if want == Some(Kind::Directory) {
        if append {
            return Err(ApiError::bad("append cannot be used with type=directory"));
        }
        if create_only {
            return Err(ApiError::bad("If-None-Match cannot be used with type=directory"));
        }
        let parents = query.bool("parents")?;
        blocking(&d.agent_sandbox.root, move |root| root.mkdir(&path, mode, parents)).await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }

    let p = path.clone();
    let existing = blocking(&d.agent_sandbox.root, move |root| match root.stat(&p) {
        Ok(e) => Ok(Some(e.kind)),
        Err(Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    })
    .await?;
    if existing == Some(Kind::Directory) {
        return Err(if create_only {
            Error::FailedPrecondition("path already exists".into())
        } else if want == Some(Kind::File) {
            Error::Conflict("path is a directory, not a file".into())
        } else {
            Error::InvalidArgument("target path is a directory".into())
        }
        .into());
    }

    let body = upload_body(req, d.agent_sandbox.idle_timeout).await?;
    if append && !create_only {
        let file = blocking(&d.agent_sandbox.root, move |root| root.append(&path, mode)).await?;
        write_body(Sink::InPlace(file), body, "append").await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let write_mode = if create_only { WriteMode::CreateOnly } else { WriteMode::Replace };
    let pending = blocking(&d.agent_sandbox.root, move |root| root.create(&path, mode, write_mode)).await?;
    write_body(Sink::Replace(pending), body, "write").await?.finish().await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn delete_file(d: Arc<Daemon>, req: Request) -> ApiResult {
    let recursive = Query::parse(req.uri()).bool("recursive")?;
    let path = file_path(req.uri())?;
    blocking(&d.agent_sandbox.root, move |root| root.remove(&path, recursive)).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn post_file(d: Arc<Daemon>, req: Request) -> ApiResult {
    let path = file_path(req.uri())?;
    let (src, how) = match path.rsplit_once(':') {
        Some((src, "move")) => (src.to_string(), Transfer::Move),
        Some((src, "copy")) => (src.to_string(), Transfer::Copy),
        _ => return Err(ApiError(StatusCode::NOT_FOUND, "NOT_FOUND", "unknown action; use :move or :copy".into())),
    };
    let query = Query::parse(req.uri());
    let overwrite = query.bool("overwrite")?;
    let dst = query
        .get("destination")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| ApiError::bad("destination is required"))?
        .to_string();
    blocking(&d.agent_sandbox.root, move |root| root.transfer(&src, &dst, how, overwrite)).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn r(start: u64, length: u64) -> ByteRange {
        ByteRange { start, length }
    }

    /// Go's `ParseRangeTests` (net/http/range_test.go), where Go's nil
    /// stands for either an error or no ranges; here each says which.
    #[test]
    fn ranges_parse_like_go() {
        use RangeError::*;
        type Case = (&'static str, u64, Result<Vec<ByteRange>, RangeError>);
        let cases: &[Case] = &[
            ("foo", 0, Err(Invalid)),
            ("bytes=", 0, Ok(vec![])),
            ("bytes=7", 10, Err(Invalid)),
            ("bytes= 7 ", 10, Err(Invalid)),
            ("bytes=1-", 0, Err(NoOverlap)),
            ("bytes=5-4", 10, Err(Invalid)),
            ("bytes=0-2,5-4", 10, Err(Invalid)),
            ("bytes=2-5,4-3", 10, Err(Invalid)),
            ("bytes=--5,4--3", 10, Err(Invalid)),
            ("bytes=A-", 10, Err(Invalid)),
            ("bytes=A- ", 10, Err(Invalid)),
            ("bytes=A-Z", 10, Err(Invalid)),
            ("bytes= -Z", 10, Err(Invalid)),
            ("bytes=5-Z", 10, Err(Invalid)),
            ("bytes=Ran-dom, garbage", 10, Err(Invalid)),
            ("bytes=0x01-0x02", 10, Err(Invalid)),
            ("bytes=         ", 10, Ok(vec![])),
            ("bytes= , , ,   ", 10, Ok(vec![])),
            ("bytes=0-9", 10, Ok(vec![r(0, 10)])),
            ("bytes=0-", 10, Ok(vec![r(0, 10)])),
            ("bytes=5-", 10, Ok(vec![r(5, 5)])),
            ("bytes=0-20", 10, Ok(vec![r(0, 10)])),
            ("bytes=15-,0-5", 10, Ok(vec![r(0, 6)])),
            ("bytes=1-2,5-", 10, Ok(vec![r(1, 2), r(5, 5)])),
            ("bytes=-2 , 7-", 11, Ok(vec![r(9, 2), r(7, 4)])),
            ("bytes=0-0 ,2-2, 7-", 11, Ok(vec![r(0, 1), r(2, 1), r(7, 4)])),
            ("bytes=-5", 10, Ok(vec![r(5, 5)])),
            ("bytes=-15", 10, Ok(vec![r(0, 10)])),
            ("bytes=0-499", 10000, Ok(vec![r(0, 500)])),
            ("bytes=500-999", 10000, Ok(vec![r(500, 500)])),
            ("bytes=-500", 10000, Ok(vec![r(9500, 500)])),
            ("bytes=9500-", 10000, Ok(vec![r(9500, 500)])),
            ("bytes=0-0,-1", 10000, Ok(vec![r(0, 1), r(9999, 1)])),
            ("bytes=500-600,601-999", 10000, Ok(vec![r(500, 101), r(601, 399)])),
            ("bytes=500-700,601-999", 10000, Ok(vec![r(500, 201), r(601, 399)])),
            ("bytes=   1 -2   ,  4- 5, 7 - 8 , ,,", 11, Ok(vec![r(1, 2), r(4, 2), r(7, 2)])),
            // Beyond Go's table: units, signs and overflow as strconv sees them.
            ("items=0-1", 10, Err(Invalid)),
            ("Bytes=0-1", 10, Err(Invalid)),
            ("bytes=+1-2", 10, Ok(vec![r(1, 2)])),
            ("bytes=9223372036854775808-", 10, Err(Invalid)),
            ("bytes=-0", 10, Ok(vec![r(10, 0)])),
            ("bytes=0-", 0, Err(NoOverlap)),
            ("bytes=-5", 0, Ok(vec![r(0, 0)])),
        ];
        for (spec, size, want) in cases {
            assert_eq!(&parse_range(spec.as_bytes(), *size), want, "{spec:?} of {size} bytes");
        }
        assert_eq!(r(10, 0).content_range(10), "bytes 10-9/10");
        assert_eq!(r(0, 0).content_range(0), "bytes 0--1/0");
    }

    /// Go's `unescapeTests` (net/url/url_test.go).
    #[test]
    fn query_escapes_decode_like_go() {
        let cases = [
            ("", Some("")),
            ("abc", Some("abc")),
            ("1%41", Some("1A")),
            ("1%41%42%43", Some("1ABC")),
            ("%4a", Some("J")),
            ("%6F", Some("o")),
            ("%", None),
            ("%a", None),
            ("%1", None),
            ("123%45%6", None),
            ("%zzzzz", None),
            ("a+b", Some("a b")),
            ("a%20b", Some("a b")),
            ("a%2Bb", Some("a+b")),
        ];
        for (input, want) in cases {
            assert_eq!(decode_query(input).as_deref(), want, "{input:?}");
        }
        assert_eq!(percent_decode("a+b%2f"), Some(b"a+b/".to_vec()), "paths keep +");
    }

    fn query(q: &str) -> Query {
        Query::parse(&format!("/v1/files/x?{q}").parse().unwrap())
    }

    /// strconv.ParseBool, on the first value of the key, after url.ParseQuery
    /// drops pairs it cannot parse.
    #[test]
    fn booleans_parse_like_go() {
        for v in ["1", "t", "T", "TRUE", "true", "True"] {
            assert_eq!(query(&format!("stat={v}")).bool("stat").ok(), Some(true), "{v}");
        }
        for v in ["", "0", "f", "F", "FALSE", "false", "False"] {
            assert_eq!(query(&format!("stat={v}")).bool("stat").ok(), Some(false), "{v}");
        }
        for v in ["yes", "tRUE", "2", "%20true"] {
            assert!(query(&format!("stat={v}")).bool("stat").is_err(), "{v}");
        }
        assert_eq!(query("").bool("stat").ok(), Some(false));
        assert_eq!(query("stat=1&stat=x").bool("stat").ok(), Some(true), "the first value counts");
        assert_eq!(query("stat=%zz").bool("stat").ok(), Some(false), "a malformed pair is dropped");
        assert_eq!(query("stat=1;x=2").bool("stat").ok(), Some(false), "a pair with ; is dropped");
        assert_eq!(query("st%61t=1").bool("stat").ok(), Some(true), "keys are decoded");
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        pairs.iter().map(|(k, v)| (k.parse().unwrap(), v.parse().unwrap())).collect()
    }

    /// Go's `TestServeContent` cases that apply to a file with no ETag,
    /// plus the zero-time and one-second rules.
    #[test]
    fn conditional_requests_follow_go() {
        use Precondition::*;
        // Wed, 25 Jun 2014 17:12:18 GMT, plus nanoseconds Last-Modified drops.
        let mtime = SystemTime::UNIX_EPOCH + Duration::new(1_403_716_338, 123);
        let at = "Wed, 25 Jun 2014 17:12:18 GMT";
        let later = "Wed, 25 Jun 2014 17:12:19 GMT";
        let earlier = "Wed, 25 Jun 2014 17:12:16 GMT";
        let cases: &[(&[(&str, &str)], Precondition)] = &[
            (&[], Serve(None)),
            (&[("range", "bytes=0-4")], Serve(Some(b"bytes=0-4"))),
            (&[("if-modified-since", at)], NotModified),
            (&[("if-modified-since", later)], NotModified),
            (&[("if-modified-since", earlier)], Serve(None)),
            (&[("if-modified-since", "not a date")], Serve(None)),
            (&[("if-none-match", "*")], NotModified),
            (&[("if-none-match", r#""foo""#)], Serve(None)),
            (&[("if-none-match", ",")], Serve(None)),
            // A present If-None-Match makes If-Modified-Since irrelevant.
            (&[("if-none-match", r#""foo""#), ("if-modified-since", at)], Serve(None)),
            (&[("if-match", "*")], Serve(None)),
            (&[("if-match", r#""Z", "A""#)], Failed),
            (&[("if-match", r#"W/"A""#)], Failed),
            (&[("if-unmodified-since", at)], Serve(None)),
            (&[("if-unmodified-since", earlier)], Failed),
            (&[("if-unmodified-since", "not a date")], Serve(None)),
            // If-Match decides alone when present.
            (&[("if-match", "*"), ("if-unmodified-since", earlier)], Serve(None)),
            (&[("range", "bytes=0-4"), ("if-range", at)], Serve(Some(b"bytes=0-4"))),
            (&[("range", "bytes=0-4"), ("if-range", later)], Serve(None)),
            (&[("range", "bytes=0-4"), ("if-range", r#""A""#)], Serve(None)),
            (&[("range", "bytes=0-4"), ("if-range", "garbage")], Serve(None)),
        ];
        for (h, want) in cases {
            assert_eq!(&preconditions(&headers(h), mtime), want, "{h:?}");
        }

        // An epoch modification time is unknown: no date check applies.
        let epoch = SystemTime::UNIX_EPOCH;
        let old = "Thu, 01 Jan 1970 00:00:00 GMT";
        assert_eq!(preconditions(&headers(&[("if-modified-since", at)]), epoch), Serve(None));
        assert_eq!(preconditions(&headers(&[("if-unmodified-since", old)]), epoch), Serve(None));
        // If-Range still compares it, as Go only treats year 1 as unset there.
        let range = [("range", "bytes=0-1"), ("if-range", old)];
        assert_eq!(preconditions(&headers(&range), epoch), Serve(Some(b"bytes=0-1")));
    }

    /// Only the media type `multipart/form-data`, in any case, is a form, as
    /// Go's `mime.ParseMediaType` decides; any other body is the file.
    #[tokio::test]
    async fn only_form_data_bodies_are_parsed_as_forms() {
        let upload = |content_type: &'static str| async move {
            let req = axum::http::Request::builder()
                .method("PUT")
                .header(header::CONTENT_TYPE, content_type)
                .body(Body::from("--b\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nPAY\r\n--b--\r\n"))
                .unwrap();
            let body = file_part(req).await.ok().expect("an upload body");
            body.try_fold(Vec::new(), |mut all, b| async move {
                all.extend_from_slice(&b);
                Ok(all)
            })
            .await
            .unwrap()
        };
        assert_eq!(&upload("Multipart/Form-Data; boundary=b").await[..], b"PAY");
        assert!(upload("multipart/form-datax; boundary=b").await.starts_with(b"--b"));
    }

    /// The task reading a multipart upload holds the request body, so it
    /// must end when the upload's reader is dropped.
    #[tokio::test]
    async fn dropping_a_multipart_upload_releases_the_request_body() {
        let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<bytes::Bytes>>(1);
        let head = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\nsome bytes";
        tx.send(Ok(head.into())).await.unwrap();
        let req = axum::http::Request::builder()
            .method("PUT")
            .header(header::CONTENT_TYPE, "multipart/form-data; boundary=b")
            .body(Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx)))
            .unwrap();
        let body = file_part(req).await.ok().expect("the file part is found");
        drop(body);
        tokio::time::timeout(Duration::from_secs(5), tx.closed()).await.expect("the request body was released");
    }
}

//! The Agent Sandbox filesystem and runtime REST API (`/v1/files`,
//! `/v1/health`, `/v1/metadata`), wire-compatible with sandboxd.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use futures::{Stream, StreamExt, TryStreamExt};
use axe::Error;
use axe::fs::{Entry, ExtractLimits, Kind, Opened, Root, Transfer, WriteMode};
use serde::Serialize;
use tokio::net::TcpListener;

use crate::Daemon;
use crate::auth::{TOKEN_HEADER, Token};
use crate::timefmt::rfc3339;

const MAX_LISTING_ENTRIES: usize = 10_000;
// Small enough that a chunk read from the file is still in cache when it is
// written to the socket.
const DOWNLOAD_CHUNK: usize = 1 << 18;
const EXTRACT_LIMITS: ExtractLimits = ExtractLimits { max_entries: 100_000, max_bytes: 1 << 30 };

pub async fn serve(
    listener: TcpListener,
    daemon: Arc<Daemon>,
    token: Token,
    _idle_timeout: Duration,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let app = Router::new()
        .route("/v1/health", any(health))
        .route("/v1/metadata", any(metadata))
        .route("/v1/files", any(files))
        .route("/v1/files/", any(files))
        .route("/v1/files/{*path}", any(files))
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn_with_state(token, authenticate))
        .with_state(daemon);
    use axum::serve::ListenerExt as _;
    let listener = listener.tap_io(|tcp| drop(tcp.set_nodelay(true)));
    axum::serve(listener, app).with_graceful_shutdown(shutdown).await
}

struct ApiError(StatusCode, &'static str, String);

impl From<Error> for ApiError {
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
    if req.uri().path() == "/v1/health" || !token.enabled() {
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

fn method_not_allowed(allow: &'static str) -> Response {
    (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, allow)], "method not allowed\n").into_response()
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
        .filter(|(k, _)| k.starts_with(&d.metadata_env_prefix))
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
    fn parse(uri: &Uri) -> Self {
        Query(
            uri.query()
                .map(|q| {
                    q.split('&')
                        .filter(|p| !p.is_empty())
                        .map(|p| {
                            let (k, v) = p.split_once('=').unwrap_or((p, ""));
                            (decode_query(k), decode_query(v))
                        })
                        .collect()
                })
                .unwrap_or_default(),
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

fn decode_query(s: &str) -> String {
    let plus = s.replace('+', " ");
    String::from_utf8_lossy(&percent_decode(&plus)).into_owned()
}

fn percent_decode(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let (Some(h), Some(l)) = ((b[i + 1] as char).to_digit(16), (b[i + 2] as char).to_digit(16))
        {
            out.push((h * 16 + l) as u8);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    out
}

/// The decoded `{path}` after `/v1/files/`.
fn file_path(uri: &Uri) -> Result<String, ApiError> {
    let raw = uri.path().strip_prefix("/v1/files").unwrap_or_default().trim_start_matches('/');
    String::from_utf8(percent_decode(raw)).map_err(|_| ApiError::bad("path is not valid UTF-8"))
}

async fn blocking<T: Send + 'static>(
    root: &Arc<Root>,
    f: impl FnOnce(&Root) -> Result<T, Error> + Send + 'static,
) -> Result<T, ApiError> {
    let root = Arc::clone(root);
    tokio::task::spawn_blocking(move || f(&root))
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", e.to_string()))?
        .map_err(ApiError::from)
}

async fn files(State(d): State<Arc<Daemon>>, req: Request) -> Response {
    let result = match *req.method() {
        Method::GET | Method::HEAD => get_file(d, req).await,
        Method::PUT => put_file(d, req).await,
        Method::DELETE => delete_file(d, req).await,
        Method::POST => post_file(d, req).await,
        _ => return method_not_allowed("GET, HEAD, PUT, DELETE, POST"),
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
    let opened = blocking(&d.root, move |root| root.open(&p)).await?;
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
            let p = path.clone();
            let entries = blocking(&d.root, move |root| root.list(&p, depth, MAX_LISTING_ENTRIES)).await?;
            let listing = DirectoryListing {
                path: if path.starts_with('/') { path } else { format!("/{path}") },
                entries: entries.into_iter().map(FileEntry::from).collect(),
            };
            Ok(json(StatusCode::OK, &listing))
        }
        Opened::File(file, entry) => serve_file(req.headers(), file, &entry).await,
    }
}

/// Streams a file with the conditional and single-range semantics of Go's
/// `http.ServeContent`.
async fn serve_file(headers: &HeaderMap, file: std::fs::File, entry: &Entry) -> ApiResult {
    let size = entry.size;
    let last_modified = (entry.modified > SystemTime::UNIX_EPOCH).then(|| httpdate::fmt_http_date(entry.modified));
    let mtime_secs = entry.modified.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs();
    let header_time =
        |name| headers.get(name).and_then(|v| v.to_str().ok()).and_then(|v| httpdate::parse_http_date(v).ok());
    let since_epoch = |t: SystemTime| t.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs();

    let mut base = Response::builder()
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes");
    if let Some(lm) = &last_modified {
        base = base.header(header::LAST_MODIFIED, lm);
    }
    if let Some(t) = header_time(header::IF_UNMODIFIED_SINCE)
        && mtime_secs > since_epoch(t)
    {
        return Ok(base.status(StatusCode::PRECONDITION_FAILED).body(Body::empty()).expect("valid response"));
    }
    if let Some(t) = header_time(header::IF_MODIFIED_SINCE)
        && mtime_secs <= since_epoch(t)
    {
        return Ok(base.status(StatusCode::NOT_MODIFIED).body(Body::empty()).expect("valid response"));
    }

    let range_applies = match headers.get(header::IF_RANGE).and_then(|v| v.to_str().ok()) {
        None => true,
        Some(v) => last_modified.as_deref() == Some(v),
    };
    let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok()).filter(|_| range_applies);
    let (status, start, len) = match range.map(|r| parse_range(r, size)) {
        None | Some(RangeSpec::Ignore) => (StatusCode::OK, 0, size),
        Some(RangeSpec::Unsatisfiable) => {
            return Ok(Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                .body(Body::from("invalid range: failed to overlap\n"))
                .expect("valid response"));
        }
        Some(RangeSpec::Bytes(start, end)) => {
            base = base.header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}"));
            (StatusCode::PARTIAL_CONTENT, start, end - start + 1)
        }
    };
    Ok(base
        .status(status)
        .header(header::CONTENT_LENGTH, len)
        .body(file_body(file, start, len))
        .expect("valid response"))
}

/// Streams `len` bytes of `file` from `start`. One blocking thread reads
/// straight into the buffers handed to the connection, so each byte is copied
/// once on its way out instead of through tokio's file buffer as well.
fn file_body(file: std::fs::File, start: u64, len: u64) -> Body {
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        let (mut offset, end) = (start, start + len);
        while offset < end {
            let mut buf = Vec::with_capacity((end - offset).min(DOWNLOAD_CHUNK as u64) as usize);
            let item = match rustix::io::pread(&file, rustix::buffer::spare_capacity(&mut buf), offset) {
                Ok(0) => Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "file shrank while being read")),
                Ok(n) => {
                    offset += n as u64;
                    Ok(bytes::Bytes::from(buf))
                }
                Err(e) => Err(e.into()),
            };
            let failed = item.is_err();
            if tx.blocking_send(item).is_err() || failed {
                return;
            }
        }
    });
    Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx))
}

enum RangeSpec {
    Ignore,
    Unsatisfiable,
    Bytes(u64, u64),
}

fn parse_range(spec: &str, size: u64) -> RangeSpec {
    let Some(ranges) = spec.strip_prefix("bytes=") else { return RangeSpec::Ignore };
    if ranges.contains(',') {
        return RangeSpec::Ignore;
    }
    let Some((a, b)) = ranges.trim().split_once('-') else { return RangeSpec::Ignore };
    let (start, end) = match (a.trim(), b.trim()) {
        ("", n) => match n.parse::<u64>() {
            Ok(0) | Err(_) => return RangeSpec::Unsatisfiable,
            Ok(n) => (size.saturating_sub(n), size.saturating_sub(1)),
        },
        (s, "") => match s.parse::<u64>() {
            Ok(s) => (s, size.saturating_sub(1)),
            Err(_) => return RangeSpec::Ignore,
        },
        (s, e) => match (s.parse::<u64>(), e.parse::<u64>()) {
            (Ok(s), Ok(e)) if s <= e => (s, e.min(size.saturating_sub(1))),
            _ => return RangeSpec::Ignore,
        },
    };
    if size == 0 || start >= size { RangeSpec::Unsatisfiable } else { RangeSpec::Bytes(start, end) }
}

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

/// The upload body: raw, or the `file` part of a multipart form.
async fn upload_body(req: Request) -> Result<BodyStream, ApiError> {
    let is_multipart = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.trim_start().to_ascii_lowercase().starts_with("multipart/form-data"));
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
    tokio::spawn(async move {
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
    });
    match found_rx.await {
        Ok(Ok(())) => Ok(Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))),
        Ok(Err(msg)) => Err(ApiError::bad(msg)),
        Err(_) => Err(ApiError::bad("invalid multipart body")),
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
        let body = upload_body(req).await?;
        let reader = tokio_util::io::SyncIoBridge::new(tokio_util::io::StreamReader::new(body));
        blocking(&d.root, move |root| root.extract_tar(&path, mode, reader, EXTRACT_LIMITS)).await?;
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
        blocking(&d.root, move |root| root.mkdir(&path, mode, parents)).await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }

    let p = path.clone();
    let existing = blocking(&d.root, move |root| match root.stat(&p) {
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

    let body = upload_body(req).await?;
    if append && !create_only {
        let file = blocking(&d.root, move |root| root.append(&path, mode)).await?;
        write_body(file, body, "append").await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let write_mode = if create_only { WriteMode::CreateOnly } else { WriteMode::Replace };
    let mut pending = blocking(&d.root, move |root| root.create(&path, mode, write_mode)).await?;
    write_body(pending.file().try_clone().map_err(|e| Error::io("dup", e))?, body, "write").await?;
    blocking(&d.root, move |_| pending.commit()).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// Writes an upload body to `file` from one blocking thread, instead of a
/// hop to the blocking pool for every chunk.
async fn write_body(file: std::fs::File, mut body: BodyStream, what: &'static str) -> Result<(), ApiError> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(8);
    let writer = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut file = file;
        while let Some(chunk) = rx.blocking_recv() {
            std::io::Write::write_all(&mut file, &chunk)?;
        }
        Ok(())
    });
    let mut read = Ok(());
    while let Some(chunk) = body.next().await {
        match chunk {
            // A closed channel means the writer failed; its error is reported below.
            Ok(chunk) => {
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
            Err(e) => {
                read = Err(ApiError::bad(format!("read body: {e}")));
                break;
            }
        }
    }
    drop(tx);
    let written = writer.await.map_err(|e| Error::io(what, std::io::Error::other(e)))?;
    read?;
    written.map_err(|e| Error::io(what, e))?;
    Ok(())
}

async fn delete_file(d: Arc<Daemon>, req: Request) -> ApiResult {
    let recursive = Query::parse(req.uri()).bool("recursive")?;
    let path = file_path(req.uri())?;
    blocking(&d.root, move |root| root.remove(&path, recursive)).await?;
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
    blocking(&d.root, move |root| root.transfer(&src, &dst, how, overwrite)).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

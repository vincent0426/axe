//! The MCP endpoint, driven over a Unix socket with plain HTTP/1.1, as an
//! MCP client would.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::disallowed_methods, reason = "test code")]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

struct Axed {
    child: Child,
    root: tempfile::TempDir,
    socket: PathBuf,
}

impl Drop for Axed {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Starts axed with MCP on a Unix socket, which needs a token unless
/// `auth` is false.
fn start(auth: bool, extra: &[&str]) -> Axed {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("ws")).unwrap();
    let socket = root.path().join("mcp.sock");
    let query = if auth { "" } else { "?auth=none" };
    #[allow(clippy::zombie_processes, reason = "Axed::drop waits")]
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_axed"))
        .args(["--cgroups=off", "--agent-sandbox=false", "--log-format", "text"])
        .arg(format!("--listen=unix://{}?auth=none", root.path().join("grpc.sock").display()))
        .arg(format!("--mcp-listen=unix://{}{query}", socket.display()))
        .arg("--root-dir")
        .arg(root.path().join("ws"))
        .args(extra)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..200 {
        if UnixStream::connect(&socket).is_ok() {
            return Axed { child, root, socket };
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("axed did not start");
}

struct Reply {
    status: u16,
    head: String,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("{e}: {}", self.body))
    }
}

impl Axed {
    fn http(&self, method: &str, headers: &[(&str, &str)], body: &str) -> Reply {
        let mut req = format!("{method} /mcp HTTP/1.1\r\nHost: axed\r\nConnection: close\r\n");
        req += "Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n";
        for (k, v) in headers {
            req += &format!("{k}: {v}\r\n");
        }
        req += &format!("Content-Length: {}\r\n\r\n{body}", body.len());
        let mut conn = UnixStream::connect(&self.socket).unwrap();
        conn.write_all(req.as_bytes()).unwrap();
        let mut raw = String::new();
        conn.read_to_string(&mut raw).unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        let status = head[9..12].parse().unwrap();
        Reply { status, head: head.to_ascii_lowercase(), body: body.to_string() }
    }

    /// A request as a client of the 2025 revisions sends it.
    fn legacy(&self, method: &str, params: Value) -> Reply {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        self.http("POST", &[], &body.to_string())
    }

    /// A request as a 2026-07-28 client sends it: the version in `_meta`
    /// and the headers that mirror the body.
    fn modern(&self, method: &str, mut params: Value) -> Reply {
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        let body = json!({ "jsonrpc": "2.0", "id": "a", "method": method, "params": params });
        let name = params["name"].as_str().unwrap_or_default().to_string();
        let mut headers = vec![("MCP-Protocol-Version", "2026-07-28"), ("Mcp-Method", method)];
        if method == "tools/call" {
            headers.push(("Mcp-Name", &name));
        }
        self.http("POST", &headers, &body.to_string())
    }

    /// Calls a tool and returns its result.
    fn tool(&self, name: &str, arguments: Value) -> Value {
        let reply = self.legacy("tools/call", json!({ "name": name, "arguments": arguments }));
        assert_eq!(reply.status, 200, "{}", reply.body);
        reply.json()["result"].clone()
    }

    /// Calls a tool that must succeed and returns its structured result
    /// and its text.
    fn ok(&self, name: &str, arguments: Value) -> (Value, String) {
        let result = self.tool(name, arguments);
        assert_eq!(result["isError"], false, "{result}");
        let text = result["content"].as_array().unwrap().iter().map(|c| c["text"].as_str().unwrap()).collect();
        (result["structuredContent"].clone(), text)
    }

    /// The first text block of a successful tool call: the output or file
    /// content, before any status lines.
    fn data(&self, name: &str, arguments: Value) -> (Value, String) {
        let result = self.tool(name, arguments);
        assert_eq!(result["isError"], false, "{result}");
        (result["structuredContent"].clone(), result["content"][0]["text"].as_str().unwrap_or_default().into())
    }

    fn error(&self, name: &str, arguments: Value) -> String {
        let result = self.tool(name, arguments);
        assert_eq!(result["isError"], true, "{result}");
        result["content"][0]["text"].as_str().unwrap().to_string()
    }
}

#[test]
fn legacy_clients_initialize_and_list_the_tools() {
    let d = start(false, &[]);
    let init = d.legacy(
        "initialize",
        json!({ "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "t", "version": "1" } }),
    );
    assert_eq!(init.status, 200);
    let result = &init.json()["result"];
    assert_eq!(result["protocolVersion"], "2025-06-18");
    assert_eq!(result["serverInfo"]["name"], "axed");
    assert!(result["capabilities"]["tools"].is_object());
    let older = d.legacy("initialize", json!({ "protocolVersion": "2024-11-05", "capabilities": {} }));
    assert_eq!(older.json()["result"]["protocolVersion"], "2025-11-25", "an unsupported version gets the newest");

    let initialized = d.http("POST", &[], r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
    assert_eq!((initialized.status, initialized.body.as_str()), (202, ""));
    assert_eq!(d.legacy("ping", json!({})).json()["result"], json!({}));

    let list =
        d.http("POST", &[("MCP-Protocol-Version", "2025-06-18")], r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#);
    let names: Vec<_> = list.json()["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        names,
        ["run", "read_output", "send_input", "kill", "list_processes", "read_file", "write_file", "list_dir"]
    );
    let unsupported =
        d.http("POST", &[("MCP-Protocol-Version", "1999-01-01")], r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#);
    assert_eq!(unsupported.status, 400);
    assert_eq!(unsupported.json()["error"]["code"], -32022);
    let unknown = d.legacy("resources/list", json!({}));
    assert_eq!((unknown.status, unknown.json()["error"]["code"].clone()), (200, json!(-32601)));
}

#[test]
fn modern_clients_send_their_version_and_matching_headers_with_each_request() {
    let d = start(false, &[]);
    let discover = d.modern("server/discover", json!({}));
    assert_eq!(discover.status, 200, "{}", discover.body);
    let result = &discover.json()["result"];
    assert_eq!(result["supportedVersions"], json!(["2026-07-28"]));
    assert_eq!(result["resultType"], "complete");
    assert_eq!(result["_meta"]["io.modelcontextprotocol/serverInfo"]["name"], "axed");

    let call = d.modern("tools/call", json!({ "name": "run", "arguments": { "command": "echo hi" } }));
    assert_eq!(call.status, 200, "{}", call.body);
    assert_eq!(call.json()["result"]["resultType"], "complete");
    assert_eq!(call.json()["result"]["structuredContent"]["exit_code"], 0);

    let meta = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    });
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": { "name": "run", "arguments": {}, "_meta": meta } }).to_string();
    let no_name = d.http("POST", &[("MCP-Protocol-Version", "2026-07-28"), ("Mcp-Method", "tools/call")], &body);
    assert_eq!((no_name.status, no_name.json()["error"]["code"].clone()), (400, json!(-32020)));
    let wrong_method = d.http(
        "POST",
        &[("MCP-Protocol-Version", "2026-07-28"), ("Mcp-Method", "tools/list"), ("Mcp-Name", "run")],
        &body,
    );
    assert_eq!(wrong_method.json()["error"]["code"], -32020);

    let future = body.replace("2026-07-28", "2099-01-01");
    let unsupported = d.http(
        "POST",
        &[("MCP-Protocol-Version", "2099-01-01"), ("Mcp-Method", "tools/call"), ("Mcp-Name", "run")],
        &future,
    );
    assert_eq!(unsupported.status, 400);
    let error = &unsupported.json()["error"];
    assert_eq!(error["code"], -32022);
    assert_eq!(error["data"]["requested"], "2099-01-01");
    assert!(error["data"]["supported"].as_array().unwrap().contains(&json!("2026-07-28")));

    let no_capabilities = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": "run", "arguments": {}, "_meta": { "io.modelcontextprotocol/protocolVersion": "2026-07-28" },
    } })
    .to_string();
    let r = d.http(
        "POST",
        &[("MCP-Protocol-Version", "2026-07-28"), ("Mcp-Method", "tools/call"), ("Mcp-Name", "run")],
        &no_capabilities,
    );
    assert_eq!((r.status, r.json()["error"]["code"].clone()), (400, json!(-32602)));
    let unknown = d.modern("ping", json!({}));
    assert_eq!((unknown.status, unknown.json()["error"]["code"].clone()), (404, json!(-32601)));
}

#[test]
fn the_endpoint_takes_single_json_rpc_messages_by_post() {
    let d = start(false, &[]);
    let get = d.http("GET", &[], "");
    assert_eq!(get.status, 405);
    assert!(get.head.contains("allow: post"), "{}", get.head);
    let batch = d.http("POST", &[], r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#);
    assert_eq!((batch.status, batch.json()["error"]["code"].clone()), (400, json!(-32600)));
    let null_id = d.http("POST", &[], r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#);
    assert_eq!((null_id.status, null_id.json()["error"]["code"].clone()), (400, json!(-32600)));
    let garbage = d.http("POST", &[], "{not json");
    assert_eq!((garbage.status, garbage.json()["error"]["code"].clone()), (400, json!(-32700)));
    let unknown_tool = d.legacy("tools/call", json!({ "name": "nope", "arguments": {} }));
    assert_eq!(unknown_tool.json()["error"]["code"], -32602);
    let bad_args = d.error("run", json!({ "command": "true", "colour": "blue" }));
    assert!(bad_args.contains("unknown field `colour`"), "{bad_args}");
}

#[test]
fn a_token_guards_the_endpoint_and_browsers_need_one() {
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "s3cret").unwrap();
    let d = start(true, &["--auth-token-file", token.path().to_str().unwrap()]);
    let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let denied = d.http("POST", &[], ping);
    assert_eq!(denied.status, 401);
    assert!(denied.head.contains("www-authenticate: bearer"), "{}", denied.head);
    assert_eq!(d.http("POST", &[("Authorization", "Bearer nope")], ping).status, 401);
    assert_eq!(d.http("POST", &[("Authorization", "Bearer s3cret")], ping).status, 200);
    let browser = d.http("POST", &[("Authorization", "Bearer s3cret"), ("Origin", "https://example.com")], ping);
    assert_eq!(browser.status, 200);

    let open = start(false, &[]);
    assert_eq!(open.http("POST", &[("Origin", "https://example.com")], ping).status, 403);
}

#[test]
fn run_returns_the_exit_and_output_of_a_command_that_finishes() {
    let d = start(false, &[]);
    std::fs::create_dir(d.root.path().join("ws/sub")).unwrap();
    let (s, text) = d.ok("run", json!({ "command": "pwd; echo $GREETING; echo oops >&2; exit 3", "cwd": "sub", "env": { "GREETING": "hello" } }));
    assert_eq!(s["state"], "exited");
    assert_eq!(s["exit_code"], 3);
    let ws = d.root.path().join("ws/sub").canonicalize().unwrap();
    assert!(text.contains(&format!("{}\n", ws.display())) && text.contains("hello\n"), "{text}");
    assert!(text.contains("oops\n") && text.contains("exited with code 3"), "{text}");
    assert_eq!(
        s["output"].as_str().unwrap(),
        text.split("[process").next().unwrap(),
        "structured content carries the output"
    );

    let (_, text) = d.ok("run", json!({ "command": "[[ -n $BASH_VERSION ]] && echo bash" }));
    assert!(text.starts_with("bash\n"), "commands run in bash: {text}");

    let (s, _) = d.ok("run", json!({ "command": "cat", "input": "fed in" }));
    assert_eq!(d.data("read_output", json!({ "process": s["id"] })).1, "fed in");

    let (s, text) = d.ok("run", json!({ "command": "sleep 5", "timeout_seconds": 0.2 }));
    assert_eq!(s["exit_reason"], "timed_out", "{text}");
    let missing = d.error("run", json!({ "command": "true", "cwd": "nowhere" }));
    assert!(missing.contains("cwd"), "{missing}");
}

#[test]
fn a_command_still_running_is_followed_from_its_next_offset() {
    let d = start(false, &[]);
    let (s, text) =
        d.ok("run", json!({ "command": "echo first; sleep 0.5; echo second", "wait_seconds": 0.1, "name": "job" }));
    assert_eq!(s["state"], "running", "{text}");
    assert!(text.starts_with("first\n"), "{text}");
    let (s, rest) = d.data("read_output", json!({ "process": "job", "offset": s["next_offset"], "wait_seconds": 10 }));
    assert_eq!((s["state"].as_str(), rest.as_str()), (Some("exited"), "second\n"));

    let (s, _) =
        d.ok("run", json!({ "command": "read line; echo got $line", "keep_input_open": true, "wait_seconds": 0 }));
    let id = s["id"].as_str().unwrap().to_string();
    let (listed, _) = d.ok("list_processes", json!({}));
    assert!(listed["processes"].as_array().unwrap().iter().any(|p| p["id"] == id.as_str() && p["state"] == "running"));
    d.ok("send_input", json!({ "process": id, "input": "ping\n", "close": true }));
    let (s, out) = d.data("read_output", json!({ "process": id, "wait_seconds": 10 }));
    assert_eq!((s["exit_code"].as_i64(), out.as_str()), (Some(0), "got ping\n"));

    let (s, _) = d.ok("run", json!({ "command": "sleep 60", "wait_seconds": 0 }));
    let (s, text) = d.ok("kill", json!({ "process": s["id"], "signal": "KILL" }));
    assert_eq!((s["state"].as_str(), s["signal"].as_i64()), (Some("exited"), Some(9)), "{text}");
    assert!(d.error("kill", json!({ "process": "job", "signal": "NOPE" })).contains("unknown signal"));
    assert!(d.error("read_output", json!({ "process": "missing" })).contains("no process"));
}

#[test]
fn a_command_on_a_terminal_is_interrupted_by_ctrl_c() {
    let d = start(false, &[]);
    let (_, text) = d.ok("run", json!({ "command": "test -t 0 && test -t 1 && echo tty", "terminal": true }));
    assert!(text.starts_with("tty\r\n"), "{text}");

    let script = "trap 'echo interrupted' INT; echo ready; sleep 30; echo survived";
    let (s, mut out) = d.data("run", json!({ "command": script, "terminal": true, "wait_seconds": 0.5 }));
    let id = s["id"].clone();
    let mut offset = s["next_offset"].clone();
    for _ in 0..100 {
        if out.contains("ready") {
            break;
        }
        let (s, more) = d.data("read_output", json!({ "process": id, "offset": offset, "wait_seconds": 0.1 }));
        (out, offset) = (out + &more, s["next_offset"].clone());
    }
    d.ok("send_input", json!({ "process": id, "input": "\u{3}" }));
    let (s, out) = d.data("read_output", json!({ "process": id, "offset": offset, "wait_seconds": 10 }));
    assert_eq!(s["exit_code"], 0, "{out}");
    assert!(out.contains("interrupted") && out.contains("survived"), "{out}");
}

#[test]
fn run_returns_once_the_output_shows_the_command_is_ready() {
    let d = start(false, &[]);
    let command = "echo starting; sleep 0.5; echo listening; sleep 30";
    let started = Instant::now();
    let (s, text) = d.ok("run", json!({ "command": command, "ready_output": "listening", "wait_seconds": 20 }));
    assert_eq!((s["ready"].as_str(), s["state"].as_str()), (Some("ready"), Some("running")), "{text}");
    assert!(text.starts_with("starting\nlistening\n") && text.contains("[ready]"), "{text}");
    assert!(started.elapsed() < Duration::from_secs(10));
    d.ok("kill", json!({ "process": s["id"], "signal": "KILL" }));

    let (s, text) = d.ok("run", json!({ "command": "echo failed; exit 2", "ready_output": "listening" }));
    assert_eq!((s["ready"].as_str(), s["exit_code"].as_i64()), (Some("exited"), Some(2)), "{text}");
    let command = "sleep 1; echo listening; sleep 30";
    let (s, text) = d.ok("run", json!({ "command": command, "ready_output": "listening", "wait_seconds": 0.2 }));
    assert_eq!((s["ready"].as_str(), s["state"].as_str()), (Some("timed_out"), Some("running")), "{text}");
    let id = s["id"].clone();
    let (s, text) = d.ok("read_output", json!({ "process": id, "ready_output": "listening", "wait_seconds": 20 }));
    assert_eq!((s["ready"].as_str(), s["state"].as_str()), (Some("ready"), Some("running")), "{text}");
    d.ok("kill", json!({ "process": id, "signal": "KILL" }));

    let both = d.error("run", json!({ "command": "true", "ready_output": "x", "ready_port": 80 }));
    assert!(both.contains("not both"), "{both}");
}

#[test]
fn run_returns_once_something_listens_on_the_port() {
    let d = start(false, &[]);
    let port = unused_port();
    let command = format!("sleep 0.5; exec python3 -m http.server -b 127.0.0.1 {port}");
    let started = Instant::now();
    let (s, text) = d.ok("run", json!({ "command": command, "ready_port": port, "wait_seconds": 20 }));
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!((s["ready"].as_str(), s["state"].as_str()), (Some("ready"), Some("running")), "{text}");
    std::net::TcpStream::connect(("127.0.0.1", port)).expect("the server accepts connections");
    d.ok("kill", json!({ "process": s["id"], "signal": "KILL" }));
}

#[test]
fn input_to_a_process_that_is_not_reading_is_not_queued_twice() {
    let d = start(false, &[]);
    let (s, _) = d.ok("run", json!({ "command": "sleep 60", "keep_input_open": true, "wait_seconds": 0 }));
    let big = "x".repeat(1 << 20);
    let (_, text) = d.ok("send_input", json!({ "process": s["id"], "input": big }));
    assert!(text.contains("not reading"), "{text}");
    let refused = d.error("send_input", json!({ "process": s["id"], "input": "more" }));
    assert!(refused.contains("has not read the input sent earlier"), "{refused}");
    d.ok("kill", json!({ "process": s["id"], "signal": "KILL" }));
}

#[test]
fn processes_are_listed_with_long_commands_cut_short() {
    let d = start(false, &[]);
    let script = format!(": {}", "é".repeat(50_000));
    d.ok("run", json!({ "command": script }));
    let (listed, text) = d.ok("list_processes", json!({}));
    assert!(text.len() < 1000, "{} bytes", text.len());
    let shown = listed["processes"][0]["command"][2].as_str().unwrap();
    assert!(script.starts_with(shown) && (199..=200).contains(&shown.len()), "{shown}");
}

#[test]
fn output_larger_than_max_bytes_is_read_in_pieces_without_splitting_characters() {
    let d = start(false, &[]);
    let (s, excerpt) = d.data("run", json!({ "command": "printf 'aé%.0s' $(seq 100)", "max_bytes": 100 }));
    assert!(!excerpt.contains('\u{fffd}'), "{excerpt}");
    assert_eq!(
        (s["state"].as_str(), s["output_end"].as_u64()),
        (Some("exited"), Some(300)),
        "run waits for the exit past max_bytes"
    );
    let id = s["id"].clone();
    let mut all = String::new();
    let mut offset = 0;
    while offset < 300 {
        let (s, piece) =
            d.data("read_output", json!({ "process": id, "offset": offset, "max_bytes": 99, "wait_seconds": 5 }));
        assert!(!piece.contains('\u{fffd}'), "{piece}");
        all += &piece;
        offset = s["next_offset"].as_u64().unwrap();
    }
    assert_eq!(all, "aé".repeat(100));
}

#[test]
fn run_returns_the_start_and_the_end_of_output_larger_than_max_bytes() {
    let d = start(false, &[]);
    let command = "echo first line; head -c 100000 /dev/zero | tr '\\0' x; echo; echo last line; sleep 1; echo later";
    let (s, text) = d.data("run", json!({ "command": command, "max_bytes": 1000, "wait_seconds": 0.5 }));
    assert_eq!(s["state"], "running", "{text}");
    assert!(text.starts_with("first line\n") && text.ends_with("x\nlast line\n"), "{text}");
    assert!(text.len() < 1100, "{} bytes", text.len());
    let omitted = text.lines().find(|l| l.contains("left out")).unwrap();
    let from: u64 = omitted.rsplit("offset ").next().unwrap().split(' ').next().unwrap().parse().unwrap();
    let (_, gap) = d.data("read_output", json!({ "process": s["id"], "offset": from, "max_bytes": 10 }));
    assert_eq!(gap, "x".repeat(10), "{omitted}");

    let (s, later) =
        d.data("read_output", json!({ "process": s["id"], "offset": s["next_offset"], "wait_seconds": 10 }));
    assert_eq!((s["state"].as_str(), later.as_str()), (Some("exited"), "later\n"));
}

#[test]
fn the_end_of_the_output_is_read_with_tail() {
    let d = start(false, &[]);
    let (s, _) = d.ok("run", json!({ "command": "seq 1 20000", "max_bytes": 10 }));
    let id = s["id"].clone();
    let (s, out) = d.data("read_output", json!({ "process": id, "tail": 12 }));
    assert_eq!((out.as_str(), s["next_offset"].as_u64()), ("19999\n20000\n", s["output_end"].as_u64()));
    let (_, out) = d.data("read_output", json!({ "process": id, "tail": 5000, "max_bytes": 6 }));
    assert_eq!(out, "20000\n", "tail is at most max_bytes");

    let (s, _) = d.ok("run", json!({ "command": "printf 'aé%.0s' $(seq 100)" }));
    let id = s["id"].clone();
    let tails: Vec<String> = [1, 2, 4, 1000]
        .iter()
        .map(|t| d.data("read_output", json!({ "process": id, "tail": t })).0["output"].as_str().unwrap().into())
        .collect();
    assert_eq!(tails, ["", "é", "aé", &"aé".repeat(100)], "a tail starts at a character boundary");

    let (s, _) = d.ok("run", json!({ "command": "echo start; sleep 0.3; echo done", "wait_seconds": 0 }));
    let (s, out) = d.data("read_output", json!({ "process": s["id"], "tail": 5, "wait_seconds": 10 }));
    assert_eq!((s["state"].as_str(), out.as_str()), (Some("exited"), "done\n"), "a tail waits for the exit first");

    let both = d.error("read_output", json!({ "process": id, "tail": 1, "offset": 0 }));
    assert!(both.contains("not both"), "{both}");
}

#[test]
fn files_are_written_atomically_read_back_and_listed_inside_the_root() {
    let d = start(false, &[]);
    d.ok("write_file", json!({ "path": "deep/new/notes.txt", "content": "line one\n" }));
    d.ok("write_file", json!({ "path": "deep/new/notes.txt", "content": "line two\n", "append": true }));
    assert_eq!(d.data("read_file", json!({ "path": "deep/new/notes.txt" })).1, "line one\nline two\n");
    let (s, text) = d.ok("read_file", json!({ "path": "deep/new/notes.txt", "offset": 5, "max_bytes": 3 }));
    assert_eq!(s["next_offset"], 8);
    assert!(text.starts_with("one") && text.contains("offset 8"), "{text}");

    let script = d.root.path().join("ws/run.sh");
    std::fs::write(&script, "old").unwrap();
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    d.ok("write_file", json!({ "path": "run.sh", "content": "#!/bin/sh\necho ran\n" }));
    let mode = std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&script).unwrap().permissions());
    assert_eq!(mode & 0o777, 0o755, "a replaced file keeps its permissions");

    d.ok("write_file", json!({ "path": "blob", "content": "AP8BAg==", "encoding": "base64" }));
    assert_eq!(std::fs::read(d.root.path().join("ws/blob")).unwrap(), [0, 255, 1, 2]);
    let (s, b64) = d.data("read_file", json!({ "path": "blob" }));
    assert_eq!((s["encoding"].as_str(), b64.as_str()), (Some("base64"), "AP8BAg=="));
    assert_eq!(s["content"], "AP8BAg==", "structured content carries the file");

    let (s, listing) = d.ok("list_dir", json!({}));
    assert!(listing.contains("deep/\n") && listing.contains("run.sh\t19 bytes"), "{listing}");
    assert_eq!(s["entries"].as_array().unwrap().len(), 3);
    assert!(d.ok("list_dir", json!({ "path": "deep", "depth": 2 })).1.contains("new/notes.txt"));

    std::os::unix::fs::symlink("/etc", d.root.path().join("ws/etc")).unwrap();
    for escape in [json!({ "path": "../outside" }), json!({ "path": "etc/hostname" })] {
        let err = d.error("read_file", escape.clone());
        assert!(!err.is_empty(), "{escape}");
    }
    assert!(!d.error("write_file", json!({ "path": "etc/x", "content": "" })).is_empty());
    assert!(d.error("read_file", json!({ "path": "deep" })).contains("list_dir"));
}

/// A free port below the kernel's ephemeral range (from 32768 by default),
/// so no socket another test binds to port 0 can take it meanwhile.
fn unused_port() -> u16 {
    let start = 20_000 + (std::process::id() % 10_000) as u16;
    (start..32_768).find(|&p| std::net::TcpListener::bind(("127.0.0.1", p)).is_ok()).expect("a free port")
}

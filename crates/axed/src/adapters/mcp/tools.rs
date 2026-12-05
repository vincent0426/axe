//! The MCP tools, each a thin mapping onto the engine's processes or the
//! confined filesystem.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::num::NonZeroU16;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Duration;

use axe::fs::{Kind, ListLimits, Opened, WriteMode};
use axe::output::{Delivery, Item};
use axe::reaper::ExitStatus;
use axe::{
    Command, Event, ExitReason, Limits, Process, ProcessId, Ready, ReadyOutput, Replay, SignalTarget, SpawnOptions,
    Status, Waited,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use crate::Daemon;
use crate::exec;
use crate::fileio::blocking;

const DEFAULT_MAX_BYTES: usize = 64 << 10;
const MAX_BYTES: usize = 1 << 20;
const RUN_WAIT: f64 = 30.0;
const KILL_WAIT: f64 = 5.0;
const MAX_WAIT: f64 = 300.0;
const INPUT_WAIT: Duration = Duration::from_secs(10);
/// Columns and rows of the terminal `run` gives a command.
const TERMINAL: (u32, u32) = (120, 40);
const MAX_DEPTH: usize = 10;
const LIST_LIMITS: ListLimits = ListLimits { max_entries: 2_000, max_name_bytes: 1 << 20 };

/// The tool definitions `tools/list` returns.
pub fn list() -> Value {
    let process = json!({ "type": "string", "description": "Process id, or the name given to run." });
    let max_bytes = json!({
        "type": "integer", "minimum": 1, "maximum": MAX_BYTES,
        "description": format!(
            "Most bytes to return (default {DEFAULT_MAX_BYTES}, at most {MAX_BYTES}). Pass less if your client limits \
            the size of a tool result."
        )
    });
    let ready_port = json!({
        "type": "integer", "minimum": 1, "maximum": 65535,
        "description": "Return once something in the sandbox listens on this TCP port, instead of waiting only for the exit. Not with ready_output."
    });
    let ready_output = json!({
        "type": "string", "minLength": 1, "maxLength": axe::MAX_READY_OUTPUT,
        "description": "Return once the output contains this text, instead of waiting only for the exit. Not with ready_port."
    });
    let read_only = json!({ "readOnlyHint": true, "openWorldHint": false });
    json!([
        {
            "name": "run",
            "title": "Run a command",
            "description": "Runs a shell command (bash -c, or /bin/sh -c without bash) in the sandbox and waits up to wait_seconds for it to \
                exit, returning its exit status and combined stdout and stderr: all of it, or its first and last \
                max_bytes / 2 when there is more. With ready_port or ready_output, returns as soon as a server \
                is ready instead. A command still running then keeps \
                running in the background: continue with read_output from next_offset, send it input with \
                send_input if keep_input_open was set, or stop it with kill.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command line." },
                    "cwd": { "type": "string", "description": "Working directory, relative to the sandbox root (default the root)." },
                    "env": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Environment variables to set." },
                    "input": { "type": "string", "description": "Text written to the command's stdin." },
                    "keep_input_open": { "type": "boolean", "description": "Keep stdin open for send_input instead of closing it after input." },
                    "terminal": { "type": "boolean", "description": "Run on a 120x40 terminal instead of pipes, for programs that need one. Output is one stream with input echoed, and send_input of \"\\u0003\" (Ctrl-C) interrupts the foreground job." },
                    "timeout_seconds": { "type": "number", "exclusiveMinimum": 0, "description": "Kill the command after this long. The sandbox may set a default and a maximum." },
                    "wait_seconds": { "type": "number", "minimum": 0, "maximum": MAX_WAIT, "description": format!("How long to wait for the command to exit before returning (default {RUN_WAIT}).") },
                    "name": { "type": "string", "description": "Name to find the process by later; unique among running processes." },
                    "ready_port": ready_port,
                    "ready_output": ready_output,
                    "max_bytes": max_bytes,
                },
                "required": ["command"],
                "additionalProperties": false,
            },
        },
        {
            "name": "read_output",
            "title": "Read process output",
            "description": "Returns a process's combined stdout and stderr from offset, or its last tail bytes, \
                and its state. With wait_seconds, waits up to that long for the process to exit, or with ready_port or \
                ready_output, to be ready, first. Output is \
                retained up to a limit; older output is discarded and reported as dropped.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "process": process,
                    "offset": { "type": "integer", "minimum": 0, "description": "Byte offset to read from, usually the next_offset of the last call (default the oldest retained byte)." },
                    "tail": { "type": "integer", "minimum": 0, "description": "Return the last this many bytes of output instead, at most max_bytes, as of when the call returns. Not with offset." },
                    "wait_seconds": { "type": "number", "minimum": 0, "maximum": MAX_WAIT, "description": "How long to wait for the process to exit before returning (default 0)." },
                    "ready_port": ready_port,
                    "ready_output": ready_output,
                    "max_bytes": max_bytes,
                },
                "required": ["process"],
                "additionalProperties": false,
            },
            "annotations": read_only,
        },
        {
            "name": "send_input",
            "title": "Send input to a process",
            "description": "Writes text to the stdin of a process started with keep_input_open or terminal, and closes stdin if close is set. Fails while the process has not read the input sent earlier.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "process": process,
                    "input": { "type": "string", "description": "Text to write, including any newline." },
                    "close": { "type": "boolean", "description": "Close stdin after writing." },
                },
                "required": ["process"],
                "additionalProperties": false,
            },
            "annotations": { "openWorldHint": false },
        },
        {
            "name": "kill",
            "title": "Signal a process",
            "description": "Sends a signal to a process and its process group, then waits up to wait_seconds for it to exit.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "process": process,
                    "signal": { "type": "string", "description": "Signal name or number, such as TERM, KILL or INT (default TERM)." },
                    "wait_seconds": { "type": "number", "minimum": 0, "maximum": MAX_WAIT, "description": format!("How long to wait for the process to exit (default {KILL_WAIT}).") },
                },
                "required": ["process"],
                "additionalProperties": false,
            },
            "annotations": { "idempotentHint": true, "openWorldHint": false },
        },
        {
            "name": "list_processes",
            "title": "List processes",
            "description": "Lists the processes the sandbox tracks, running and recently exited. Shows the first 200 bytes of each command argument.",
            "inputSchema": { "type": "object", "additionalProperties": false },
            "annotations": read_only,
        },
        {
            "name": "read_file",
            "title": "Read a file",
            "description": "Reads a file in the sandbox from offset. Text comes back as is; a file that is not UTF-8 \
                comes back base64-encoded.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path relative to the sandbox root." },
                    "offset": { "type": "integer", "minimum": 0, "description": "Byte offset to read from (default 0)." },
                    "max_bytes": max_bytes,
                    "encoding": { "type": "string", "enum": ["text", "base64"], "description": "Force base64 for binary files (default text, falling back to base64)." },
                },
                "required": ["path"],
                "additionalProperties": false,
            },
            "annotations": read_only,
        },
        {
            "name": "write_file",
            "title": "Write a file",
            "description": "Writes a file in the sandbox, creating missing parent directories. Replacing a file is \
                atomic: readers see the old content or the new, never a mix. An existing file keeps its permissions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path relative to the sandbox root." },
                    "content": { "type": "string", "description": "The file's content." },
                    "encoding": { "type": "string", "enum": ["text", "base64"], "description": "How content is encoded (default text)." },
                    "append": { "type": "boolean", "description": "Append to the file instead of replacing it." },
                },
                "required": ["path", "content"],
                "additionalProperties": false,
            },
            "annotations": { "destructiveHint": true, "openWorldHint": false },
        },
        {
            "name": "list_dir",
            "title": "List a directory",
            "description": "Lists a directory in the sandbox: names, with a trailing / for directories, and file sizes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path relative to the sandbox root (default the root)." },
                    "depth": { "type": "integer", "minimum": 1, "maximum": MAX_DEPTH, "description": "Levels to descend (default 1)." },
                },
                "additionalProperties": false,
            },
            "annotations": read_only,
        },
    ])
}

/// Runs a tool. `None` if there is no tool by that name. A tool that fails
/// returns its error as the result, for the model to read.
pub async fn call(daemon: &Daemon, name: &str, args: Value) -> Option<Map<String, Value>> {
    let result = match name {
        "run" => run(daemon, args).await,
        "read_output" => read_output(daemon, args).await,
        "send_input" => send_input(daemon, args).await,
        "kill" => kill(daemon, args).await,
        "list_processes" => list_processes(daemon, args),
        "read_file" => read_file(daemon, args).await,
        "write_file" => write_file(daemon, args).await,
        "list_dir" => list_dir(daemon, args).await,
        _ => return None,
    };
    Some(result.unwrap_or_else(|Failure(message)| {
        let mut m = Map::new();
        m.insert("content".into(), json!([{ "type": "text", "text": message }]));
        m.insert("isError".into(), true.into());
        m
    }))
}

struct Failure(String);

impl From<axe::Error> for Failure {
    fn from(e: axe::Error) -> Self {
        Failure(e.to_string())
    }
}

impl From<tonic::Status> for Failure {
    fn from(s: tonic::Status) -> Self {
        Failure(s.message().to_string())
    }
}

type Outcome = Result<Map<String, Value>, Failure>;

/// A result for the model: `texts` as text blocks, and `structured` for
/// clients that read structured content. Clients may show the model either
/// one, so each must carry everything the call returned.
fn reply(texts: impl IntoIterator<Item = String>, structured: Value) -> Outcome {
    let content: Vec<Value> =
        texts.into_iter().filter(|t| !t.is_empty()).map(|t| json!({ "type": "text", "text": t })).collect();
    let mut m = Map::new();
    m.insert("content".into(), content.into());
    m.insert("structuredContent".into(), structured);
    m.insert("isError".into(), false.into());
    Ok(m)
}

fn parse<T: DeserializeOwned>(args: Value) -> Result<T, Failure> {
    serde_json::from_value(args).map_err(|e| Failure(format!("invalid arguments: {e}")))
}

fn wait_for(seconds: Option<f64>, default: f64) -> Result<Duration, Failure> {
    let s = seconds.unwrap_or(default);
    if s.is_nan() || s < 0.0 {
        return Err(Failure("wait_seconds must be a non-negative number".into()));
    }
    Ok(Duration::from_secs_f64(s.min(MAX_WAIT)))
}

fn max_bytes(n: Option<usize>) -> Result<usize, Failure> {
    match n.unwrap_or(DEFAULT_MAX_BYTES) {
        0 => Err(Failure("max_bytes must be positive".into())),
        n => Ok(n.min(MAX_BYTES)),
    }
}

fn lookup(daemon: &Daemon, process: &str) -> Result<Arc<Process>, Failure> {
    let sup = &daemon.supervisor;
    process
        .parse::<ProcessId>()
        .ok()
        .and_then(|id| sup.get(id))
        .or_else(|| sup.get_by_name(process))
        .ok_or_else(|| Failure(format!("no process {process:?}; list_processes shows the processes there are")))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunArgs {
    command: String,
    #[serde(default)]
    cwd: String,
    #[serde(default)]
    env: BTreeMap<String, String>,
    input: Option<String>,
    #[serde(default)]
    keep_input_open: bool,
    #[serde(default)]
    terminal: bool,
    timeout_seconds: Option<f64>,
    wait_seconds: Option<f64>,
    name: Option<String>,
    ready_port: Option<NonZeroU16>,
    ready_output: Option<String>,
    max_bytes: Option<usize>,
}

async fn run(daemon: &Daemon, args: Value) -> Outcome {
    let a: RunArgs = parse(args)?;
    if a.command.trim().is_empty() {
        return Err(Failure("command is empty".into()));
    }
    let wait = wait_for(a.wait_seconds, RUN_WAIT)?;
    let ready = ready(a.ready_port, a.ready_output)?;
    let max = max_bytes(a.max_bytes)?;
    let timeout = match a.timeout_seconds {
        None => None,
        Some(s) => Some(
            Duration::try_from_secs_f64(s)
                .ok()
                .filter(|d| !d.is_zero())
                .ok_or_else(|| Failure("timeout_seconds must be a positive number".into()))?,
        ),
    };
    let mut cmd = Command::new(vec![shell().into(), "-c".into(), a.command], exec::cwd(&daemon.root, &a.cwd)?);
    cmd.env = a.env.into_iter().collect();
    cmd.limits = daemon.child_limits(Limits { timeout, ..Limits::default() })?;
    cmd.user = daemon.user(String::new()).await?;
    cmd.stdio = exec::stdio(a.terminal.then_some(TERMINAL), a.input.is_some() || a.keep_input_open);
    let opts = SpawnOptions { keep: true, name: a.name.filter(|n| !n.is_empty()), ..SpawnOptions::default() };
    let (process, _) = daemon.supervisor.spawn(cmd, opts)?;
    if let Some(input) = a.input {
        // In the background: a command that never reads its input must not
        // hold up the reply.
        let p = Arc::clone(&process);
        let close = !a.keep_input_open;
        tokio::spawn(async move {
            let written = async {
                p.write_stdin(input.as_bytes(), None).await?;
                if close {
                    p.end_input().await?;
                }
                Ok::<_, axe::Error>(())
            };
            if let Err(e) = written.await {
                tracing::debug!(process = %p.id(), error = %e, "writing a command's input failed");
            }
        });
    }
    let waited = settle(&process, ready, wait).await?;
    let read = excerpt(&process, max).await?;
    describe(&process, read, waited)
}

/// bash where the image has it, since models write bash; checked on each
/// call because a command can install it.
fn shell() -> &'static str {
    match rustix::fs::access("/bin/bash", rustix::fs::Access::EXEC_OK) {
        Ok(()) => "/bin/bash",
        Err(_) => "/bin/sh",
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadOutputArgs {
    process: String,
    offset: Option<u64>,
    tail: Option<u64>,
    wait_seconds: Option<f64>,
    ready_port: Option<NonZeroU16>,
    ready_output: Option<String>,
    max_bytes: Option<usize>,
}

async fn read_output(daemon: &Daemon, args: Value) -> Outcome {
    let a: ReadOutputArgs = parse(args)?;
    let process = lookup(daemon, &a.process)?;
    let (wait, max) = (wait_for(a.wait_seconds, 0.0)?, max_bytes(a.max_bytes)?);
    let ready = ready(a.ready_port, a.ready_output)?;
    if a.offset.is_some() && a.tail.is_some() {
        return Err(Failure("pass offset or tail, not both".into()));
    }
    let waited = settle(&process, ready, wait).await?;
    let read = match a.tail {
        Some(tail) => {
            let window = process.output().window();
            let from = window.end.saturating_sub(tail.min(max as u64)).max(window.start);
            let mut read = collect(&process, Some(from), max).await?;
            read.data.drain(..partial_utf8_head(&read.data));
            read
        }
        None => collect(&process, a.offset, max).await?,
    };
    describe(&process, read, waited)
}

fn ready(port: Option<NonZeroU16>, output: Option<String>) -> Result<Option<Ready>, Failure> {
    match (port, output) {
        (Some(_), Some(_)) => Err(Failure("pass ready_port or ready_output, not both".into())),
        (Some(port), None) => Ok(Some(Ready::Port(port))),
        (None, Some(text)) => Ok(Some(Ready::Output(ReadyOutput::new(text)?))),
        (None, None) => Ok(None),
    }
}

/// Waits up to `wait` for the process to exit, or with `ready`, to be ready
/// first.
async fn settle(process: &Arc<Process>, ready: Option<Ready>, wait: Duration) -> Result<Option<Waited>, Failure> {
    match ready {
        Some(ready) => Ok(Some(process.wait_ready(&ready, wait).await?)),
        None => {
            let _ = tokio::time::timeout(wait, process.wait()).await;
            Ok(None)
        }
    }
}

/// Output read from a process's log.
struct Read {
    data: Vec<u8>,
    /// Where the next read continues.
    next: u64,
    /// Bytes between the requested offset and `next` that were discarded
    /// before they could be read.
    dropped: u64,
}

/// Reads up to `max` bytes of the output retained now, from `from` (the
/// oldest retained byte for `None`).
async fn collect(process: &Arc<Process>, from: Option<u64>, max: usize) -> Result<Read, Failure> {
    let window = process.output().window();
    let mut next = from.map_or(window.start, |f| f.min(window.end));
    let reader = process.reader(Some(next), Delivery::Lossy)?;
    let mut events = process.events(reader, Replay::Snapshot);
    let mut read = Read { data: Vec::new(), next, dropped: 0 };
    let mut ends_at_next = true;
    while read.data.len() < max {
        let Some(event) = events.next().await else { break };
        match event {
            Event::Output(Item::Chunk(c)) => {
                let take = c.data.len().min(max - read.data.len());
                read.data.extend_from_slice(&c.data[..take]);
                next = c.offset + take as u64;
                ends_at_next = true;
            }
            Event::Output(Item::Gap { from, to }) => {
                read.dropped += to - from;
                next = to;
                ends_at_next = read.data.is_empty();
            }
            Event::Exited(_) => break,
        }
        read.next = next;
    }
    // A character split across reads is returned whole by the next one.
    let more = read.next < process.output().window().end || matches!(process.status(), Status::Running);
    let cut = incomplete_utf8_tail(&read.data);
    if more && ends_at_next && cut < read.data.len() {
        read.data.truncate(read.data.len() - cut);
        read.next -= cut as u64;
    }
    Ok(read)
}

/// The output retained since the process started if it fits in `max`
/// bytes, or else its first and last `max / 2` bytes, since an error is
/// usually at the end, with a line between them saying how to read what was
/// left out.
async fn excerpt(process: &Arc<Process>, max: usize) -> Result<Read, Failure> {
    let window = process.output().window();
    let end = window.end;
    if end - window.start <= max as u64 {
        return collect(process, Some(0), max).await;
    }
    let head = collect(process, Some(0), max / 2).await?;
    let budget = max - head.data.len();
    let from = (end - budget as u64).max(head.next);
    let mut tail = collect(process, Some(from), budget).await?;
    let partial = partial_utf8_head(&tail.data);
    tail.data.drain(..partial);
    let resume = from + tail.dropped + partial as u64;
    let mut data = head.data;
    if !data.ends_with(b"\n") {
        data.push(b'\n');
    }
    data.extend_from_slice(
        format!("[bytes {}-{resume} left out: read_output with offset {} returns them]\n", head.next, head.next)
            .as_bytes(),
    );
    data.extend_from_slice(&tail.data);
    Ok(Read { data, next: tail.next, dropped: head.dropped + tail.dropped })
}

/// The length of the end of a UTF-8 sequence at the start of `b`, cut off
/// from the character it belongs to.
fn partial_utf8_head(b: &[u8]) -> usize {
    b.iter().take(3).take_while(|byte| *byte & 0xC0 == 0x80).count()
}

/// The length of a UTF-8 sequence cut off at the end of `b`.
fn incomplete_utf8_tail(b: &[u8]) -> usize {
    let tail = &b[b.len().saturating_sub(3)..];
    let Some(lead) = tail.iter().rposition(|byte| byte & 0xC0 != 0x80) else { return 0 };
    let need = match tail[lead] {
        0xC0..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF7 => 4,
        _ => 1,
    };
    let have = tail.len() - lead;
    if have < need { have } else { 0 }
}

fn exit_reason(r: ExitReason) -> &'static str {
    match r {
        ExitReason::Exited => "exited",
        ExitReason::Signaled => "signaled",
        ExitReason::TimedOut => "timed_out",
        ExitReason::OomKilled => "oom_killed",
        ExitReason::Killed => "killed",
        ExitReason::OwnerGone => "owner_gone",
        ExitReason::Shutdown => "shutdown",
        _ => "unknown",
    }
}

/// A process's state, the output `read` from it, and how waiting for it to
/// be ready ended.
fn describe(process: &Process, read: Read, waited: Option<Waited>) -> Outcome {
    let id = process.id().to_string();
    let end = process.output().window().end;
    let output = String::from_utf8_lossy(&read.data).into_owned();
    let mut s = json!({
        "id": id,
        "output": output,
        "next_offset": read.next,
        "output_end": end,
        "dropped_bytes": read.dropped,
    });
    if let Some(name) = process.name() {
        s["name"] = name.into();
    }
    let mut status = match waited {
        None => String::new(),
        Some(Waited::Ready) => {
            s["ready"] = "ready".into();
            "[ready]\n".into()
        }
        Some(Waited::Exited(_)) => {
            s["ready"] = "exited".into();
            "[exited before it was ready]\n".into()
        }
        Some(Waited::TimedOut) => {
            s["ready"] = "timed_out".into();
            "[not ready yet]\n".into()
        }
    };
    status += &match process.status() {
        Status::Running => {
            s["state"] = "running".into();
            format!("[process {id} is still running]")
        }
        Status::Exited(exit) => {
            s["state"] = "exited".into();
            s["exit_reason"] = exit_reason(exit.reason).into();
            s["exit_code"] = exit.status.code().into();
            if let Some(signal) = exit.status.signal() {
                s["signal"] = signal.into();
            }
            let how = match (exit.reason, exit.status) {
                (ExitReason::TimedOut, _) => "timed out and was killed".to_string(),
                (ExitReason::OomKilled, _) => "ran out of memory and was killed".to_string(),
                (_, ExitStatus::Exited(code)) => format!("exited with code {code}"),
                (_, ExitStatus::Signaled(signal)) => format!("was killed by signal {signal}"),
                (_, ExitStatus::Unknown) => "exited; its exit status was lost".to_string(),
            };
            format!("[process {id} {how}]")
        }
    };
    if read.dropped > 0 {
        status.push_str(&format!("\n[{} bytes of earlier output were discarded]", read.dropped));
    }
    if read.next < end {
        status.push_str(&format!(
            "\n[{} more bytes of output: read_output with offset {}]",
            end - read.next,
            read.next
        ));
    } else if matches!(process.status(), Status::Running) {
        status.push_str(&format!("\n[read_output with offset {} for what it prints next]", read.next));
    }
    reply([output, status], s)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendInputArgs {
    process: String,
    #[serde(default)]
    input: String,
    #[serde(default)]
    close: bool,
}

async fn send_input(daemon: &Daemon, args: Value) -> Outcome {
    let a: SendInputArgs = parse(args)?;
    let process = lookup(daemon, &a.process)?;
    let id = process.id().to_string();
    // One write in the background at most, so a process that never reads
    // cannot collect them.
    if process.writing_stdin() {
        return Err(Failure(format!("process {id} has not read the input sent earlier yet; try again once it has")));
    }
    // A process that is not reading must not hold up the reply; the write
    // carries on in the background.
    let write = tokio::spawn(async move {
        let offset = process.write_stdin(a.input.as_bytes(), None).await?;
        if a.close {
            process.end_input().await?;
        }
        Ok::<_, axe::Error>(offset)
    });
    let text = match tokio::time::timeout(INPUT_WAIT, write).await {
        Ok(Ok(written)) => {
            let offset = written?;
            format!(
                "[{offset} bytes written to the input of process {id}{}]",
                if a.close { "; input closed" } else { "" }
            )
        }
        Ok(Err(e)) => return Err(Failure(format!("writing input failed: {e}"))),
        Err(_) => format!("[process {id} is not reading its input yet; the rest is written as it reads]"),
    };
    reply([text], json!({ "id": id }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KillArgs {
    process: String,
    signal: Option<String>,
    wait_seconds: Option<f64>,
}

async fn kill(daemon: &Daemon, args: Value) -> Outcome {
    let a: KillArgs = parse(args)?;
    let process = lookup(daemon, &a.process)?;
    let signal = signal_number(a.signal.as_deref().unwrap_or("TERM"))?;
    let wait = wait_for(a.wait_seconds, KILL_WAIT)?;
    process.signal(signal, SignalTarget::Group)?;
    let _ = tokio::time::timeout(wait, process.wait()).await;
    let end = process.output().window().end;
    describe(&process, Read { data: Vec::new(), next: end, dropped: 0 }, None)
}

fn signal_number(s: &str) -> Result<i32, Failure> {
    let name = s.trim().to_ascii_uppercase();
    let name = name.strip_prefix("SIG").unwrap_or(&name);
    let n = match name {
        "HUP" => libc::SIGHUP,
        "INT" => libc::SIGINT,
        "QUIT" => libc::SIGQUIT,
        "KILL" => libc::SIGKILL,
        "USR1" => libc::SIGUSR1,
        "USR2" => libc::SIGUSR2,
        "TERM" => libc::SIGTERM,
        "CONT" => libc::SIGCONT,
        "STOP" => libc::SIGSTOP,
        n => n.parse().ok().filter(|n| (1..=64).contains(n)).ok_or_else(|| Failure(format!("unknown signal {s:?}")))?,
    };
    Ok(n)
}

fn list_processes(daemon: &Daemon, args: Value) -> Outcome {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NoArgs {}
    let NoArgs {} = parse(if args.is_null() { json!({}) } else { args })?;
    let mut lines = Vec::new();
    let mut processes = Vec::new();
    for p in daemon.supervisor.list() {
        let (state, exit_code) = match p.status() {
            Status::Running => ("running", None),
            Status::Exited(e) => ("exited", Some(e.status.code())),
        };
        let argv: Vec<&str> = p.command().argv.iter().map(|a| listed_arg(a)).collect();
        let command = argv.join(" ");
        let name = p.name().unwrap_or_default();
        let code = exit_code.map(|c| format!(" (code {c})")).unwrap_or_default();
        lines.push(format!("{}\t{state}{code}\t{name}\t{command}", p.id()));
        processes.push(json!({
            "id": p.id().to_string(),
            "name": name,
            "state": state,
            "exit_code": exit_code,
            "command": argv,
            "output_end": p.output().window().end,
        }));
    }
    let text = if lines.is_empty() { "[no processes]".to_string() } else { lines.join("\n") };
    reply([text], json!({ "processes": processes }))
}

/// Bytes of each argument `list_processes` shows, since an agent's command
/// can be a whole script.
const LISTED_ARG: usize = 200;

/// `arg`, cut at a character boundary to at most [`LISTED_ARG`] bytes.
fn listed_arg(arg: &str) -> &str {
    let mut end = arg.len().min(LISTED_ARG);
    while !arg.is_char_boundary(end) {
        end -= 1;
    }
    &arg[..end]
}

#[derive(Deserialize, Default, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Encoding {
    #[default]
    Text,
    Base64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadFileArgs {
    path: String,
    #[serde(default)]
    offset: u64,
    max_bytes: Option<usize>,
    #[serde(default)]
    encoding: Encoding,
}

async fn read_file(daemon: &Daemon, args: Value) -> Outcome {
    use base64::Engine as _;
    let a: ReadFileArgs = parse(args)?;
    let max = max_bytes(a.max_bytes)?;
    let path = a.path.clone();
    let offset = a.offset;
    let (mut data, size) = blocking(&daemon.root, move |r| {
        let (file, entry) = match r.open(&path)? {
            Opened::File(f, e) if e.kind == Kind::File => (f, e),
            Opened::File(..) => return Err(axe::Error::InvalidArgument(format!("not a regular file: {path}"))),
            Opened::Directory(_) => {
                return Err(axe::Error::InvalidArgument(format!("{path} is a directory; use list_dir")));
            }
        };
        let mut buf = vec![0; max.min(entry.size.saturating_sub(offset) as usize)];
        let mut n = 0;
        while n < buf.len() {
            match file.read_at(&mut buf[n..], offset + n as u64) {
                Ok(0) => break,
                Ok(k) => n += k,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(axe::Error::io("read", e)),
            }
        }
        buf.truncate(n);
        Ok((buf, entry.size))
    })
    .await?;
    if offset + (data.len() as u64) < size {
        let cut = incomplete_utf8_tail(&data);
        if cut < data.len() {
            data.truncate(data.len() - cut);
        }
    }
    let next = offset + data.len() as u64;
    let (encoding, content) = match String::from_utf8(data) {
        Ok(text) if a.encoding == Encoding::Text => ("text", text),
        Ok(text) => ("base64", base64::engine::general_purpose::STANDARD.encode(text)),
        Err(e) => ("base64", base64::engine::general_purpose::STANDARD.encode(e.into_bytes())),
    };
    let mut status = Vec::new();
    if encoding == "base64" && a.encoding == Encoding::Text {
        status.push("[the file is not UTF-8 text; its bytes are base64-encoded]".to_string());
    }
    if offset > 0 || next < size {
        status.push(format!("[bytes {offset}-{next} of {size}]"));
    }
    if next < size {
        status.push(format!("[read_file with offset {next} for the rest]"));
    }
    let s = json!({
        "path": a.path,
        "content": content,
        "encoding": encoding,
        "size": size,
        "offset": offset,
        "next_offset": next,
    });
    reply([content, status.join("\n")], s)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteFileArgs {
    path: String,
    content: String,
    #[serde(default)]
    encoding: Encoding,
    #[serde(default)]
    append: bool,
}

async fn write_file(daemon: &Daemon, args: Value) -> Outcome {
    use base64::Engine as _;
    let a: WriteFileArgs = parse(args)?;
    let bytes = match a.encoding {
        Encoding::Text => a.content.into_bytes(),
        Encoding::Base64 => base64::engine::general_purpose::STANDARD
            .decode(a.content.trim())
            .map_err(|e| Failure(format!("content is not valid base64: {e}")))?,
    };
    let len = bytes.len();
    let path = a.path.clone();
    let append = a.append;
    blocking(&daemon.root, move |r| {
        let write = |f: &mut std::fs::File| f.write_all(&bytes).map_err(|e| axe::Error::io("write", e));
        if append {
            return write(&mut r.append(&path, 0o644)?);
        }
        let mode = match r.stat(&path) {
            Ok(e) if e.kind == Kind::File => e.mode,
            _ => 0o644,
        };
        let mut pending = r.create(&path, mode, WriteMode::Replace)?;
        write(pending.file())?;
        pending.commit()
    })
    .await?;
    let verb = if append { "appended" } else { "wrote" };
    reply([format!("[{verb} {len} bytes to {}]", a.path)], json!({ "path": a.path, "bytes": len }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListDirArgs {
    #[serde(default)]
    path: String,
    depth: Option<usize>,
}

async fn list_dir(daemon: &Daemon, args: Value) -> Outcome {
    let a: ListDirArgs = parse(args)?;
    let depth = a.depth.unwrap_or(1).clamp(1, MAX_DEPTH);
    let path = if a.path.is_empty() { ".".to_string() } else { a.path };
    let request = path.clone();
    let entries = blocking(&daemon.root, move |r| r.list(&request, Some(depth), LIST_LIMITS)).await?;
    let mut lines = Vec::with_capacity(entries.len());
    let mut listed = Vec::with_capacity(entries.len());
    for e in entries {
        let (kind, line) = match e.kind {
            Kind::Directory => ("directory", format!("{}/", e.name)),
            Kind::File => ("file", format!("{}\t{} bytes", e.name, e.size)),
            Kind::Other => ("other", e.name.clone()),
        };
        lines.push(line);
        listed.push(json!({ "name": e.name, "kind": kind, "size": e.size }));
    }
    let text = if lines.is_empty() { format!("[{path} is empty]") } else { lines.join("\n") };
    reply([text], json!({ "path": path, "entries": listed }))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use proptest::sample::Index;

    use super::incomplete_utf8_tail;

    proptest! {
        /// Text cut at any byte loses exactly the partial character at the
        /// end, so a page never splits one.
        #[test]
        fn cuts_text_back_to_a_character_boundary(text in any::<String>(), at in any::<Index>()) {
            let at = at.index(text.len() + 1);
            let boundary = (0..=at).rev().find(|&i| text.is_char_boundary(i)).unwrap_or(0);
            prop_assert_eq!(incomplete_utf8_tail(&text.as_bytes()[..at]), at - boundary);
        }
    }
}

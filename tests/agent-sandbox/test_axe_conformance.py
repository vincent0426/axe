"""AXE conformance suite for the agent-sandbox Python SDK (k8s_agent_sandbox).

Drives the unmodified SDK, installed from the pinned agent-sandbox checkout
(see tests/agent-sandbox/python.sh), against an external axed.

Bootstrap is the only non-public seam: the SDK always resolves its sandboxd
endpoint through a Kubernetes helper, so ``Sandbox``/``AsyncSandbox`` get a
static helper (their documented ``k8s_helper`` constructor argument) whose
Sandbox object reports axed's host as ``status.serviceFQDN``. With
``SandboxdInClusterConnectionConfig(mode="in-cluster-service")`` the SDK then
dials REST ``http://<host>:<rest_port>`` and gRPC ``<host>:<grpc_port>``
itself. Everything after construction goes through public SDK methods.

Environment:
  AXE_HOST        axed host name (required; the module fails if unset)
  AXE_REST_PORT   default 8080
  AXE_GRPC_PORT   default 9090
  AXE_ROOT_DIR    axed --root-dir (default /workspace)
  AXE_AUTH_TOKEN  token axed was started with via --auth-token-file; when
                   set every test authenticates and the auth tests run.
  AXE_METADATA    "1" when axed runs with the metadata env fixture
                   (SANDBOX_CONFORMANCE=yes, SANDBOX_API_TOKEN=..., OTHER_CONFORMANCE=no).
  AXE_TARGET      "sandboxd" when the daemon is upstream sandboxd (tests/run.sh
                   python-sandboxd). Every test must pass there too. A future test
                   of an intended difference (docs/reference/sandboxd-compatibility.mdx)
                   must skip when it is set, with a reason naming that page.
"""

from __future__ import annotations

import asyncio
import gzip
import io
import os
import queue
import re
import secrets
import signal
import tarfile
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator

import grpc
import pytest

from k8s_agent_sandbox import SandboxdInClusterConnectionConfig
from k8s_agent_sandbox.async_sandbox import AsyncSandbox
from k8s_agent_sandbox.exceptions import SandboxRequestError, SandboxResponseTooLargeError
from k8s_agent_sandbox.models import FileEvent, PtySize, ProcessExitEvent
from k8s_agent_sandbox.sandbox import Sandbox

HOST = os.environ.get("AXE_HOST", "")
REST_PORT = int(os.environ.get("AXE_REST_PORT", "8080"))
GRPC_PORT = int(os.environ.get("AXE_GRPC_PORT", "9090"))
ROOT = os.environ.get("AXE_ROOT_DIR", "/workspace")
TOKEN = os.environ.get("AXE_AUTH_TOKEN") or None
METADATA_FIXTURE = os.environ.get("AXE_METADATA") == "1"

# The suite only runs under tests/agent-sandbox/python.sh, so a missing
# variable is a broken harness, not a reason to skip.
if not HOST:
    pytest.fail("AXE_HOST not set; run this suite with tests/run.sh python", pytrace=False)

_UNSET = object()


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------

def _sandbox_object(name: str) -> dict[str, Any]:
    return {
        "metadata": {"name": name, "uid": "axe-conformance", "generation": 1},
        "status": {"serviceFQDN": HOST},
    }


class StaticK8sHelper:
    """Stands in for K8sHelper: axed is the 'Sandbox' and HOST its Service."""

    injected_api_client = None

    def get_sandbox(self, name: str, namespace: str) -> dict[str, Any]:
        return _sandbox_object(name)


class AsyncStaticK8sHelper:
    injected_api_client = None

    async def get_sandbox(self, name: str, namespace: str) -> dict[str, Any]:
        return _sandbox_object(name)


def _config(token: Any) -> SandboxdInClusterConnectionConfig:
    kwargs: dict[str, Any] = {}
    if token is not None:
        kwargs["auth_token"] = token
    return SandboxdInClusterConnectionConfig(
        mode="in-cluster-service", rest_port=REST_PORT, grpc_port=GRPC_PORT, **kwargs)


def new_sandbox(token: Any = _UNSET) -> Sandbox:
    return Sandbox(
        claim_name="axe", sandbox_id="axe", namespace="default",
        connection_config=_config(TOKEN if token is _UNSET else token),
        k8s_helper=StaticK8sHelper(),  # type: ignore[arg-type]
    )


def new_async_sandbox(token: Any = _UNSET) -> AsyncSandbox:
    return AsyncSandbox(
        claim_name="axe", sandbox_id="axe", namespace="default",
        connection_config=_config(TOKEN if token is _UNSET else token),
        k8s_helper=AsyncStaticK8sHelper(),  # type: ignore[arg-type]
    )


@pytest.fixture
def sb() -> Iterator[Sandbox]:
    s = new_sandbox()
    yield s
    s.close_connection()


@pytest.fixture
def d(sb: Sandbox, request: pytest.FixtureRequest) -> str:
    """A fresh, empty, sandbox-relative directory for one test."""
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", request.node.name)
    path = f"conformance/py-{name}-{secrets.token_hex(4)}"
    sb.files.mkdir(path, parents=True)
    return path


def http_status(excinfo: pytest.ExceptionInfo[SandboxRequestError]) -> int | None:
    return excinfo.value.status_code


def grpc_code(exc: BaseException) -> grpc.StatusCode:
    cause = exc.__cause__
    assert isinstance(cause, grpc.RpcError), f"want a gRPC cause, got {cause!r} for {exc!r}"
    return cause.code()  # type: ignore[attr-defined]


def collect(handle: Any) -> tuple[bytes, bytes, int | None]:
    """Drain a ProcessHandle; events() itself enforces 'Exit is last and present'."""
    out, err, code = b"", b"", None
    for ev in handle.events():
        if isinstance(ev, ProcessExitEvent):
            code = ev.exit_code
        elif ev.type == "stdout":
            out += ev.data
        else:
            err += ev.data
    return out, err, code


def read_until(events: Iterator[Any], want: bytes) -> bytes:
    got = b""
    while want not in got:
        ev = next(events)
        assert ev.type == "stdout", f"waiting for {want!r}, have {got!r}, got {ev!r}"
        got += ev.data
    return got


def wait_gone(sb: Sandbox, d: str, pid_file: str) -> None:
    """Poll until the PID in pid_file is gone (killed and reaped, not a zombie)."""
    script = (f"p=$(cat {pid_file}); if [ -e /proc/$p ] && ! grep -q '^[0-9]* ([^)]*) Z' "
              "/proc/$p/stat 2>/dev/null; then echo alive; else echo gone; fi")
    deadline = time.monotonic() + 3
    while True:
        res = sb.commands.run(script, cwd=d)
        if res.stdout.strip() == "gone":
            return
        assert time.monotonic() < deadline, f"{pid_file} still alive after 3s: {res!r}"
        time.sleep(0.05)


def make_tar(entries: list[tuple[str, str, int, bytes]], gz: bool = False) -> bytes:
    """entries: (name, 'dir'|'file', mode, body)."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz" if gz else "w") as tf:
        for name, kind, mode, body in entries:
            info = tarfile.TarInfo(name)
            info.mode = mode
            info.mtime = int(time.time())
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                tf.addfile(info)
            else:
                info.size = len(body)
                tf.addfile(info, io.BytesIO(body))
    return buf.getvalue()


def names(entries: list[Any]) -> list[str]:
    return sorted(e.name for e in entries)


# ---------------------------------------------------------------------------
# Runtime endpoints
# ---------------------------------------------------------------------------

def test_health(sb: Sandbox) -> None:
    h = sb.health()
    assert h.status == "ok"
    assert h.uptime_seconds >= 0


def test_metadata(sb: Sandbox) -> None:
    md = sb.metadata()
    for k in md.env:
        assert k.startswith("SANDBOX_"), f"metadata leaked non-prefixed {k!r}"
    if METADATA_FIXTURE:
        assert md.env.get("SANDBOX_CONFORMANCE") == "yes"
        assert "SANDBOX_API_TOKEN" not in md.env, "credential-looking names must be withheld"
        assert "OTHER_CONFORMANCE" not in md.env


# ---------------------------------------------------------------------------
# commands.run (Execute / ExecuteWithLimits)
# ---------------------------------------------------------------------------

def test_run_output_and_exit_code(sb: Sandbox) -> None:
    res = sb.commands.run("printf out; printf err >&2; exit 3")
    assert (res.stdout, res.stderr, res.exit_code, res.timed_out) == ("out", "err", 3, False)


def test_run_shell_semantics_and_binary_output(sb: Sandbox) -> None:
    res = sb.commands.run("a=1; for i in 1 2 3; do a=$((a*2)); done; printf '%s|' \"$a\"; printf '\\000\\377'")
    assert res.exit_code == 0
    # The SDK decodes output as UTF-8 with errors="replace".
    assert res.stdout == "8|\x00�"


def test_run_default_cwd_is_root(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/marker.txt", b"root-relative")
    assert sb.commands.run(f"cat {d}/marker.txt").stdout == "root-relative"
    assert sb.commands.run("pwd").stdout.strip() == ROOT


def test_run_env_and_cwd(sb: Sandbox, d: str) -> None:
    sb.files.mkdir(f"{d}/work")
    res = sb.commands.run(
        """printf '%s:%s:' "$GREETING" "$(basename "$PWD")"; command -v sh >/dev/null && printf path-ok""",
        env={"GREETING": "hi", "EXTRA": "x"}, cwd=f"{d}/work")
    assert res.stdout == "hi:work:path-ok", "env merges over the daemon env (PATH kept)"


def test_run_absolute_cwd_under_root(sb: Sandbox, d: str) -> None:
    res = sb.commands.run("basename \"$PWD\"", cwd=f"{ROOT}/{d}")
    assert res.stdout.strip() == d.rsplit("/", 1)[1]


@pytest.mark.skipif(not METADATA_FIXTURE, reason="needs the metadata env fixture")
def test_run_env_overrides_daemon_env(sb: Sandbox) -> None:
    assert sb.commands.run('printf %s "$SANDBOX_CONFORMANCE"').stdout == "yes"
    res = sb.commands.run('printf %s "$SANDBOX_CONFORMANCE"', env={"SANDBOX_CONFORMANCE": "override"})
    assert res.stdout == "override"


def test_run_cwd_errors(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/file", b"x")
    sb.commands.run(f"ln -s /etc {d}/escape")
    for cwd, code in [(f"{d}/missing", grpc.StatusCode.NOT_FOUND),
                      (f"{d}/file", grpc.StatusCode.INVALID_ARGUMENT),
                      (f"{d}/escape", grpc.StatusCode.PERMISSION_DENIED)]:
        with pytest.raises(RuntimeError) as ei:
            sb.commands.run("true", cwd=cwd)
        assert grpc_code(ei.value) == code, cwd


def test_run_killed_by_signal_exit_code(sb: Sandbox) -> None:
    assert sb.commands.run("kill -KILL $$").exit_code == 128 + 9


def test_run_stdin_is_closed(sb: Sandbox) -> None:
    res = sb.commands.run("cat; printf done", timeout=5)
    assert res.stdout == "done"


def test_run_command_not_found(sb: Sandbox) -> None:
    res = sb.commands.run("definitely-not-a-command-axe")
    assert res.exit_code == 127
    assert "not found" in res.stderr


def test_run_large_output(sb: Sandbox) -> None:
    res = sb.commands.run("head -c 3000000 /dev/zero | tr '\\0' a")
    assert res.exit_code == 0
    assert len(res.stdout) == 3000000


def test_run_command_timeout_exceeded(sb: Sandbox) -> None:
    start = time.monotonic()
    res = sb.commands.run("printf partial; printf oops >&2; exec sleep 30", command_timeout=1)
    elapsed = time.monotonic() - start
    assert res.timed_out is True
    assert res.exit_code == 124
    assert res.stdout == "partial", "ExecuteWithLimits returns output written before the limit"
    assert res.stderr == "oops\nCommand timed out after 1 seconds"
    assert elapsed < 8, f"took {elapsed:.1f}s"


def test_run_command_timeout_not_exceeded(sb: Sandbox) -> None:
    res = sb.commands.run("printf ok; exit 4", command_timeout=10)
    assert (res.stdout, res.exit_code, res.timed_out) == ("ok", 4, False)


# ---------------------------------------------------------------------------
# commands.start (streaming ProcessService.Start + SendSignal)
# ---------------------------------------------------------------------------

def test_start_incremental_output(sb: Sandbox, d: str) -> None:
    with sb.commands.start(
        "printf early; while [ ! -f released ]; do sleep 0.01; done; printf late; printf problem >&2; exit 7",
        cwd=d,
    ) as h:
        assert h.process_id > 0, "process_id is set before start() returns"
        events = h.events()
        first = next(events)
        assert (first.type, first.data) == ("stdout", b"early"), "output must arrive before the command completes"
        sb.commands.run("touch released", cwd=d)
        out, err, code = b"", b"", None
        for ev in events:
            if isinstance(ev, ProcessExitEvent):
                code = ev.exit_code
            elif ev.type == "stdout":
                out += ev.data
            else:
                err += ev.data
        assert (out, err, code) == (b"late", b"problem", 7)


def test_start_large_output_streams(sb: Sandbox) -> None:
    with sb.commands.start("head -c 5000000 /dev/zero | tr '\\0' b; printf E >&2") as h:
        out, err, code = collect(h)
    assert code == 0
    assert len(out) == 5000000 and set(out) == {ord("b")}
    assert err == b"E"


def test_start_pty_is_a_terminal_and_sized(sb: Sandbox) -> None:
    with sb.commands.start("[ -t 0 ] && [ -t 1 ] && stty size && stty size >&2",
                           pty=PtySize(cols=100, rows=30)) as h:
        out, err, code = collect(h)
    assert code == 0
    assert out.replace(b"\r", b"").split() == [b"30", b"100", b"30", b"100"], "PTY merges stderr into stdout"
    assert err == b""


def test_start_without_pty_is_not_a_terminal(sb: Sandbox) -> None:
    with sb.commands.start("[ -t 1 ] && printf tty || printf notty") as h:
        out, _, code = collect(h)
    assert (out, code) == (b"notty", 0)


def test_start_signal_trap_and_exit_code(sb: Sandbox) -> None:
    with sb.commands.start("trap 'printf stopped; exit 23' TERM; printf ready; while :; do sleep 0.01; done") as h:
        events = h.events()
        read_until(events, b"ready")
        h.signal("SIGTERM")
        out, code = b"", None
        for ev in events:
            if isinstance(ev, ProcessExitEvent):
                code = ev.exit_code
            elif ev.type == "stdout":  # the group-wide TERM also kills sleep; sh reports it on stderr
                out += ev.data
    assert (out, code) == (b"stopped", 23)


@pytest.mark.parametrize("sig,code", [("SIGINT", 130), (signal.SIGTERM, 143), (signal.SIGKILL, 137)],
                         ids=["SIGINT", "SIGTERM", "SIGKILL"])
def test_start_signal_exit_codes(sb: Sandbox, sig: Any, code: int) -> None:
    with sb.commands.start("printf ready; exec sleep 30") as h:
        events = h.events()
        read_until(events, b"ready")
        h.signal(sig)
        exits = [ev.exit_code for ev in events if isinstance(ev, ProcessExitEvent)]
    assert exits == [code], "killed by signal n exits 128+n"


def test_start_signal_reaches_process_group(sb: Sandbox, d: str) -> None:
    with sb.commands.start("sleep 30 & echo $! > child.pid; printf ready; wait", cwd=d) as h:
        events = h.events()
        read_until(events, b"ready")
        h.signal(signal.SIGKILL)
        assert [ev.exit_code for ev in events if isinstance(ev, ProcessExitEvent)] == [137]
    wait_gone(sb, d, "child.pid")


def test_start_signal_after_exit_is_lookup_error(sb: Sandbox) -> None:
    h = sb.commands.start("exit 0")
    _, _, code = collect(h)
    assert code == 0
    with pytest.raises(LookupError) as ei:
        h.signal("SIGTERM")
    assert grpc_code(ei.value) == grpc.StatusCode.NOT_FOUND


def test_start_env_and_cwd(sb: Sandbox, d: str) -> None:
    sb.files.mkdir(f"{d}/work")
    with sb.commands.start("""printf '%s:' "$STREAM_ENV"; basename "$PWD"; exit 11""",
                           env={"STREAM_ENV": "overridden"}, cwd=f"{d}/work") as h:
        out, _, code = collect(h)
    assert (out, code) == (b"overridden:work\n", 11)


def test_start_missing_cwd(sb: Sandbox) -> None:
    with pytest.raises(RuntimeError) as ei:
        sb.commands.start("true", cwd="conformance/definitely-missing")
    assert grpc_code(ei.value) == grpc.StatusCode.NOT_FOUND


def test_start_close_kills_process(sb: Sandbox, d: str) -> None:
    h = sb.commands.start("echo $$ > proc.pid; printf ready; exec sleep 30", cwd=d)
    read_until(h.events(), b"ready")
    h.close()
    wait_gone(sb, d, "proc.pid")


def test_start_close_isolated_from_other_streams(sb: Sandbox, d: str) -> None:
    first = sb.commands.start("echo $$ > first.pid; printf ready; exec sleep 30", cwd=d)
    read_until(first.events(), b"ready")
    second = sb.commands.start("printf alive; while [ ! -f released ]; do sleep 0.01; done; exit 0", cwd=d)
    ev2 = second.events()
    read_until(ev2, b"alive")
    first.close()
    wait_gone(sb, d, "first.pid")
    assert sb.commands.run("printf connected; touch released", cwd=d).stdout == "connected"
    assert [e.exit_code for e in ev2 if isinstance(e, ProcessExitEvent)] == [0]


def test_start_concurrent_processes(sb: Sandbox) -> None:
    handles = [sb.commands.start(f"printf {chr(ord('a') + i)}; exit {i}") for i in range(5)]
    assert len({h.process_id for h in handles}) == 5, "process IDs must be unique"
    for i, h in enumerate(handles):
        out, _, code = collect(h)
        assert (out, code) == (chr(ord("a") + i).encode(), i)


# ---------------------------------------------------------------------------
# files
# ---------------------------------------------------------------------------

def test_files_write_read_round_trip(sb: Sandbox, d: str) -> None:
    content = b"binary\x00\xff\n" + b"\xab" * (1 << 20)
    sb.files.write(f"{d}/nested/deeper/blob.bin", content)  # creates parents
    assert sb.files.read(f"{d}/nested/deeper/blob.bin") == content
    sb.files.write(f"{d}/nested/deeper/blob.bin", "short")  # str is UTF-8 encoded
    assert sb.files.read(f"{d}/nested/deeper/blob.bin") == b"short", "write replaces the whole file"
    assert sb.commands.run(f"cat {d}/nested/deeper/blob.bin").stdout == "short"


def test_files_special_characters_and_absolute_paths(sb: Sandbox, d: str) -> None:
    name = f"{d}/with space & ü#?%.txt"
    sb.files.write(name, b"odd")
    assert sb.files.read(name) == b"odd"
    assert sb.files.exists(name)
    assert [e.name for e in sb.files.list(d)] == ["with space & ü#?%.txt"]
    sb.files.write(f"{ROOT}/{d}/abs.txt", b"absolute")
    assert sb.files.read(f"{d}/abs.txt") == b"absolute"
    assert sb.files.read(f"{ROOT}/{d}/abs.txt") == b"absolute"


def test_files_write_file_object_and_read_to(sb: Sandbox, d: str) -> None:
    content = b"0123456789" * 300000
    sb.files.write(f"{d}/stream.txt", io.BytesIO(content))
    buf = io.BytesIO()
    assert sb.files.read_to(f"{d}/stream.txt", buf) == len(content)
    assert buf.getvalue() == content
    with pytest.raises(SandboxResponseTooLargeError):
        sb.files.read_to(f"{d}/stream.txt", io.BytesIO(), max_bytes=10)


def test_files_read_empty_file(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/empty", b"")
    assert sb.files.read(f"{d}/empty") == b""


def test_files_append(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/log.txt", b"one\n")
    sb.files.write(f"{d}/log.txt", b"two\n", append=True)
    sb.files.write(f"{d}/log.txt", io.BytesIO(b"three\n"), append=True)
    assert sb.files.read(f"{d}/log.txt") == b"one\ntwo\nthree\n"
    sb.files.write(f"{d}/fresh/new.txt", b"created", append=True)
    assert sb.files.read(f"{d}/fresh/new.txt") == b"created", "append creates a missing file"


def test_files_create_only(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/once.txt", b"first", create_only=True)
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.write(f"{d}/once.txt", b"second", create_only=True)
    assert http_status(ei) == 412
    assert sb.files.read(f"{d}/once.txt") == b"first", "a rejected create-only write leaves the file untouched"
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.write(d, b"x", create_only=True)
    assert http_status(ei) == 412


def test_files_read_errors(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/file", b"x")
    for path, want in [(f"{d}/missing.txt", 404), (d, 409), (f"{d}/file/child", 404)]:
        with pytest.raises(SandboxRequestError) as ei:
            sb.files.read(path)
        assert http_status(ei) == want, path
        with pytest.raises(SandboxRequestError) as ei:
            sb.files.read_to(path, io.BytesIO())
        assert http_status(ei) == want, path


def test_files_write_onto_directory_rejected(sb: Sandbox, d: str) -> None:
    sb.files.mkdir(f"{d}/dir")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.write(f"{d}/dir", b"x")
    assert http_status(ei) == 400


def test_files_symlink_escape_forbidden(sb: Sandbox, d: str) -> None:
    sb.commands.run(f"ln -s /etc {d}/escape")
    sb.files.write(f"{d}/local.txt", b"x")
    ops: list[tuple[str, Callable[[], Any]]] = [
        ("read", lambda: sb.files.read(f"{d}/escape/hostname")),
        ("write", lambda: sb.files.write(f"{d}/escape/axe-conformance", b"x")),
        ("list", lambda: sb.files.list(f"{d}/escape")),
        ("stat", lambda: sb.files.stat(f"{d}/escape/hostname")),
        ("exists", lambda: sb.files.exists(f"{d}/escape/hostname")),
        ("delete", lambda: sb.files.delete(f"{d}/escape/hostname")),
        ("copy-into", lambda: sb.files.copy(f"{d}/local.txt", f"{d}/escape/axe-conformance")),
        ("move-into", lambda: sb.files.move(f"{d}/local.txt", f"{d}/escape/axe-conformance")),
        ("copy-out", lambda: sb.files.copy(f"{d}/escape/hostname", f"{d}/stolen")),
        ("extract-into", lambda: sb.files.extract(f"{d}/escape", make_tar([("x.txt", "file", 0o644, b"x")]))),
    ]
    for op, fn in ops:
        with pytest.raises(SandboxRequestError) as ei:
            fn()
        assert http_status(ei) == 403, op
    sb.commands.run(f"ln -s local.txt {d}/inside")
    assert sb.files.read(f"{d}/inside") == b"x", "a symlink that stays inside the root is followed"


def test_files_symlink_entries(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/real/f.txt", b"12")
    sb.commands.run(f"cd {d} && ln -s /etc escape && ln -s real dirlink && ln -s real/f.txt filelink && ln -s missing broken")
    entries = sb.files.list(d)
    assert names(entries) == ["dirlink", "filelink", "real"], "in-root links followed, broken/escaping omitted"
    by = {e.name: e for e in entries}
    assert by["dirlink"].type == "directory"
    assert (by["filelink"].type, by["filelink"].size) == ("file", 2)
    assert names(sb.files.list(d, recursive=True)) == ["dirlink", "filelink", "real", "real/f.txt"]

    sb.files.delete(f"{d}/escape", recursive=True)
    assert sb.commands.run("test -f /etc/hostname && printf kept").stdout == "kept"
    sb.files.delete(f"{d}/dirlink", recursive=True)
    assert sb.files.exists(f"{d}/real/f.txt"), "deleting a directory link must not clear its target"
    sb.files.move(f"{d}/filelink", f"{d}/renamed-link")
    assert sb.commands.run(f"readlink {d}/renamed-link").stdout == "real/f.txt\n"


def test_files_transfer_edge_cases(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/f.txt", b"f")
    sb.files.write(f"{d}/dir/inner.txt", b"i")
    for op, fn, want in [
        ("move onto itself", lambda: sb.files.move(f"{d}/f.txt", f"{d}/f.txt", overwrite=True), 400),
        ("copy into own subtree", lambda: sb.files.copy(f"{d}/dir", f"{d}/dir/sub"), 400),
        ("move dir over file", lambda: sb.files.move(f"{d}/dir", f"{d}/f.txt", overwrite=True), 409),
        ("copy missing", lambda: sb.files.copy(f"{d}/missing", f"{d}/x"), 404),
    ]:
        with pytest.raises(SandboxRequestError) as ei:
            fn()
        assert http_status(ei) == want, op


def test_files_list_root(sb: Sandbox, d: str) -> None:
    assert "conformance" in names(sb.files.list("/"))
    assert "conformance" in names(sb.files.list("."))


def _setup_tree(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/a.txt", b"aaaa")
    sb.files.write(f"{d}/sub/b.txt", b"bb")
    sb.files.write(f"{d}/sub/deeper/c.txt", b"c")


def test_files_list_flat(sb: Sandbox, d: str) -> None:
    _setup_tree(sb, d)
    before = datetime.now(timezone.utc) - timedelta(minutes=1)
    entries = sb.files.list(d)
    assert names(entries) == ["a.txt", "sub"]
    for e in entries:
        assert e.modified.tzinfo is not None and e.modified > before, e
    by = {e.name: e for e in entries}
    assert (by["a.txt"].type, by["a.txt"].size, by["a.txt"].mode) == ("file", 4, "0644")
    assert (by["sub"].type, by["sub"].mode) == ("directory", "0755")
    sb.files.mkdir(f"{d}/empty")
    assert sb.files.list(f"{d}/empty") == []
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.list(f"{d}/missing")
    assert http_status(ei) == 404


def test_files_list_recursive_and_max_depth(sb: Sandbox, d: str) -> None:
    _setup_tree(sb, d)
    assert names(sb.files.list(d, recursive=True)) == ["a.txt", "sub", "sub/b.txt", "sub/deeper", "sub/deeper/c.txt"]
    assert names(sb.files.list(d, recursive=True, max_depth=1)) == ["a.txt", "sub"]
    assert names(sb.files.list(d, recursive=True, max_depth=2)) == ["a.txt", "sub", "sub/b.txt", "sub/deeper"]


def test_files_stat(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/s.txt", b"12345")
    e = sb.files.stat(f"{d}/s.txt")
    assert (e.name, e.type, e.size, e.mode) == ("s.txt", "file", 5, "0644")
    assert abs(datetime.now(timezone.utc) - e.modified) < timedelta(minutes=5)
    e = sb.files.stat(d)
    assert (e.name, e.type) == (d.rsplit("/", 1)[1], "directory")
    e = sb.files.stat("/")
    assert (e.name, e.type) == ("/", "directory"), 'sandboxd names the root "/"'
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.stat(f"{d}/nope")
    assert http_status(ei) == 404


def test_files_exists(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/e.txt", b"x")
    for path, want in [(f"{d}/e.txt", True), (d, True), (f"{d}/nope", False), (f"{d}/e.txt/child", False)]:
        assert sb.files.exists(path) is want, path


def test_files_delete(sb: Sandbox, d: str) -> None:
    _setup_tree(sb, d)
    sb.files.delete(f"{d}/a.txt")
    assert not sb.files.exists(f"{d}/a.txt")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.delete(f"{d}/sub")
    assert http_status(ei) == 409
    assert sb.files.exists(f"{d}/sub/b.txt"), "a rejected non-recursive delete removes nothing"
    sb.files.delete(f"{d}/sub", recursive=True)
    assert not sb.files.exists(f"{d}/sub")
    sb.files.mkdir(f"{d}/emptydir")
    sb.files.delete(f"{d}/emptydir")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.delete(f"{d}/never-existed")
    assert http_status(ei) == 404


def test_files_delete_sandbox_root_rejected(sb: Sandbox) -> None:
    # The SDK refuses "/" client-side; the absolute root path reaches the server.
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.delete(ROOT)
    assert http_status(ei) == 409


def test_files_mkdir(sb: Sandbox, d: str) -> None:
    sb.files.mkdir(f"{d}/p/q/r", parents=True)
    e = sb.files.stat(f"{d}/p/q/r")
    assert (e.type, e.mode) == ("directory", "0755")
    sb.files.mkdir(f"{d}/p/q/r", parents=True)
    sb.files.mkdir(f"{d}/p/q/r")  # existing directory succeeds
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.mkdir(f"{d}/x/y")
    assert http_status(ei) == 404
    sb.files.write(f"{d}/file", b"x")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.mkdir(f"{d}/file")
    assert http_status(ei) == 409


def test_files_move(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/src.txt", b"payload")
    sb.files.move(f"{d}/src.txt", f"{d}/new/parent/dst.txt")  # creates parents
    assert not sb.files.exists(f"{d}/src.txt")
    assert sb.files.read(f"{d}/new/parent/dst.txt") == b"payload"
    sb.files.write(f"{d}/other.txt", b"other")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.move(f"{d}/other.txt", f"{d}/new/parent/dst.txt")
    assert http_status(ei) == 409
    sb.files.move(f"{d}/other.txt", f"{d}/new/parent/dst.txt", overwrite=True)
    assert sb.files.read(f"{d}/new/parent/dst.txt") == b"other"
    sb.files.mkdir(f"{d}/adir")
    sb.files.write(f"{d}/f.txt", b"f")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.move(f"{d}/f.txt", f"{d}/adir", overwrite=True)
    assert http_status(ei) == 409, "overwrite never replaces a directory"
    sb.files.write(f"{d}/tree/leaf.txt", b"leaf")
    sb.files.move(f"{d}/tree", f"{d}/moved-tree")
    assert sb.files.read(f"{d}/moved-tree/leaf.txt") == b"leaf"
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.move(f"{d}/missing", f"{d}/whatever")
    assert http_status(ei) == 404
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.move(f"{d}/moved-tree", f"{d}/moved-tree/inside")
    assert http_status(ei) == 400


def test_files_copy(sb: Sandbox, d: str) -> None:
    _setup_tree(sb, d)
    sb.files.copy(f"{d}/a.txt", f"{d}/copies/a2.txt")
    assert sb.files.read(f"{d}/a.txt") == sb.files.read(f"{d}/copies/a2.txt") == b"aaaa"
    sb.files.copy(f"{d}/sub", f"{d}/sub-copy")
    assert names(sb.files.list(f"{d}/sub-copy", recursive=True)) == ["b.txt", "deeper", "deeper/c.txt"]
    assert sb.files.read(f"{d}/sub-copy/deeper/c.txt") == b"c"
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.copy(f"{d}/a.txt", f"{d}/copies/a2.txt")
    assert http_status(ei) == 409
    sb.files.write(f"{d}/a.txt", b"changed")
    sb.files.copy(f"{d}/a.txt", f"{d}/copies/a2.txt", overwrite=True)
    assert sb.files.read(f"{d}/copies/a2.txt") == b"changed"


_ARCHIVE = [
    ("top/", "dir", 0o755, b""),
    ("top/hello.txt", "file", 0o644, b"hello from tar"),
    ("top/bin/run.sh", "file", 0o755, b"#!/bin/sh\necho ran\n"),
]


@pytest.mark.parametrize("gz", [False, True], ids=["tar", "tar.gz"])
@pytest.mark.parametrize("as_file", [False, True], ids=["bytes", "fileobj"])
def test_files_extract(sb: Sandbox, d: str, gz: bool, as_file: bool) -> None:
    archive = make_tar(_ARCHIVE, gz=gz)
    sb.files.extract(f"{d}/out", io.BytesIO(archive) if as_file else archive)  # creates the target
    assert sb.files.read(f"{d}/out/top/hello.txt") == b"hello from tar"
    assert sb.commands.run("./top/bin/run.sh", cwd=f"{d}/out").stdout == "ran\n", "archive modes are kept"


def test_files_extract_into_sandbox_root(sb: Sandbox) -> None:
    top = f"axe-py-extract-{secrets.token_hex(4)}"
    try:
        sb.files.extract("/", make_tar([(f"{top}/x.txt", "file", 0o644, b"at root")]))
        assert sb.files.read(f"{top}/x.txt") == b"at root"
    finally:
        sb.files.delete(top, recursive=True)


def test_files_extract_errors(sb: Sandbox, d: str) -> None:
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.extract(f"{d}/bad", b"this is not a tar archive at all, not even close........")
    assert http_status(ei) == 400
    sb.files.write(f"{d}/out/top", b"a file where the archive wants a directory")
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.extract(f"{d}/out", make_tar([("top/", "dir", 0o755, b""), ("top/x.txt", "file", 0o644, b"x")]))
    assert http_status(ei) == 409


def test_files_extract_rejects_traversal(sb: Sandbox, d: str) -> None:
    with pytest.raises(SandboxRequestError) as ei:
        sb.files.extract(f"{d}/out", make_tar([("../../escaped.txt", "file", 0o644, b"nope")]))
    assert http_status(ei) == 403
    assert not sb.files.exists("conformance/escaped.txt")


# ---------------------------------------------------------------------------
# watcher (FileWatcherService.WatchDir)
# ---------------------------------------------------------------------------

_END = object()


class Watch:
    """Runs a sync watcher.watch() iterator on a thread with its own Sandbox,
    so the test can wait with timeouts. close() closes that Sandbox's
    connection, which is the SDK's documented way to stop a sync watch."""

    def __init__(self, path: str, recursive: bool = False) -> None:
        self.sb = new_sandbox()
        self.q: queue.Queue[Any] = queue.Queue()
        self.error: BaseException | None = None
        self.ended = threading.Event()
        self.stopping = False
        self._t = threading.Thread(target=self._run, args=(path, recursive), daemon=True)
        self._t.start()

    def _run(self, path: str, recursive: bool) -> None:
        try:
            for ev in self.sb.watcher.watch(path, recursive=recursive):
                self.q.put(ev)
        except BaseException as e:  # noqa: BLE001
            if not self.stopping:
                self.error = e
        finally:
            self.ended.set()
            self.q.put(_END)

    def next(self, timeout: float = 3.0, pred: Callable[[FileEvent], bool] = lambda _: True) -> FileEvent:
        deadline = time.monotonic() + timeout
        seen: list[Any] = []
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                pytest.fail(f"timed out waiting for event; saw {seen}")
            try:
                ev = self.q.get(timeout=remaining)
            except queue.Empty:
                continue
            if ev is _END:
                pytest.fail(f"watch ended (error={self.error!r}); saw {seen}")
            if pred(ev):
                return ev
            seen.append(ev)

    def drain(self, seconds: float) -> list[Any]:
        out = []
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            try:
                out.append(self.q.get(timeout=left))
            except queue.Empty:
                break
        return out

    def prime(self, sb: Sandbox, d: str) -> None:
        """Write a probe until its event arrives, so the watch is established."""
        probe = ".probe" if d in (".", "") else f"{d}/.probe"
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            sb.files.write(probe, b"p")
            evs = self.drain(0.3)
            assert _END not in evs, f"watch ended while priming: {self.error!r}"
            assert all(e.type != "error" for e in evs), evs
            if any(e.path == probe for e in evs):
                sb.files.delete(probe)
                self.drain(0.3)
                return
        pytest.fail("watch never reported the probe file")

    def close(self) -> None:
        self.stopping = True
        self.sb.close_connection()
        self._t.join(timeout=5)


@pytest.fixture
def watch() -> Iterator[Callable[..., Watch]]:
    made: list[Watch] = []

    def make(path: str, recursive: bool = False) -> Watch:
        w = Watch(path, recursive)
        made.append(w)
        return w

    yield make
    for w in made:
        w.close()


def _is(typ: str, path: str) -> Callable[[FileEvent], bool]:
    return lambda ev: ev.type == typ and ev.path == path


def test_watch_dir_events(sb: Sandbox, d: str, watch: Callable[..., Watch]) -> None:
    w = watch(d)
    w.prime(sb, d)
    p = f"{d}/w.txt"
    sb.commands.run(f"touch {p}")
    w.next(pred=_is("create", p))
    sb.commands.run(f"echo more >> {p}")
    w.next(pred=_is("write", p))
    sb.commands.run(f"chmod 600 {p}")
    w.next(pred=_is("chmod", p))
    sb.commands.run(f"mv {p} {d}/renamed.txt")
    w.next(pred=_is("rename", p))
    w.next(pred=_is("create", f"{d}/renamed.txt"))
    sb.commands.run(f"rm {d}/renamed.txt")
    w.next(pred=_is("remove", f"{d}/renamed.txt"))


def test_watch_recursive(sb: Sandbox, d: str, watch: Callable[..., Watch]) -> None:
    sb.files.mkdir(f"{d}/existing")
    w = watch(d, recursive=True)
    w.prime(sb, d)
    sb.commands.run(f"touch {d}/existing/x.txt")
    w.next(pred=_is("create", f"{d}/existing/x.txt"))
    sb.files.mkdir(f"{d}/later")
    w.next(pred=_is("create", f"{d}/later"))
    deadline = time.monotonic() + 5
    while True:
        sb.commands.run(f"echo hi >> {d}/later/y.txt")
        if any(getattr(e, "path", "").startswith(f"{d}/later/y.txt") for e in w.drain(0.3)):
            return
        assert time.monotonic() < deadline, "no event from a directory created during a recursive watch"


def test_watch_non_recursive_ignores_nested(sb: Sandbox, d: str, watch: Callable[..., Watch]) -> None:
    sb.files.mkdir(f"{d}/nested")
    w = watch(d)
    w.prime(sb, d)
    sb.commands.run(f"touch {d}/nested/deep.txt; touch {d}/top.txt")
    ev = w.next(pred=lambda e: e.type == "create")
    assert ev.path == f"{d}/top.txt", "non-recursive watch must not report nested files"


def test_watch_sandbox_root(sb: Sandbox, watch: Callable[..., Watch]) -> None:
    w = watch(".")
    w.prime(sb, ".")
    name = f"axe-py-root-watch-{secrets.token_hex(4)}"
    sb.commands.run(f"touch {name} && rm {name}")
    w.next(pred=_is("create", name))
    w.next(pred=_is("remove", name))


def test_watch_errors(sb: Sandbox, d: str) -> None:
    sb.files.write(f"{d}/file", b"x")
    sb.commands.run(f"ln -s /etc {d}/escape")
    for path, code in [(f"{d}/missing", grpc.StatusCode.NOT_FOUND),
                       (f"{d}/file", grpc.StatusCode.INVALID_ARGUMENT),
                       (f"{d}/escape", grpc.StatusCode.PERMISSION_DENIED)]:
        with pytest.raises(RuntimeError) as ei:
            next(iter(sb.watcher.watch(path)))
        assert grpc_code(ei.value) == code, path


def test_watch_watched_dir_removed(sb: Sandbox, d: str, watch: Callable[..., Watch]) -> None:
    sb.files.mkdir(f"{d}/gone")
    w = watch(f"{d}/gone")
    w.prime(sb, f"{d}/gone")
    sb.files.delete(f"{d}/gone", recursive=True)
    w.next(pred=lambda e: e.type == "error")
    assert w.ended.wait(3), "removing the watched directory ends the stream"
    assert w.error is None, f"the stream ends cleanly, not with {w.error!r}"


# ---------------------------------------------------------------------------
# auth (axed started with --auth-token-file)
# ---------------------------------------------------------------------------

needs_auth = pytest.mark.skipif(TOKEN is None, reason="AXE_AUTH_TOKEN not set; axed runs without auth")


@needs_auth
@pytest.mark.parametrize("token", [None, "wrong"], ids=["missing", "wrong"])
def test_auth_rejected(token: str | None) -> None:
    s = new_sandbox(token=None if token is None else f"not-{TOKEN}")
    try:
        assert s.health().status == "ok", "GET /v1/health is exempt from auth"
        for op, fn in [
            ("metadata", s.metadata),
            ("read", lambda: s.files.read("anything.txt")),
            ("write", lambda: s.files.write("conformance/unauth.txt", b"x")),
            ("list", lambda: s.files.list("/")),
            ("exists", lambda: s.files.exists("/")),
            ("stat", lambda: s.files.stat("/")),
        ]:
            with pytest.raises(SandboxRequestError) as ei:
                fn()
            assert http_status(ei) == 401, op
        for op, fn in [
            ("run", lambda: s.commands.run("true")),
            ("start", lambda: s.commands.start("true")),
            ("watch", lambda: next(iter(s.watcher.watch("/")))),
        ]:
            with pytest.raises(RuntimeError) as ei2:
                fn()
            assert grpc_code(ei2.value) == grpc.StatusCode.UNAUTHENTICATED, op
    finally:
        s.close_connection()


@needs_auth
def test_auth_valid(sb: Sandbox) -> None:
    sb.metadata()
    assert sb.commands.run("printf authed").stdout == "authed"
    with sb.commands.start("printf streamed") as h:
        assert collect(h)[0] == b"streamed"


# ---------------------------------------------------------------------------
# Async client (AsyncSandbox: httpx REST + grpc.aio)
# ---------------------------------------------------------------------------

def run_async(fn: Callable[[AsyncSandbox], Any]) -> None:
    async def main() -> None:
        s = new_async_sandbox()
        try:
            await fn(s)
        finally:
            await s.close_connection()
    asyncio.run(main())


def test_async_health_and_metadata() -> None:
    async def body(s: AsyncSandbox) -> None:
        assert (await s.health()).status == "ok"
        md = await s.metadata()
        assert all(k.startswith("SANDBOX_") for k in md.env)
        if METADATA_FIXTURE:
            assert md.env.get("SANDBOX_CONFORMANCE") == "yes"
    run_async(body)


def test_async_run(sb: Sandbox, d: str) -> None:
    sb.files.mkdir(f"{d}/work")

    async def body(s: AsyncSandbox) -> None:
        res = await s.commands.run("printf out; printf err >&2; exit 3")
        assert (res.stdout, res.stderr, res.exit_code) == ("out", "err", 3)
        res = await s.commands.run('printf %s "$V"; basename "$PWD"', env={"V": "v:"}, cwd=f"{d}/work")
        assert res.stdout == "v:work\n"
        with pytest.raises(RuntimeError) as ei:
            await s.commands.run("true", cwd=f"{d}/missing")
        assert grpc_code(ei.value) == grpc.StatusCode.NOT_FOUND
        res = await s.commands.run("printf partial; exec sleep 30", command_timeout=1)
        assert (res.timed_out, res.exit_code, res.stdout) == (True, 124, "partial")
    run_async(body)


def test_async_start_stream_and_signal(sb: Sandbox, d: str) -> None:
    async def body(s: AsyncSandbox) -> None:
        async with await s.commands.start("printf ready; printf e >&2; exec sleep 30", cwd=d) as h:
            assert h.process_id > 0
            got = {"stdout": b"", "stderr": b""}
            code = None
            signalled = False
            async for ev in h.events():
                if isinstance(ev, ProcessExitEvent):
                    code = ev.exit_code
                    continue
                got[ev.type] += ev.data
                if not signalled and got["stdout"] == b"ready" and got["stderr"] == b"e":
                    await h.signal(signal.SIGTERM)
                    signalled = True
            assert (got["stdout"], got["stderr"], code) == (b"ready", b"e", 143)
            with pytest.raises(LookupError):
                await h.signal("SIGKILL")
        async with await s.commands.start("stty size", pty=PtySize(cols=90, rows=33)) as h:
            out = b""
            async for ev in h.events():
                if not isinstance(ev, ProcessExitEvent):
                    out += ev.data
            assert out.strip() == b"33 90"
        with pytest.raises(RuntimeError) as ei:
            await s.commands.start("true", cwd=f"{d}/missing")
        assert grpc_code(ei.value) == grpc.StatusCode.NOT_FOUND
    run_async(body)


class _AsyncSink:
    def __init__(self) -> None:
        self.buf = bytearray()

    async def write(self, b: bytes) -> int:
        self.buf += b
        return len(b)


def test_async_files(sb: Sandbox, d: str) -> None:
    async def body(s: AsyncSandbox) -> None:
        f = s.files
        content = b"\x00async\xff" * 100000
        await f.write(f"{d}/a/b.bin", content)
        assert await f.read(f"{d}/a/b.bin") == content
        sink = _AsyncSink()
        assert await f.read_to(f"{d}/a/b.bin", sink) == len(content)
        assert bytes(sink.buf) == content
        await f.write(f"{d}/log", io.BytesIO(b"1"))
        await f.write(f"{d}/log", b"2", append=True)
        assert await f.read(f"{d}/log") == b"12"
        with pytest.raises(SandboxRequestError) as ei:
            await f.write(f"{d}/log", b"3", create_only=True)
        assert ei.value.status_code == 412
        with pytest.raises(SandboxRequestError) as ei:
            await f.read(f"{d}/nope")
        assert ei.value.status_code == 404
        with pytest.raises(SandboxRequestError) as ei:
            await f.read(d)
        assert ei.value.status_code == 409
        assert names(await f.list(d)) == ["a", "log"]
        assert names(await f.list(d, recursive=True)) == ["a", "a/b.bin", "log"]
        assert names(await f.list(d, recursive=True, max_depth=1)) == ["a", "log"]
        st = await f.stat(f"{d}/log")
        assert (st.name, st.type, st.size, st.mode) == ("log", "file", 2, "0644")
        assert (await f.stat("/")).name == "/"
        assert await f.exists(f"{d}/log") and not await f.exists(f"{d}/nope")
        await f.mkdir(f"{d}/m/n", parents=True)
        with pytest.raises(SandboxRequestError) as ei:
            await f.mkdir(f"{d}/x/y")
        assert ei.value.status_code == 404
        await f.copy(f"{d}/log", f"{d}/m/n/log2")
        await f.move(f"{d}/m/n/log2", f"{d}/moved/log3")
        assert await f.read(f"{d}/moved/log3") == b"12"
        with pytest.raises(SandboxRequestError) as ei:
            await f.move(f"{d}/log", f"{d}/moved/log3")
        assert ei.value.status_code == 409
        await f.move(f"{d}/log", f"{d}/moved/log3", overwrite=True)
        await f.extract(f"{d}/x", make_tar(_ARCHIVE, gz=True))
        assert await f.read(f"{d}/x/top/hello.txt") == b"hello from tar"
        await f.extract(f"{d}/y", io.BytesIO(make_tar(_ARCHIVE)))
        assert await f.read(f"{d}/y/top/hello.txt") == b"hello from tar"
        with pytest.raises(SandboxRequestError) as ei:
            await f.delete(d)
        assert ei.value.status_code == 409
        await f.delete(d, recursive=True)
        assert not await f.exists(d)
    run_async(body)


def test_async_watch(sb: Sandbox, d: str) -> None:
    async def body(s: AsyncSandbox) -> None:
        events: asyncio.Queue[Any] = asyncio.Queue()

        async def consume() -> None:
            try:
                async for ev in s.watcher.watch(d):
                    await events.put(ev)
            finally:
                await events.put(_END)

        task = asyncio.create_task(consume())
        try:
            # Prime: write a probe until the watch reports it.
            deadline = time.monotonic() + 5
            primed = False
            while not primed and time.monotonic() < deadline:
                await s.files.write(f"{d}/.probe", b"p")
                try:
                    while True:
                        ev = await asyncio.wait_for(events.get(), 0.3)
                        assert ev is not _END, "watch ended while priming"
                        primed = primed or ev.path == f"{d}/.probe"
                except asyncio.TimeoutError:
                    pass
            assert primed, "async watch never reported the probe file"
            await s.commands.run(f"touch {d}/aw.txt")
            while True:
                ev = await asyncio.wait_for(events.get(), 3)
                assert ev is not _END
                if ev.type == "create" and ev.path == f"{d}/aw.txt":
                    break
        finally:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

        with pytest.raises(RuntimeError) as ei:
            async for _ in s.watcher.watch(f"{d}/missing"):
                pass
        assert grpc_code(ei.value) == grpc.StatusCode.NOT_FOUND
    run_async(body)


@needs_auth
def test_async_auth_rejected() -> None:
    async def main() -> None:
        s = new_async_sandbox(token=None)
        try:
            assert (await s.health()).status == "ok"
            with pytest.raises(SandboxRequestError) as ei:
                await s.files.read("anything.txt")
            assert ei.value.status_code == 401
            with pytest.raises(RuntimeError) as ei2:
                await s.commands.run("true")
            assert grpc_code(ei2.value) == grpc.StatusCode.UNAUTHENTICATED
        finally:
            await s.close_connection()
    asyncio.run(main())

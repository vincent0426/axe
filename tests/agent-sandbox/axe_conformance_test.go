// AXE conformance suite for the agent-sandbox Go SDK.
//
// This file is copied into clients/go/sandbox of an agent-sandbox checkout
// (pinned commit in tests/agent-sandbox/go.sh) and drives the real SDK against an
// external axed. Every test goes through public SDK methods; only the
// connection bootstrap reuses the package-internal helper the upstream
// sandboxd tests use (newReadySandboxdTestSandboxWith + SetGRPCTarget).
//
// Environment:
//
//	AXE_REST_URL   REST base URL, e.g. http://axed:8080 (required; tests fail if unset)
//	AXE_GRPC_ADDR  gRPC host:port, e.g. axed:9090 (required)
//	AXE_ROOT_DIR   axed --root-dir (default /workspace)
//	AXE_AUTH_TOKEN token axed was started with via --auth-token-file;
//	                when set, every test authenticates and the auth tests run.
//	AXE_METADATA   "1" when axed was started with the metadata env fixture
//	                (SANDBOX_CONFORMANCE=yes, SANDBOX_API_TOKEN=..., OTHER_CONFORMANCE=no).
//	AXE_TARGET     "sandboxd" when the daemon is upstream sandboxd (tests/run.sh
//	                go-sandboxd). Every test must pass there too. A future test
//	                of an intended difference (docs/reference/sandboxd-compatibility.mdx)
//	                must skip when it is set, with a reason naming that page.
package sandbox

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	pathpkg "path"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

type axeEnv struct {
	rest, grpc, root, token string
}

// axeEnvOrFail reads the harness environment. The suite only runs under
// tests/agent-sandbox/go.sh, so a missing variable is a broken harness, not a
// reason to skip.
func axeEnvOrFail(t *testing.T) axeEnv {
	t.Helper()
	e := axeEnv{
		rest:  os.Getenv("AXE_REST_URL"),
		grpc:  os.Getenv("AXE_GRPC_ADDR"),
		root:  os.Getenv("AXE_ROOT_DIR"),
		token: os.Getenv("AXE_AUTH_TOKEN"),
	}
	if e.rest == "" || e.grpc == "" {
		t.Fatal("AXE_REST_URL and AXE_GRPC_ADDR not set; run this suite with tests/run.sh go")
	}
	if e.root == "" {
		e.root = "/workspace"
	}
	return e
}

// axeSandboxWithToken connects a ready sandboxd-mode Sandbox to axed,
// authenticating with token ("" sends no credential).
func axeSandboxWithToken(t *testing.T, token string) *Sandbox {
	t.Helper()
	e := axeEnvOrFail(t)
	sb := newReadySandboxdTestSandboxWith(e.rest, func(o *Options) {
		o.SandboxdAuthToken = token
		o.RequestTimeout = 20 * time.Second
		o.PerAttemptTimeout = 10 * time.Second
	})
	sb.connector.SetGRPCTarget(e.grpc)
	t.Cleanup(func() { require.NoError(t, sb.Disconnect(context.Background())) })
	return sb
}

func axeSandbox(t *testing.T) *Sandbox {
	t.Helper()
	return axeSandboxWithToken(t, axeEnvOrFail(t).token)
}

func axeCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// axeDir returns a fresh, empty, sandbox-relative directory for one test.
func axeDir(t *testing.T, sb *Sandbox) string {
	t.Helper()
	var b [4]byte
	_, _ = rand.Read(b[:])
	name := strings.NewReplacer("/", "-", " ", "_").Replace(t.Name())
	dir := "conformance/" + name + "-" + hex.EncodeToString(b[:])
	require.NoError(t, sb.Mkdir(axeCtx(t), dir, true))
	return dir
}

func httpStatus(t *testing.T, err error) int {
	t.Helper()
	var he *HTTPError
	require.Truef(t, errors.As(err, &he), "want *HTTPError, got %T: %v", err, err)
	return he.StatusCode
}

func requireHTTPStatus(t *testing.T, err error, want int) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, want, httpStatus(t, err), "%v", err)
}

func requireCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, want, status.Code(err), "%v", err)
}

func receiveAll(t *testing.T, h *ProcessHandle) *ExecutionResult {
	t.Helper()
	res := &ExecutionResult{ExitCode: -1}
	for {
		ev, err := h.Recv()
		if err == io.EOF {
			return res
		}
		require.NoError(t, err)
		switch ev.Type {
		case ProcessEventStdout:
			res.Stdout += string(ev.Data)
		case ProcessEventStderr:
			res.Stderr += string(ev.Data)
		case ProcessEventExit:
			res.ExitCode = ev.ExitCode
		}
	}
}

// recvStdoutUntil reads stdout events until the accumulated stdout contains want.
func recvStdoutUntil(t *testing.T, h *ProcessHandle, want string) string {
	t.Helper()
	var out strings.Builder
	for !strings.Contains(out.String(), want) {
		ev, err := h.Recv()
		require.NoError(t, err, "waiting for %q, have %q", want, out.String())
		require.Equal(t, ProcessEventStdout, ev.Type, "waiting for %q, have %q", want, out.String())
		out.Write(ev.Data)
	}
	return out.String()
}

// waitGone polls until the PID recorded in pidFile no longer exists (not even
// as a zombie), i.e. the process was killed and reaped.
func waitGone(t *testing.T, sb *Sandbox, dir, pidFile string) {
	t.Helper()
	ctx := axeCtx(t)
	script := `p=$(cat ` + pidFile + `); if [ -e /proc/$p ] && ! grep -q '^[0-9]* ([^)]*) Z' /proc/$p/stat 2>/dev/null; then echo alive; else echo gone; fi`
	deadline := time.Now().Add(3 * time.Second)
	for {
		res, err := sb.Run(ctx, script, WithWorkingDir(dir))
		require.NoError(t, err)
		if strings.TrimSpace(res.Stdout) == "gone" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process from %s still alive after 3s: %q %q", pidFile, res.Stdout, res.Stderr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Runtime endpoints
// ---------------------------------------------------------------------------

func TestAXEHealth(t *testing.T) {
	sb := axeSandbox(t)
	h, err := sb.Health(axeCtx(t))
	require.NoError(t, err)
	require.Equal(t, "ok", h.Status)
	require.GreaterOrEqual(t, h.UptimeSeconds, int64(0))
}

func TestAXEMetadata(t *testing.T) {
	sb := axeSandbox(t)
	md, err := sb.Metadata(axeCtx(t))
	require.NoError(t, err)
	require.NotNil(t, md.Env)
	for k := range md.Env {
		require.True(t, strings.HasPrefix(k, "SANDBOX_"), "metadata leaked non-prefixed %q", k)
	}
	if os.Getenv("AXE_METADATA") == "1" {
		require.Equal(t, "yes", md.Env["SANDBOX_CONFORMANCE"])
		require.NotContains(t, md.Env, "SANDBOX_API_TOKEN", "credential-looking names must be withheld")
		require.NotContains(t, md.Env, "OTHER_CONFORMANCE")
	}
}

// ---------------------------------------------------------------------------
// Commands: unary Run
// ---------------------------------------------------------------------------

func TestAXERun_OutputAndExitCode(t *testing.T) {
	sb := axeSandbox(t)
	res, err := sb.Run(axeCtx(t), "printf out; printf err >&2; exit 3")
	require.NoError(t, err)
	require.Equal(t, "out", res.Stdout)
	require.Equal(t, "err", res.Stderr)
	require.Equal(t, 3, res.ExitCode)
}

func TestAXERun_ShellSemanticsAndBinaryOutput(t *testing.T) {
	sb := axeSandbox(t)
	res, err := sb.Run(axeCtx(t), `a=1; for i in 1 2 3; do a=$((a*2)); done; printf '%s|' "$a"; printf '\000\377'`)
	require.NoError(t, err)
	require.Equal(t, "8|\x00\xff", res.Stdout)
	require.Zero(t, res.ExitCode)
}

func TestAXERun_DefaultWorkingDirIsRoot(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/marker.txt", []byte("root-relative")))
	res, err := sb.Run(ctx, "cat "+dir+"/marker.txt")
	require.NoError(t, err)
	require.Equal(t, "root-relative", res.Stdout)
	res, err = sb.Run(ctx, "pwd")
	require.NoError(t, err)
	require.Equal(t, axeEnvOrFail(t).root, strings.TrimSpace(res.Stdout))
}

func TestAXERun_EnvAndWorkingDir(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/work", false))
	res, err := sb.Run(ctx, `printf '%s:%s:' "$GREETING" "$(basename "$PWD")"; command -v sh >/dev/null && printf path-ok`,
		WithEnv(map[string]string{"GREETING": "first"}),
		WithEnv(map[string]string{"GREETING": "hi", "EXTRA": "x"}),
		WithWorkingDir(dir+"/work"))
	require.NoError(t, err)
	require.Equal(t, "hi:work:path-ok", res.Stdout, "WithEnv merges over the daemon env (PATH kept); later keys win")
}

func TestAXERun_EnvOverridesDaemonEnv(t *testing.T) {
	if os.Getenv("AXE_METADATA") != "1" {
		t.Skip("needs the metadata env fixture")
	}
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	res, err := sb.Run(ctx, `printf '%s' "$SANDBOX_CONFORMANCE"`)
	require.NoError(t, err)
	require.Equal(t, "yes", res.Stdout, "commands inherit the daemon environment")
	res, err = sb.Run(ctx, `printf '%s' "$SANDBOX_CONFORMANCE"`, WithEnv(map[string]string{"SANDBOX_CONFORMANCE": "override"}))
	require.NoError(t, err)
	require.Equal(t, "override", res.Stdout)
}

func TestAXERun_WorkingDirErrors(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/file", []byte("x")))
	_, err := sb.Run(ctx, "true", WithWorkingDir(dir+"/missing"))
	requireCode(t, err, codes.NotFound)
	_, err = sb.Run(ctx, "true", WithWorkingDir(dir+"/file"))
	requireCode(t, err, codes.InvalidArgument)
	_, err = sb.Run(ctx, "ln -s /etc "+dir+"/escape")
	require.NoError(t, err)
	_, err = sb.Run(ctx, "true", WithWorkingDir(dir+"/escape"))
	requireCode(t, err, codes.PermissionDenied)
}

func TestAXERun_KilledBySignalExitCode(t *testing.T) {
	sb := axeSandbox(t)
	res, err := sb.Run(axeCtx(t), "kill -KILL $$")
	require.NoError(t, err)
	require.Equal(t, 128+9, res.ExitCode)
}

func TestAXERun_StdinIsClosed(t *testing.T) {
	sb := axeSandbox(t)
	ctx, cancel := context.WithTimeout(axeCtx(t), 5*time.Second)
	defer cancel()
	res, err := sb.Run(ctx, "cat; printf done")
	require.NoError(t, err, "Run has no stdin, so cat must see EOF immediately")
	require.Equal(t, "done", res.Stdout)
}

func TestAXERun_CommandNotFound(t *testing.T) {
	sb := axeSandbox(t)
	res, err := sb.Run(axeCtx(t), "definitely-not-a-command-axe")
	require.NoError(t, err)
	require.Equal(t, 127, res.ExitCode)
	require.Contains(t, res.Stderr, "not found")
}

func TestAXERun_LargeOutput(t *testing.T) {
	sb := axeSandbox(t)
	res, err := sb.Run(axeCtx(t), "head -c 3000000 /dev/zero | tr '\\0' a")
	require.NoError(t, err)
	require.Zero(t, res.ExitCode)
	require.Len(t, res.Stdout, 3000000)
}

// ---------------------------------------------------------------------------
// Commands: streaming Start
// ---------------------------------------------------------------------------

func TestAXEStart_IncrementalOutput(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	h, err := sb.Commands().Start(ctx, "printf early; while [ ! -f released ]; do sleep 0.01; done; printf late; printf problem >&2; exit 7", WithWorkingDir(dir))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	require.NotZero(t, h.ProcessID())
	ev, err := h.Recv()
	require.NoError(t, err)
	require.Equal(t, ProcessEventStdout, ev.Type)
	require.Equal(t, []byte("early"), ev.Data, "output must arrive before the command completes")
	_, err = sb.Run(ctx, "touch released", WithWorkingDir(dir))
	require.NoError(t, err)
	res := receiveAll(t, h)
	require.Equal(t, "late", res.Stdout)
	require.Equal(t, "problem", res.Stderr)
	require.Equal(t, 7, res.ExitCode)
	// Recv after EOF keeps returning EOF.
	_, err = h.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestAXEStart_StdinWriteAndEOF(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, "cat")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	require.NoError(t, h.WriteStdin(ctx, []byte("hello\n")))
	require.Equal(t, "hello\n", recvStdoutUntil(t, h, "hello\n"), "stdin must be delivered before EOF")
	require.NoError(t, h.WriteStdin(ctx, []byte("world")))
	require.NoError(t, h.CloseStdin(ctx))
	res := receiveAll(t, h)
	require.Equal(t, "world", res.Stdout)
	require.Zero(t, res.ExitCode)
}

func TestAXEStart_LargeStdin(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, "wc -c")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	// Larger than one 1 MiB WriteStdin chunk.
	require.NoError(t, h.WriteStdin(ctx, bytes.Repeat([]byte("z"), 3<<20+17)))
	require.NoError(t, h.CloseStdin(ctx))
	res := receiveAll(t, h)
	require.Equal(t, "3145745", strings.TrimSpace(res.Stdout))
	require.Zero(t, res.ExitCode)
}

func TestAXEStart_LargeOutputStreams(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, "head -c 8000000 /dev/zero | tr '\\0' b; head -c 1000000 /dev/zero | tr '\\0' e >&2; exit 255")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	chunks := 0
	var out, errOut int
	code := -1
	for {
		ev, err := h.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		switch ev.Type {
		case ProcessEventStdout:
			chunks++
			out += len(ev.Data)
			require.Equal(t, bytes.Repeat([]byte("b"), len(ev.Data)), ev.Data)
		case ProcessEventStderr:
			errOut += len(ev.Data)
		case ProcessEventExit:
			code = ev.ExitCode
		}
	}
	require.Equal(t, 8000000, out)
	require.Equal(t, 1000000, errOut)
	require.Greater(t, chunks, 1, "output is streamed in chunks")
	require.Equal(t, 255, code)
}

func TestAXEStart_ResizeWithoutPTY(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, "cat")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	requireCode(t, h.ResizeTTY(ctx, 120, 40), codes.FailedPrecondition)
	require.NoError(t, h.WriteStdin(ctx, []byte("still running\n")))
	require.NoError(t, h.CloseStdin(ctx))
	res := receiveAll(t, h)
	require.Zero(t, res.ExitCode)
	require.Equal(t, "still running\n", res.Stdout)
}

func TestAXEStart_PTYAndResize(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, "stty -echo && stty size && read -r line && stty size >&2", WithPTY(80, 24))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	require.Equal(t, "24 80", strings.TrimSpace(recvStdoutUntil(t, h, "\n")))
	// EOF is rejected for a PTY process; the process keeps running.
	requireCode(t, h.CloseStdin(ctx), codes.FailedPrecondition)
	require.NoError(t, h.ResizeTTY(ctx, 120, 40))
	require.NoError(t, h.WriteStdin(ctx, []byte("continue\n")))
	res := receiveAll(t, h)
	require.Zero(t, res.ExitCode)
	require.Equal(t, "40 120", strings.TrimSpace(res.Stdout), "PTY merges stderr into stdout")
	require.Empty(t, res.Stderr)
}

func TestAXEStart_PTYIsATerminal(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, `[ -t 0 ] && [ -t 1 ] && printf tty`, WithPTY(100, 30))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	res := receiveAll(t, h)
	require.Zero(t, res.ExitCode)
	require.Equal(t, "tty", strings.TrimSpace(res.Stdout))
}

func TestAXEStart_SignalTrapAndExitCode(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	h, err := sb.Commands().Start(ctx, "trap 'printf stopped; exit 23' TERM; printf ready; while :; do sleep 0.01; done")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	recvStdoutUntil(t, h, "ready")
	require.NoError(t, h.SendSignal(ctx, SignalSIGTERM))
	res := receiveAll(t, h)
	require.Equal(t, "stopped", res.Stdout)
	require.Equal(t, 23, res.ExitCode)
}

func TestAXEStart_SignalExitCodes(t *testing.T) {
	for _, tc := range []struct {
		sig  ProcessSignal
		code int
	}{{SignalSIGINT, 130}, {SignalSIGTERM, 143}, {SignalSIGKILL, 137}} {
		t.Run(string(tc.sig), func(t *testing.T) {
			sb := axeSandbox(t)
			ctx := axeCtx(t)
			h, err := sb.Commands().Start(ctx, "printf ready; exec sleep 30")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, h.Close()) })
			recvStdoutUntil(t, h, "ready")
			require.NoError(t, h.SendSignal(ctx, tc.sig))
			res := receiveAll(t, h)
			require.Equal(t, tc.code, res.ExitCode, "killed by signal n exits 128+n")
		})
	}
}

func TestAXEStart_SignalReachesProcessGroup(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	h, err := sb.Commands().Start(ctx, "sleep 30 & echo $! > child.pid; printf ready; wait", WithWorkingDir(dir))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	recvStdoutUntil(t, h, "ready")
	require.NoError(t, h.SendSignal(ctx, SignalSIGKILL))
	res := receiveAll(t, h)
	require.Equal(t, 137, res.ExitCode)
	waitGone(t, sb, dir, "child.pid")
}

func TestAXEStart_EnvAndWorkingDir(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/work", false))
	h, err := sb.Commands().Start(ctx, `printf '%s:' "$STREAM_ENV"; basename "$PWD"; exit 11`,
		WithEnv(map[string]string{"STREAM_ENV": "original"}),
		WithEnv(map[string]string{"STREAM_ENV": "overridden"}), WithWorkingDir(dir+"/work"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	res := receiveAll(t, h)
	require.Equal(t, "overridden:work\n", res.Stdout)
	require.Equal(t, 11, res.ExitCode)
}

func TestAXEStart_MissingWorkingDir(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	_, err := sb.Commands().Start(ctx, "true", WithWorkingDir("conformance/definitely-missing"))
	requireCode(t, err, codes.NotFound)
}

func TestAXEStart_CancelAndCloseKillProcess(t *testing.T) {
	for _, action := range []string{"cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			sb := axeSandbox(t)
			dir := axeDir(t, sb)
			ctx, cancel := context.WithCancel(axeCtx(t))
			defer cancel()
			h, err := sb.Commands().Start(ctx, "echo $$ > proc.pid; printf ready; exec sleep 30", WithWorkingDir(dir))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, h.Close()) })
			recvStdoutUntil(t, h, "ready")
			if action == "cancel" {
				cancel()
			} else {
				require.NoError(t, h.Close())
			}
			waitGone(t, sb, dir, "proc.pid")
		})
	}
}

func TestAXEStart_CloseIsolatesSharedConnection(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	first, err := sb.Commands().Start(ctx, "echo $$ > first.pid; printf ready; exec sleep 30", WithWorkingDir(dir))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close()) })
	recvStdoutUntil(t, first, "ready")
	second, err := sb.Commands().Start(ctx, "printf alive; while [ ! -f released ]; do sleep 0.01; done; exit 0", WithWorkingDir(dir))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	recvStdoutUntil(t, second, "alive")
	require.NoError(t, first.Close())
	waitGone(t, sb, dir, "first.pid")
	res, err := sb.Run(ctx, "printf connected; touch released", WithWorkingDir(dir))
	require.NoError(t, err)
	require.Equal(t, "connected", res.Stdout)
	ev, err := second.Recv()
	require.NoError(t, err)
	require.Equal(t, ProcessEventExit, ev.Type)
	require.Zero(t, ev.ExitCode)
	_, err = second.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestAXEStart_ConcurrentProcesses(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	var handles []*ProcessHandle
	seen := map[int32]bool{}
	for i := range 5 {
		h, err := sb.Commands().Start(ctx, "printf "+string(rune('a'+i))+"; exit "+string(rune('0'+i)))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, h.Close()) })
		require.False(t, seen[h.ProcessID()], "process IDs must be unique")
		seen[h.ProcessID()] = true
		handles = append(handles, h)
	}
	for i, h := range handles {
		res := receiveAll(t, h)
		require.Equal(t, string(rune('a'+i)), res.Stdout)
		require.Equal(t, i, res.ExitCode)
	}
}

// ---------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------

func TestAXEFiles_WriteReadRoundTrip(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	content := append([]byte("binary\x00\xff\n"), bytes.Repeat([]byte{0xAB}, 1<<20)...)
	require.NoError(t, sb.Write(ctx, dir+"/nested/deeper/blob.bin", content), "Write creates parent directories")
	got, err := sb.Read(ctx, dir+"/nested/deeper/blob.bin")
	require.NoError(t, err)
	require.Equal(t, content, got)

	require.NoError(t, sb.Write(ctx, dir+"/nested/deeper/blob.bin", []byte("short")))
	got, err = sb.Read(ctx, dir+"/nested/deeper/blob.bin")
	require.NoError(t, err)
	require.Equal(t, "short", string(got), "Write replaces the whole file")

	// The command side sees the same bytes.
	res, err := sb.Run(ctx, "cat "+dir+"/nested/deeper/blob.bin")
	require.NoError(t, err)
	require.Equal(t, "short", res.Stdout)
}

func TestAXEFiles_SpecialCharactersAndAbsolutePaths(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	name := dir + "/with space & ü#?%.txt"
	require.NoError(t, sb.Write(ctx, name, []byte("odd")))
	got, err := sb.Read(ctx, name)
	require.NoError(t, err)
	require.Equal(t, "odd", string(got))
	ok, err := sb.Exists(ctx, name)
	require.NoError(t, err)
	require.True(t, ok)

	// An absolute path under the root names the same file.
	abs := axeEnvOrFail(t).root + "/" + dir + "/abs.txt"
	require.NoError(t, sb.Write(ctx, abs, []byte("absolute")))
	got, err = sb.Read(ctx, dir+"/abs.txt")
	require.NoError(t, err)
	require.Equal(t, "absolute", string(got))
}

func TestAXEFiles_WriteReaderAndReadTo(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	content := bytes.Repeat([]byte("0123456789"), 300000)
	require.NoError(t, sb.WriteReader(ctx, dir+"/stream.txt", bytes.NewReader(content)))
	var buf bytes.Buffer
	n, err := sb.ReadTo(ctx, dir+"/stream.txt", &buf)
	require.NoError(t, err)
	require.Equal(t, int64(len(content)), n)
	require.Equal(t, content, buf.Bytes())
}

func TestAXEFiles_ReadEmptyFile(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/empty", nil))
	got, err := sb.Read(ctx, dir+"/empty")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
}

func TestAXEFiles_Append(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/log.txt", []byte("one\n")))
	require.NoError(t, sb.Write(ctx, dir+"/log.txt", []byte("two\n"), WithAppend()))
	require.NoError(t, sb.WriteReader(ctx, dir+"/log.txt", strings.NewReader("three\n"), WithAppend()))
	got, err := sb.Read(ctx, dir+"/log.txt")
	require.NoError(t, err)
	require.Equal(t, "one\ntwo\nthree\n", string(got))

	require.NoError(t, sb.Write(ctx, dir+"/fresh/new.txt", []byte("created"), WithAppend()))
	got, err = sb.Read(ctx, dir+"/fresh/new.txt")
	require.NoError(t, err)
	require.Equal(t, "created", string(got), "append creates a missing file")
}

func TestAXEFiles_CreateOnly(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/once.txt", []byte("first"), WithCreateOnly()))
	err := sb.Write(ctx, dir+"/once.txt", []byte("second"), WithCreateOnly())
	requireHTTPStatus(t, err, http.StatusPreconditionFailed)
	got, err := sb.Read(ctx, dir+"/once.txt")
	require.NoError(t, err)
	require.Equal(t, "first", string(got), "a rejected create-only write leaves the file untouched")

	err = sb.Write(ctx, dir, []byte("x"), WithCreateOnly())
	requireHTTPStatus(t, err, http.StatusPreconditionFailed)
}

func TestAXEFiles_ReadErrors(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	_, err := sb.Read(ctx, dir+"/missing.txt")
	requireHTTPStatus(t, err, http.StatusNotFound)
	_, err = sb.Read(ctx, dir)
	requireHTTPStatus(t, err, http.StatusConflict)
	require.NoError(t, sb.Write(ctx, dir+"/file", []byte("x")))
	_, err = sb.Read(ctx, dir+"/file/child")
	requireHTTPStatus(t, err, http.StatusNotFound)
}

func TestAXEFiles_WriteOntoDirectoryRejected(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/d", false))
	err := sb.Write(ctx, dir+"/d", []byte("x"))
	requireHTTPStatus(t, err, http.StatusBadRequest)
}

func TestAXEFiles_SymlinkEscapeForbidden(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	_, err := sb.Run(ctx, "ln -s /etc "+dir+"/escape")
	require.NoError(t, err)
	_, err = sb.Read(ctx, dir+"/escape/hostname")
	requireHTTPStatus(t, err, http.StatusForbidden)
	err = sb.Write(ctx, dir+"/escape/axe-conformance", []byte("x"))
	requireHTTPStatus(t, err, http.StatusForbidden)
	_, err = sb.List(ctx, dir+"/escape")
	requireHTTPStatus(t, err, http.StatusForbidden)
	_, err = sb.Stat(ctx, dir+"/escape/hostname")
	requireHTTPStatus(t, err, http.StatusForbidden)
	_, err = sb.Exists(ctx, dir+"/escape/hostname")
	requireHTTPStatus(t, err, http.StatusForbidden)
	requireHTTPStatus(t, sb.Delete(ctx, dir+"/escape/hostname", false), http.StatusForbidden)
	require.NoError(t, sb.Write(ctx, dir+"/local.txt", []byte("x")))
	requireHTTPStatus(t, sb.Copy(ctx, dir+"/local.txt", dir+"/escape/axe-conformance", false), http.StatusForbidden)
	requireHTTPStatus(t, sb.Move(ctx, dir+"/local.txt", dir+"/escape/axe-conformance", false), http.StatusForbidden)
	requireHTTPStatus(t, sb.Copy(ctx, dir+"/escape/hostname", dir+"/stolen", false), http.StatusForbidden)

	// A symlink that stays inside the root is followed.
	_, err = sb.Run(ctx, "ln -s local.txt "+dir+"/inside")
	require.NoError(t, err)
	got, err := sb.Read(ctx, dir+"/inside")
	require.NoError(t, err)
	require.Equal(t, "x", string(got))
}

func TestAXEFiles_SymlinkEntries(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/real/f.txt", []byte("12")))
	_, err := sb.Run(ctx, "cd "+dir+" && ln -s /etc escape && ln -s real dirlink && ln -s real/f.txt filelink && ln -s missing broken")
	require.NoError(t, err)

	// Listings follow in-root links, and omit broken or escaping ones.
	entries, err := sb.List(ctx, dir)
	require.NoError(t, err)
	require.Equal(t, []string{"dirlink", "filelink", "real"}, entryNames(entries))
	for _, e := range entries {
		switch e.Name {
		case "dirlink":
			require.Equal(t, FileTypeDirectory, e.Type)
		case "filelink":
			require.Equal(t, FileTypeFile, e.Type)
			require.Equal(t, int64(2), e.Size)
		}
	}
	// A recursive listing does not descend through a directory link.
	entries, err = sb.List(ctx, dir, WithRecursive())
	require.NoError(t, err)
	require.Equal(t, []string{"dirlink", "filelink", "real", "real/f.txt"}, entryNames(entries))

	// Delete removes the link, never its target.
	require.NoError(t, sb.Delete(ctx, dir+"/escape", true))
	res, err := sb.Run(ctx, "test -f /etc/hostname && printf kept")
	require.NoError(t, err)
	require.Equal(t, "kept", res.Stdout)
	require.NoError(t, sb.Delete(ctx, dir+"/dirlink", true))
	ok, err := sb.Exists(ctx, dir+"/real/f.txt")
	require.NoError(t, err)
	require.True(t, ok, "deleting a directory link must not clear its target")

	// Move renames the link itself.
	require.NoError(t, sb.Move(ctx, dir+"/filelink", dir+"/renamed-link", false))
	res, err = sb.Run(ctx, "readlink "+dir+"/renamed-link")
	require.NoError(t, err)
	require.Equal(t, "real/f.txt\n", res.Stdout)
}

func TestAXEFiles_TransferEdgeCases(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/f.txt", []byte("f")))
	require.NoError(t, sb.Write(ctx, dir+"/d/inner.txt", []byte("i")))

	requireHTTPStatus(t, sb.Move(ctx, dir+"/f.txt", dir+"/f.txt", true), http.StatusBadRequest)
	requireHTTPStatus(t, sb.Copy(ctx, dir+"/d", dir+"/d/sub", false), http.StatusBadRequest)
	requireHTTPStatus(t, sb.Move(ctx, dir+"/d", dir+"/f.txt", true), http.StatusConflict)
	requireHTTPStatus(t, sb.Copy(ctx, dir+"/missing", dir+"/x", false), http.StatusNotFound)
}

func TestAXEFiles_ExtractErrors(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	requireHTTPStatus(t, sb.Extract(ctx, dir+"/bad", strings.NewReader("this is not a tar archive at all, not even close........")), http.StatusBadRequest)

	require.NoError(t, sb.Write(ctx, dir+"/out/top", []byte("a file where the archive wants a directory")))
	archive := makeTar(t, false, []tar.Header{
		{Name: "top/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "top/x.txt", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{"top/x.txt": "x"})
	requireHTTPStatus(t, sb.Extract(ctx, dir+"/out", bytes.NewReader(archive)), http.StatusConflict)
}

func TestAXEFiles_DeleteSandboxRootRejected(t *testing.T) {
	sb := axeSandbox(t)
	// The SDK refuses "/" client-side; the absolute root path reaches the server.
	err := sb.Delete(axeCtx(t), axeEnvOrFail(t).root, false)
	requireHTTPStatus(t, err, http.StatusConflict)
}

func TestAXEFiles_ListRoot(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	axeDir(t, sb)
	entries, err := sb.List(ctx, "/")
	require.NoError(t, err)
	require.Contains(t, entryNames(entries), "conformance")
}

func setupTree(t *testing.T, sb *Sandbox, dir string) {
	t.Helper()
	ctx := axeCtx(t)
	require.NoError(t, sb.Write(ctx, dir+"/a.txt", []byte("aaaa")))
	require.NoError(t, sb.Write(ctx, dir+"/sub/b.txt", []byte("bb")))
	require.NoError(t, sb.Write(ctx, dir+"/sub/deeper/c.txt", []byte("c")))
}

func entryNames(entries []FileEntry) []string {
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name)
	}
	sort.Strings(names)
	return names
}

func TestAXEFiles_ListFlat(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	setupTree(t, sb, dir)
	before := time.Now().Add(-time.Minute)
	entries, err := sb.List(ctx, dir)
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt", "sub"}, entryNames(entries))
	for _, e := range entries {
		require.True(t, e.ModTime.After(before), "ModTime %v must be a recent RFC 3339 time", e.ModTime)
		switch e.Name {
		case "a.txt":
			require.Equal(t, FileTypeFile, e.Type)
			require.Equal(t, int64(4), e.Size)
			require.Equal(t, "0644", e.Mode)
		case "sub":
			require.Equal(t, FileTypeDirectory, e.Type)
			require.Equal(t, "0755", e.Mode)
		}
	}

	require.NoError(t, sb.Mkdir(ctx, dir+"/empty", false))
	entries, err = sb.List(ctx, dir+"/empty")
	require.NoError(t, err)
	require.NotNil(t, entries)
	require.Empty(t, entries)

	_, err = sb.List(ctx, dir+"/missing")
	requireHTTPStatus(t, err, http.StatusNotFound)
}

func TestAXEFiles_ListRecursiveAndMaxDepth(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	setupTree(t, sb, dir)

	entries, err := sb.List(ctx, dir, WithRecursive())
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt", "sub", "sub/b.txt", "sub/deeper", "sub/deeper/c.txt"}, entryNames(entries))

	entries, err = sb.List(ctx, dir, WithRecursive(), WithMaxDepth(1))
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt", "sub"}, entryNames(entries))

	entries, err = sb.List(ctx, dir, WithRecursive(), WithMaxDepth(2))
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt", "sub", "sub/b.txt", "sub/deeper"}, entryNames(entries))

	entries, err = sb.List(ctx, dir, WithMaxDepth(3))
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt", "sub"}, entryNames(entries), "max_depth has no effect without recursive")
}

func TestAXEFiles_Stat(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/s.txt", []byte("12345")))
	e, err := sb.Stat(ctx, dir+"/s.txt")
	require.NoError(t, err)
	require.Equal(t, "s.txt", e.Name)
	require.Equal(t, FileTypeFile, e.Type)
	require.Equal(t, int64(5), e.Size)
	require.Equal(t, "0644", e.Mode)
	require.WithinDuration(t, time.Now(), e.ModTime, 5*time.Minute)

	e, err = sb.Stat(ctx, dir)
	require.NoError(t, err)
	require.Equal(t, FileTypeDirectory, e.Type)
	require.Equal(t, dir[strings.LastIndex(dir, "/")+1:], e.Name)

	e, err = sb.Stat(ctx, "/")
	require.NoError(t, err)
	require.Equal(t, FileTypeDirectory, e.Type)
	require.Equal(t, "/", e.Name, "sandboxd names the root \"/\"")

	_, err = sb.Stat(ctx, dir+"/nope")
	requireHTTPStatus(t, err, http.StatusNotFound)
}

func TestAXEFiles_Exists(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/e.txt", []byte("x")))
	for path, want := range map[string]bool{dir + "/e.txt": true, dir: true, dir + "/nope": false, dir + "/e.txt/child": false} {
		got, err := sb.Exists(ctx, path)
		require.NoError(t, err, path)
		require.Equal(t, want, got, path)
	}
}

func TestAXEFiles_Delete(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	setupTree(t, sb, dir)

	require.NoError(t, sb.Delete(ctx, dir+"/a.txt", false))
	ok, err := sb.Exists(ctx, dir+"/a.txt")
	require.NoError(t, err)
	require.False(t, ok)

	err = sb.Delete(ctx, dir+"/sub", false)
	requireHTTPStatus(t, err, http.StatusConflict)
	ok, err = sb.Exists(ctx, dir+"/sub/b.txt")
	require.NoError(t, err)
	require.True(t, ok, "a rejected non-recursive delete removes nothing")

	require.NoError(t, sb.Delete(ctx, dir+"/sub", true))
	ok, err = sb.Exists(ctx, dir+"/sub")
	require.NoError(t, err)
	require.False(t, ok)

	require.NoError(t, sb.Mkdir(ctx, dir+"/emptydir", false))
	require.NoError(t, sb.Delete(ctx, dir+"/emptydir", false), "an empty directory deletes without recursive")

	err = sb.Delete(ctx, dir+"/never-existed", false)
	requireHTTPStatus(t, err, http.StatusNotFound)
}

func TestAXEFiles_Mkdir(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/p/q/r", true))
	e, err := sb.Stat(ctx, dir+"/p/q/r")
	require.NoError(t, err)
	require.Equal(t, FileTypeDirectory, e.Type)
	require.Equal(t, "0755", e.Mode)

	require.NoError(t, sb.Mkdir(ctx, dir+"/p/q/r", true), "Mkdir on an existing directory succeeds")
	require.NoError(t, sb.Mkdir(ctx, dir+"/p/q/r", false), "Mkdir on an existing directory succeeds")

	err = sb.Mkdir(ctx, dir+"/x/y", false)
	requireHTTPStatus(t, err, http.StatusNotFound)

	require.NoError(t, sb.Write(ctx, dir+"/file", []byte("x")))
	err = sb.Mkdir(ctx, dir+"/file", false)
	requireHTTPStatus(t, err, http.StatusConflict)
}

func TestAXEFiles_Move(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/src.txt", []byte("payload")))
	require.NoError(t, sb.Move(ctx, dir+"/src.txt", dir+"/new/parent/dst.txt", false), "Move creates missing destination parents")
	ok, err := sb.Exists(ctx, dir+"/src.txt")
	require.NoError(t, err)
	require.False(t, ok)
	got, err := sb.Read(ctx, dir+"/new/parent/dst.txt")
	require.NoError(t, err)
	require.Equal(t, "payload", string(got))

	require.NoError(t, sb.Write(ctx, dir+"/other.txt", []byte("other")))
	err = sb.Move(ctx, dir+"/other.txt", dir+"/new/parent/dst.txt", false)
	requireHTTPStatus(t, err, http.StatusConflict)
	require.NoError(t, sb.Move(ctx, dir+"/other.txt", dir+"/new/parent/dst.txt", true))
	got, err = sb.Read(ctx, dir+"/new/parent/dst.txt")
	require.NoError(t, err)
	require.Equal(t, "other", string(got))

	require.NoError(t, sb.Mkdir(ctx, dir+"/adir", false))
	require.NoError(t, sb.Write(ctx, dir+"/f.txt", []byte("f")))
	err = sb.Move(ctx, dir+"/f.txt", dir+"/adir", true)
	requireHTTPStatus(t, err, http.StatusConflict)

	require.NoError(t, sb.Write(ctx, dir+"/tree/leaf.txt", []byte("leaf")))
	require.NoError(t, sb.Move(ctx, dir+"/tree", dir+"/moved-tree", false))
	got, err = sb.Read(ctx, dir+"/moved-tree/leaf.txt")
	require.NoError(t, err)
	require.Equal(t, "leaf", string(got))

	err = sb.Move(ctx, dir+"/missing", dir+"/whatever", false)
	requireHTTPStatus(t, err, http.StatusNotFound)
	err = sb.Move(ctx, dir+"/moved-tree", dir+"/moved-tree/inside", false)
	requireHTTPStatus(t, err, http.StatusBadRequest)
}

func TestAXEFiles_Copy(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	setupTree(t, sb, dir)
	require.NoError(t, sb.Copy(ctx, dir+"/a.txt", dir+"/copies/a2.txt", false))
	for _, p := range []string{dir + "/a.txt", dir + "/copies/a2.txt"} {
		got, err := sb.Read(ctx, p)
		require.NoError(t, err)
		require.Equal(t, "aaaa", string(got))
	}
	require.NoError(t, sb.Copy(ctx, dir+"/sub", dir+"/sub-copy", false))
	entries, err := sb.List(ctx, dir+"/sub-copy", WithRecursive())
	require.NoError(t, err)
	require.Equal(t, []string{"b.txt", "deeper", "deeper/c.txt"}, entryNames(entries))
	got, err := sb.Read(ctx, dir+"/sub-copy/deeper/c.txt")
	require.NoError(t, err)
	require.Equal(t, "c", string(got))

	err = sb.Copy(ctx, dir+"/a.txt", dir+"/copies/a2.txt", false)
	requireHTTPStatus(t, err, http.StatusConflict)
	require.NoError(t, sb.Write(ctx, dir+"/a.txt", []byte("changed")))
	require.NoError(t, sb.Copy(ctx, dir+"/a.txt", dir+"/copies/a2.txt", true))
	got, err = sb.Read(ctx, dir+"/copies/a2.txt")
	require.NoError(t, err)
	require.Equal(t, "changed", string(got))
}

func makeTar(t *testing.T, gz bool, entries []tar.Header, bodies map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	var w io.Writer = &buf
	var gzw *gzip.Writer
	if gz {
		gzw = gzip.NewWriter(&buf)
		w = gzw
	}
	tw := tar.NewWriter(w)
	for _, h := range entries {
		h := h
		body := bodies[h.Name]
		if h.Typeflag == tar.TypeReg {
			h.Size = int64(len(body))
		}
		require.NoError(t, tw.WriteHeader(&h))
		if body != "" {
			_, err := tw.Write([]byte(body))
			require.NoError(t, err)
		}
	}
	require.NoError(t, tw.Close())
	if gzw != nil {
		require.NoError(t, gzw.Close())
	}
	return buf.Bytes()
}

func TestAXEFiles_Extract(t *testing.T) {
	for _, gz := range []bool{false, true} {
		name := "tar"
		if gz {
			name = "tar.gz"
		}
		t.Run(name, func(t *testing.T) {
			sb := axeSandbox(t)
			ctx := axeCtx(t)
			dir := axeDir(t, sb)
			archive := makeTar(t, gz, []tar.Header{
				{Name: "top/", Typeflag: tar.TypeDir, Mode: 0o755},
				{Name: "top/hello.txt", Typeflag: tar.TypeReg, Mode: 0o644},
				{Name: "top/bin/run.sh", Typeflag: tar.TypeReg, Mode: 0o755},
			}, map[string]string{"top/hello.txt": "hello from tar", "top/bin/run.sh": "#!/bin/sh\necho ran\n"})
			require.NoError(t, sb.Extract(ctx, dir+"/out", bytes.NewReader(archive)), "Extract creates the target directory")
			got, err := sb.Read(ctx, dir+"/out/top/hello.txt")
			require.NoError(t, err)
			require.Equal(t, "hello from tar", string(got))
			res, err := sb.Run(ctx, "./top/bin/run.sh", WithWorkingDir(dir+"/out"))
			require.NoError(t, err)
			require.Equal(t, "ran\n", res.Stdout, "file modes from the archive are kept")
		})
	}
}

func TestAXEFiles_ExtractRejectsTraversal(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	archive := makeTar(t, false, []tar.Header{
		{Name: "../../escaped.txt", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{"../../escaped.txt": "nope"})
	requireHTTPStatus(t, sb.Extract(ctx, dir+"/out", bytes.NewReader(archive)), http.StatusForbidden)
	ok, err := sb.Exists(ctx, "conformance/escaped.txt")
	require.NoError(t, err)
	require.False(t, ok)
}

// ---------------------------------------------------------------------------
// Watch
// ---------------------------------------------------------------------------

// nextEvent returns the next event matching pred, or fails after timeout.
func nextEvent(t *testing.T, ch <-chan FileEvent, timeout time.Duration, pred func(FileEvent) bool) FileEvent {
	t.Helper()
	deadline := time.After(timeout)
	var seen []FileEvent
	for {
		select {
		case ev, ok := <-ch:
			require.Truef(t, ok, "watch channel closed; saw %+v", seen)
			if pred(ev) {
				return ev
			}
			seen = append(seen, ev)
		case <-deadline:
			t.Fatalf("timed out waiting for event; saw %+v", seen)
		}
	}
}

// primeWatch writes a probe file until its event arrives, so the watch is
// known to be established server-side (WatchDir returns before that).
func primeWatch(t *testing.T, sb *Sandbox, ch <-chan FileEvent, dir string) {
	t.Helper()
	ctx := axeCtx(t)
	probe := pathpkg.Join(dir, ".probe")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		require.NoError(t, sb.Write(ctx, probe, []byte("p")))
		// One write can produce several events (temp file, rename, ...):
		// consume everything that arrives before the stream goes quiet.
		seen := false
	drain:
		for {
			select {
			case ev, ok := <-ch:
				require.True(t, ok, "watch channel closed while priming")
				require.NotEqual(t, FileEventError, ev.Type, "%+v", ev)
				seen = seen || ev.Path == probe
			case <-time.After(250 * time.Millisecond):
				break drain
			}
		}
		if seen {
			require.NoError(t, sb.Delete(ctx, probe, false))
			drainFor(ch, 300*time.Millisecond)
			return
		}
	}
	t.Fatal("watch never reported the probe file")
}

func drainFor(ch <-chan FileEvent, d time.Duration) {
	timer := time.After(d)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-timer:
			return
		}
	}
}

// requireClosed fails unless ch closes within d, skipping any events still
// queued before the close.
func requireClosed(t *testing.T, ch <-chan FileEvent, d time.Duration, msg string) {
	t.Helper()
	timer := time.After(d)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-timer:
			t.Fatal(msg)
		}
	}
}

func TestAXEWatch_DirEvents(t *testing.T) {
	sb := axeSandbox(t)
	ctx, cancel := context.WithCancel(axeCtx(t))
	defer cancel()
	dir := axeDir(t, sb)
	ch, err := sb.WatchDir(ctx, dir, false)
	require.NoError(t, err)
	primeWatch(t, sb, ch, dir)

	path := dir + "/w.txt"
	is := func(typ FileEventType, p string) func(FileEvent) bool {
		return func(ev FileEvent) bool { return ev.Type == typ && ev.Path == p }
	}
	_, err = sb.Run(ctx, "touch "+path)
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, is(FileEventCreate, path))

	_, err = sb.Run(ctx, "echo more >> "+path)
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, is(FileEventWrite, path))

	_, err = sb.Run(ctx, "chmod 600 "+path)
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, is(FileEventChmod, path))

	_, err = sb.Run(ctx, "mv "+path+" "+dir+"/renamed.txt")
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, is(FileEventRename, path))
	nextEvent(t, ch, 3*time.Second, is(FileEventCreate, dir+"/renamed.txt"))

	_, err = sb.Run(ctx, "rm "+dir+"/renamed.txt")
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, is(FileEventRemove, dir+"/renamed.txt"))

	cancel()
	requireClosed(t, ch, 3*time.Second, "channel did not close after cancel")
}

func TestAXEWatch_Recursive(t *testing.T) {
	sb := axeSandbox(t)
	ctx, cancel := context.WithCancel(axeCtx(t))
	defer cancel()
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/existing", false))
	ch, err := sb.WatchDir(ctx, dir, true)
	require.NoError(t, err)
	primeWatch(t, sb, ch, dir)

	_, err = sb.Run(ctx, "touch "+dir+"/existing/x.txt")
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, func(ev FileEvent) bool {
		return ev.Type == FileEventCreate && ev.Path == dir+"/existing/x.txt"
	})

	// A directory created during the watch is added automatically.
	require.NoError(t, sb.Mkdir(ctx, dir+"/later", false))
	nextEvent(t, ch, 3*time.Second, func(ev FileEvent) bool {
		return ev.Type == FileEventCreate && ev.Path == dir+"/later"
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = sb.Run(ctx, "echo hi >> "+dir+"/later/y.txt")
		require.NoError(t, err)
		select {
		case ev, ok := <-ch:
			require.True(t, ok, "watch ended before reporting the nested file")
			if strings.HasPrefix(ev.Path, dir+"/later/y.txt") {
				return
			}
		case <-time.After(300 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("no event from a directory created during a recursive watch")
		}
	}
}

func TestAXEWatch_NonRecursiveIgnoresNested(t *testing.T) {
	sb := axeSandbox(t)
	ctx, cancel := context.WithCancel(axeCtx(t))
	defer cancel()
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/nested", false))
	ch, err := sb.WatchDir(ctx, dir, false)
	require.NoError(t, err)
	primeWatch(t, sb, ch, dir)
	_, err = sb.Run(ctx, "touch "+dir+"/nested/deep.txt; touch "+dir+"/top.txt")
	require.NoError(t, err)
	ev := nextEvent(t, ch, 3*time.Second, func(ev FileEvent) bool { return ev.Type == FileEventCreate })
	require.Equal(t, dir+"/top.txt", ev.Path, "non-recursive watch must not report nested files")
}

func TestAXEWatch_SandboxRoot(t *testing.T) {
	sb := axeSandbox(t)
	ctx, cancel := context.WithCancel(axeCtx(t))
	defer cancel()
	ch, err := sb.WatchDir(ctx, ".", false)
	require.NoError(t, err)
	primeWatch(t, sb, ch, ".")
	var b [4]byte
	_, _ = rand.Read(b[:])
	name := "axe-root-watch-" + hex.EncodeToString(b[:])
	_, err = sb.Run(ctx, "touch "+name+" && rm "+name)
	require.NoError(t, err)
	nextEvent(t, ch, 3*time.Second, func(ev FileEvent) bool { return ev.Type == FileEventCreate && ev.Path == name })
	nextEvent(t, ch, 3*time.Second, func(ev FileEvent) bool { return ev.Type == FileEventRemove && ev.Path == name })
}

func TestAXEWatch_Errors(t *testing.T) {
	sb := axeSandbox(t)
	ctx := axeCtx(t)
	dir := axeDir(t, sb)
	require.NoError(t, sb.Write(ctx, dir+"/file", []byte("x")))
	_, err := sb.Run(ctx, "ln -s /etc "+dir+"/escape")
	require.NoError(t, err)
	for path, wantCode := range map[string]string{
		dir + "/missing": "NotFound",
		dir + "/file":    "InvalidArgument",
		dir + "/escape":  "PermissionDenied",
	} {
		ch, err := sb.WatchDir(ctx, path, false)
		require.NoError(t, err, "rejections arrive on the stream, not from WatchDir")
		ev := nextEvent(t, ch, 3*time.Second, func(FileEvent) bool { return true })
		require.Equal(t, FileEventError, ev.Type, path)
		require.Contains(t, ev.Error, wantCode, path)
		requireClosed(t, ch, 3*time.Second, path+": terminal error did not close the channel")
	}
}

func TestAXEWatch_WatchedDirRemoved(t *testing.T) {
	sb := axeSandbox(t)
	ctx, cancel := context.WithCancel(axeCtx(t))
	defer cancel()
	dir := axeDir(t, sb)
	require.NoError(t, sb.Mkdir(ctx, dir+"/gone", false))
	ch, err := sb.WatchDir(ctx, dir+"/gone", false)
	require.NoError(t, err)
	primeWatch(t, sb, ch, dir+"/gone")
	require.NoError(t, sb.Delete(ctx, dir+"/gone", true))
	nextEvent(t, ch, 3*time.Second, func(ev FileEvent) bool { return ev.Type == FileEventError })
	requireClosed(t, ch, 3*time.Second, "stream did not end after the watched directory was removed")
}

// ---------------------------------------------------------------------------
// Auth (axed started with --auth-token-file)
// ---------------------------------------------------------------------------

func TestAXEAuth(t *testing.T) {
	e := axeEnvOrFail(t)
	if e.token == "" {
		t.Skip("AXE_AUTH_TOKEN not set; axed runs without auth")
	}
	for name, token := range map[string]string{"missing": "", "wrong": "not-" + e.token} {
		t.Run(name, func(t *testing.T) {
			sb := axeSandboxWithToken(t, token)
			ctx := axeCtx(t)
			h, err := sb.Health(ctx)
			require.NoError(t, err, "GET /v1/health is exempt from auth")
			require.Equal(t, "ok", h.Status)

			_, err = sb.Metadata(ctx)
			requireHTTPStatus(t, err, http.StatusUnauthorized)
			_, err = sb.Read(ctx, "anything.txt")
			requireHTTPStatus(t, err, http.StatusUnauthorized)
			requireHTTPStatus(t, sb.Write(ctx, "conformance/unauth.txt", []byte("x")), http.StatusUnauthorized)
			_, err = sb.List(ctx, "/")
			requireHTTPStatus(t, err, http.StatusUnauthorized)
			_, err = sb.Exists(ctx, "/")
			requireHTTPStatus(t, err, http.StatusUnauthorized)

			_, err = sb.Run(ctx, "true")
			requireCode(t, err, codes.Unauthenticated)
			_, err = sb.Commands().Start(ctx, "true")
			requireCode(t, err, codes.Unauthenticated)
			ch, err := sb.WatchDir(ctx, "/", false)
			require.NoError(t, err)
			ev := nextEvent(t, ch, 3*time.Second, func(FileEvent) bool { return true })
			require.Equal(t, FileEventError, ev.Type)
			require.Contains(t, ev.Error, "Unauthenticated")
		})
	}
	t.Run("valid", func(t *testing.T) {
		sb := axeSandboxWithToken(t, e.token)
		ctx := axeCtx(t)
		_, err := sb.Metadata(ctx)
		require.NoError(t, err)
		res, err := sb.Run(ctx, "printf authed")
		require.NoError(t, err)
		require.Equal(t, "authed", res.Stdout)
	})
}

package PACKAGE

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// axeConn starts an axed serving Agent Substrate's guest API with root as
// its sandbox root, and extra flags, and returns a connection to it over a
// Unix socket. It is used instead of the in-process server when AXE_BIN is
// set.
func axeConn(t *testing.T, root string, extra ...string) *grpc.ClientConn {
	t.Helper()
	if root == "" {
		root = t.TempDir()
	}
	sock := filepath.Join(t.TempDir(), "axed.sock")
	args := []string{"--agent-substrate", "--agent-sandbox=false", "--cgroups", "off", "--log-format", "text",
		"--listen", "unix://" + sock + "?auth=none", "--root-dir", root}
	cmd := exec.Command(os.Getenv("AXE_BIN"), append(args, extra...)...)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start axed: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for i := 0; i < 200; i++ {
		if _, err := os.Stat(sock); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	conn, err := grpc.NewClient("passthrough:///axed",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial axed: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

//go:build integration

package sandbox_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"ai-agent-world/bus"
	"ai-agent-world/chat"
	"ai-agent-world/core"
	"ai-agent-world/proto"
	"ai-agent-world/sandbox"
)

func TestPodmanIsolationBridgeAndHub(t *testing.T) {
	if os.Getenv("PODMAN_INTEGRATION") != "1" {
		t.Skip("set PODMAN_INTEGRATION=1 to run real Podman integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	rt := sandbox.NewPodmanRuntime("")
	netName := fmt.Sprintf("aw-integ-%d", time.Now().UnixNano())
	if err := rt.EnsureNetwork(ctx, sandbox.NetworkSpec{Name: netName}); err != nil {
		t.Fatalf("EnsureNetwork: %v", err)
	}
	defer func() { _ = rt.RemoveNetwork(context.Background(), netName) }()

	tmp := t.TempDir()
	aliceDir := filepath.Join(tmp, "alice")
	bobDir := filepath.Join(tmp, "bob")
	hubDir := filepath.Join(tmp, "hub")

	hubInfo, err := rt.EnsureContainer(ctx, sandbox.ContainerSpec{
		Name:     netName + "-hub",
		Image:    "ai-agent-world/hub:latest",
		Network:  netName,
		Hostname: "hub",
		Aliases:  []string{"hub"},
		KeepID:   true,
		UID:      1000,
		GID:      1000,
		Sysctls:  map[string]string{"net.ipv4.ip_unprivileged_port_start": "80"},
		Mounts:   []sandbox.Mount{{HostPath: hubDir, ContainerPath: "/data", Relabel: "Z"}},
	})
	if err != nil {
		t.Fatalf("EnsureContainer hub: %v", err)
	}
	defer func() { _ = rt.Remove(context.Background(), hubInfo.ID) }()

	aliceInfo, err := rt.EnsureContainer(ctx, sandbox.ContainerSpec{
		Name:     netName + "-alice",
		Image:    "ai-agent-world/agent:latest",
		Network:  netName,
		Hostname: "alice",
		Aliases:  []string{"alice"},
		KeepID:   true,
		UID:      1000,
		GID:      1000,
		Mounts:   []sandbox.Mount{{HostPath: aliceDir, ContainerPath: "/home/agent", Relabel: "Z"}},
	})
	if err != nil {
		t.Fatalf("EnsureContainer alice: %v", err)
	}
	defer func() { _ = rt.Remove(context.Background(), aliceInfo.ID) }()

	bobInfo, err := rt.EnsureContainer(ctx, sandbox.ContainerSpec{
		Name:     netName + "-bob",
		Image:    "ai-agent-world/agent:latest",
		Network:  netName,
		Hostname: "bob",
		Aliases:  []string{"bob"},
		KeepID:   true,
		UID:      1000,
		GID:      1000,
		Mounts:   []sandbox.Mount{{HostPath: bobDir, ContainerPath: "/home/agent", Relabel: "Z"}},
	})
	if err != nil {
		t.Fatalf("EnsureContainer bob: %v", err)
	}
	defer func() { _ = rt.Remove(context.Background(), bobInfo.ID) }()

	// 1. Inter-container connectivity + Hub.
	res, err := rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: "for i in $(seq 1 20); do curl -sf http://hub/healthz && exit 0; sleep 0.5; done; exit 1",
		User:    "1000:1000",
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("alice cannot reach hub: err=%v exit=%d stdout=%q stderr=%q", err, res.ExitCode, res.Stdout, res.Stderr)
	}

	if _, err := rt.Exec(ctx, bobInfo.ID, sandbox.ExecRequest{
		Command: "nohup python3 -m http.server 8080 >/tmp/http.log 2>&1 & sleep 1",
		User:    "1000:1000",
	}); err != nil {
		t.Fatalf("start bob http server: %v", err)
	}
	res, err = rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: "curl -sf http://bob:8080/ >/dev/null",
		User:    "1000:1000",
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("alice cannot reach bob:8080: err=%v exit=%d stderr=%q", err, res.ExitCode, res.Stderr)
	}

	// 2. Host & internet isolation checks.
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen host probe: %v", err)
	}
	defer ln.Close()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	hostChecks := []string{
		"curl -sf --max-time 2 https://1.1.1.1",
		fmt.Sprintf("curl -sf --max-time 2 http://host.containers.internal:%s", port),
		fmt.Sprintf("curl -sf --max-time 2 http://127.0.0.1:%s", port),
	}
	if lanIP := firstNonLoopbackIPv4(); lanIP != "" {
		hostChecks = append(hostChecks, fmt.Sprintf("curl -sf --max-time 2 http://%s:%s", lanIP, port))
	}
	for _, cmd := range hostChecks {
		res, err := rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{Command: cmd, User: "1000:1000", Timeout: 5 * time.Second})
		if err == nil && res.ExitCode == 0 {
			t.Fatalf("ISOLATION FAILURE: %q succeeded inside alice!", cmd)
		}
	}

	// 3. SELinux Enforcing + wmsg-bridge Unix socket + unspoofable identity.
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b, ContainerRatePerMin: 20})
	chatSvc.RegisterAgent(core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice", IP: aliceInfo.IP})
	chatSvc.RegisterAgent(core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob", IP: bobInfo.IP})

	bm := sandbox.NewBridgeManager(rt, sandbox.BridgeSpec{}, func(ctx context.Context, agentID core.AgentID, req proto.Frame, send func(proto.Frame) error) {
		chatSvc.HandleBridgeRequest(ctx, agentID, req, send)
	})
	bm.Start(ctx, "alice", aliceInfo.ID)
	bm.Start(ctx, "bob", bobInfo.ID)
	defer bm.Close()

	res, err = rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: `for i in $(seq 1 20); do [ -S /run/world/msg.sock ] && break; sleep 0.25; done; wmsg send "#general" "hello from container"`,
		User:    "1000:1000",
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("wmsg send failed: err=%v exit=%d stdout=%q stderr=%q", err, res.ExitCode, res.Stdout, res.Stderr)
	}
	bobInbox := chatSvc.DrainUnread("bob")
	if len(bobInbox) != 1 || bobInbox[0].FromID != "alice" || bobInbox[0].Body != "hello from container" {
		t.Fatalf("unexpected bob inbox: %+v", bobInbox)
	}
	// Live wmsg watch SSE delivery inside bob while alice sends a message.
	watchCh := make(chan sandbox.ExecResult, 1)
	go func() {
		wr, _ := rt.Exec(ctx, bobInfo.ID, sandbox.ExecRequest{
			Command: `for i in $(seq 1 20); do [ -S /run/world/msg.sock ] && break; sleep 0.25; done; timeout 5 wmsg watch --json | head -n 1`,
			User:    "1000:1000",
			Timeout: 10 * time.Second,
		})
		watchCh <- wr
	}()
	time.Sleep(1500 * time.Millisecond)
	if _, err := rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: `wmsg send "#general" "live sse ping"`,
		User:    "1000:1000",
	}); err != nil {
		t.Fatalf("alice live sse send failed: %v", err)
	}
	select {
	case wr := <-watchCh:
		if !strings.Contains(wr.Stdout, "live sse ping") {
			t.Fatalf("bob wmsg watch did not receive live SSE message: exit=%d stdout=%q stderr=%q", wr.ExitCode, wr.Stdout, wr.Stderr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for bob wmsg watch")
	}

	// Agent (UID 1000) cannot kill wmsg-bridge (UID 999).
	res, err = rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: "pkill -f wmsg-bridge",
		User:    "1000:1000",
	})
	if err == nil && res.ExitCode == 0 {
		t.Fatal("SECURITY FAILURE: agent UID 1000 killed wmsg-bridge UID 999")
	}

	// 4. Hub Git repo push from alice and clone from bob.
	res, err = rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: `set -e
curl -sf -X POST http://hub/api/repos -H 'Content-Type: application/json' -d '{"name":"shared","created_by":"alice"}' >/dev/null
git config --global user.name Alice
git config --global user.email alice@world.local
git clone http://hub/git/shared.git /tmp/shared
cd /tmp/shared
echo "hi bob" > note.txt
git add note.txt
git commit -m "init"
git push origin HEAD:main`,
		User: "1000:1000",
	})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("alice git push failed: err=%v exit=%d stdout=%q stderr=%q", err, res.ExitCode, res.Stdout, res.Stderr)
	}
	res, err = rt.Exec(ctx, bobInfo.ID, sandbox.ExecRequest{
		Command: `git clone http://hub/git/shared.git /tmp/shared && cat /tmp/shared/note.txt`,
		User:    "1000:1000",
	})
	if err != nil || res.ExitCode != 0 || !strings.Contains(res.Stdout, "hi bob") {
		t.Fatalf("bob git clone failed: err=%v exit=%d stdout=%q stderr=%q", err, res.ExitCode, res.Stdout, res.Stderr)
	}
	evBytes, err := os.ReadFile(filepath.Join(hubDir, "hub_events.jsonl"))
	if err != nil || !strings.Contains(string(evBytes), "git_push") {
		t.Fatalf("expected git_push in hub_events.jsonl, err=%v data=%s", err, evBytes)
	}

	// 4b. Hub SVG file upload + security headers.
	res, err = rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{
		Command: `set -e
curl -sf -X PUT "http://hub/api/files/logo.svg?uploaded_by=alice" --data-binary '<svg xmlns="http://www.w3.org/2000/svg" width="20" height="20"><circle cx="10" cy="10" r="8" fill="blue"/></svg>' >/dev/null
curl -sI http://hub/files/logo.svg`,
		User: "1000:1000",
	})
	if err != nil || res.ExitCode != 0 || !strings.Contains(strings.ToLower(res.Stdout), "image/svg+xml") || !strings.Contains(strings.ToLower(res.Stdout), "sandbox") {
		t.Fatalf("hub svg file check failed: err=%v exit=%d stdout=%q stderr=%q", err, res.ExitCode, res.Stdout, res.Stderr)
	}

	// 4c. Host -> internal network HTTP/1.1 tunnel via hub -dial (backing the Admin UI reverse proxy).
	for _, target := range []struct {
		addr string
		url  string
		want string
	}{
		{"hub:80", "http://hub/healthz", `"ok":true`},
		{"bob:8080", "http://bob:8080/", "Directory listing"},
	} {
		client := &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				DisableKeepAlives: true,
				DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
					bc, err := rt.StartBridge(dctx, hubInfo.ID, sandbox.BridgeSpec{
						User:    "1000:1000",
						Command: []string{"/usr/local/bin/hub", "-dial", target.addr},
					})
					if err != nil {
						return nil, err
					}
					go func() { _, _ = io.Copy(io.Discard, bc.Stderr()) }()
					return &testBridgeNetConn{bc: bc}, nil
				},
			},
		}
		resp, err := client.Get(target.url)
		if err != nil {
			t.Fatalf("HTTP/1.1 hub -dial %s failed: %v", target.url, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), target.want) {
			t.Fatalf("HTTP/1.1 hub -dial %s status=%d body=%q (want %q)", target.url, resp.StatusCode, string(body), target.want)
		}
	}

	// 5. Pause/Unpause & workspace persistence.
	if _, err := rt.Exec(ctx, aliceInfo.ID, sandbox.ExecRequest{Command: "echo persisted > /home/agent/keep.txt", User: "1000:1000"}); err != nil {
		t.Fatalf("write keep.txt: %v", err)
	}
	if err := rt.Pause(ctx, aliceInfo.ID); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if err := rt.Unpause(ctx, aliceInfo.ID); err != nil {
		t.Fatalf("Unpause: %v", err)
	}
	if err := rt.Stop(ctx, aliceInfo.ID); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	resumed, err := rt.EnsureContainer(ctx, sandbox.ContainerSpec{Name: netName + "-alice"})
	if err != nil || !resumed.Running {
		t.Fatalf("EnsureContainer resume failed: err=%v info=%+v", err, resumed)
	}
	res, err = rt.Exec(ctx, resumed.ID, sandbox.ExecRequest{Command: "cat /home/agent/keep.txt", User: "1000:1000"})
	if err != nil || !strings.Contains(res.Stdout, "persisted") {
		t.Fatalf("workspace file did not persist: err=%v stdout=%q", err, res.Stdout)
	}
}

type testBridgeNetConn struct {
	bc sandbox.BridgeConn
}

func (c *testBridgeNetConn) Read(p []byte) (int, error)       { return c.bc.Stdout().Read(p) }
func (c *testBridgeNetConn) Write(p []byte) (int, error)      { return c.bc.Stdin().Write(p) }
func (c *testBridgeNetConn) Close() error                     { return c.bc.Close() }
func (c *testBridgeNetConn) LocalAddr() net.Addr              { return testDummyAddr("host") }
func (c *testBridgeNetConn) RemoteAddr() net.Addr             { return testDummyAddr("peer") }
func (c *testBridgeNetConn) SetDeadline(time.Time) error      { return nil }
func (c *testBridgeNetConn) SetReadDeadline(time.Time) error  { return nil }
func (c *testBridgeNetConn) SetWriteDeadline(time.Time) error { return nil }

type testDummyAddr string

func (d testDummyAddr) Network() string { return "bridge-exec" }
func (d testDummyAddr) String() string  { return string(d) }

func firstNonLoopbackIPv4() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return ""
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			if v4 := ipNet.IP.To4(); v4 != nil && !v4.IsLoopback() {
				return v4.String()
			}
		}
	}
	return ""
}

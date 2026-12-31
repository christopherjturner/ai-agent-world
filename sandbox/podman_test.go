package sandbox

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"ai-agent-world/core"
	"ai-agent-world/proto"
)

func TestBuildNetworkAndRunIsolationArgs(t *testing.T) {
	netArgs := buildNetworkCreateArgs(NetworkSpec{
		Name:   "test-net",
		Labels: map[string]string{"world": "w1"},
	})
	if !slices.Contains(netArgs, "--internal") {
		t.Fatalf("network args missing --internal: %v", netArgs)
	}
	if !slices.Contains(netArgs, "bridge") {
		t.Fatalf("network args missing bridge driver: %v", netArgs)
	}

	runArgs := buildRunArgs(ContainerSpec{
		Name:        "aw-alice",
		Image:       "ai-agent-world/agent:latest",
		Network:     "test-net",
		Hostname:    "alice",
		Aliases:     []string{"alice"},
		MemoryLimit: "512m",
		CPULimit:    1.0,
		PIDsLimit:   256,
		KeepID:      true,
		UID:         1000,
		GID:         1000,
		Mounts:      []Mount{{HostPath: "/tmp/ws", ContainerPath: "/home/agent", Relabel: "Z"}},
		Labels:      map[string]string{"slot": "alice"},
	})
	joined := strings.Join(runArgs, " ")
	required := []string{
		"--no-hosts",
		"--http-proxy=false",
		"--init",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges:true",
		"--userns=keep-id:uid=1000,gid=1000",
		"--user 1000:1000",
		"--memory 512m",
		"--pids-limit 256",
		"--network-alias alice",
		":/home/agent:Z",
	}
	for _, want := range required {
		if !strings.Contains(joined, want) {
			t.Errorf("run args missing %q:\n%s", want, joined)
		}
	}
}

func TestParseInspectJSONAndNeedsRecreate(t *testing.T) {
	raw := `[
		{
			"Id": "abc123",
			"Name": "/agentworld-net-qwen",
			"Image": "img-old",
			"State": {"Status": "running", "Running": true, "Paused": false},
			"Config": {"Hostname": "oldhost"},
			"NetworkSettings": {
				"IPAddress": "",
				"Networks": {
					"agentworld-net": {
						"IPAddress": "10.89.1.32",
						"Aliases": ["oldhost", "qwen", "oldhost"]
					}
				}
			}
		}
	]`
	info, err := parseInspectJSON(raw)
	if err != nil {
		t.Fatalf("parseInspectJSON: %v", err)
	}
	if info.Hostname != "oldhost" || info.IP != "10.89.1.32" || info.ImageID != "img-old" {
		t.Fatalf("unexpected info: %+v", info)
	}
	if !slices.Equal(info.Aliases, []string{"oldhost", "qwen"}) {
		t.Fatalf("unexpected aliases: %v", info.Aliases)
	}

	matching := ContainerSpec{
		Hostname:              "oldhost",
		Aliases:               []string{"OLDHOST", "qwen"},
		RecreateOnImageChange: true,
	}
	if containerNeedsRecreate(info, matching, "img-old") {
		t.Fatal("expected matching spec not to recreate")
	}
	if !containerNeedsRecreate(info, matching, "img-new") {
		t.Fatal("expected image mismatch to recreate")
	}
	hostMismatch := ContainerSpec{Hostname: "monotype", Aliases: []string{"qwen"}}
	if !containerNeedsRecreate(info, hostMismatch, "") {
		t.Fatal("expected hostname mismatch to recreate")
	}
	aliasMissing := ContainerSpec{Hostname: "oldhost", Aliases: []string{"oldhost", "monotype"}}
	if !containerNeedsRecreate(info, aliasMissing, "") {
		t.Fatal("expected missing alias to recreate")
	}
}

func TestCappedBufferTruncation(t *testing.T) {
	b := newCappedBuffer(10)
	_, _ = b.Write([]byte("0123456789abcdef"))
	out := b.String()
	if !b.truncated || !strings.HasPrefix(out, "0123456789") || !strings.Contains(out, "[output truncated]") {
		t.Fatalf("unexpected truncated buffer: %q", out)
	}
}

func TestBridgeManagerRequestResponse(t *testing.T) {
	rt := NewFakeRuntime()
	conn := NewMemoryBridgeConn()
	rt.BridgeFunc = func(context.Context, string, BridgeSpec) (BridgeConn, error) {
		return conn, nil
	}

	bm := NewBridgeManager(rt, BridgeSpec{}, func(_ context.Context, agentID core.AgentID, req proto.Frame, send func(proto.Frame) error) {
		_ = send(proto.Frame{
			ID:     req.ID,
			Kind:   proto.FrameResponse,
			Status: http.StatusOK,
			Body:   json.RawMessage(`{"agent":"` + string(agentID) + `"}`),
		})
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bm.Start(ctx, "alice", "fake-alice")
	defer bm.Close()

	enc := json.NewEncoder(conn.PeerIn)
	dec := json.NewDecoder(conn.PeerOut)
	if err := enc.Encode(proto.Frame{
		ID: 7, Kind: proto.FrameRequest, Method: http.MethodGet, Path: "/v1/who",
	}); err != nil {
		t.Fatalf("encode req: %v", err)
	}

	done := make(chan proto.Frame, 1)
	go func() {
		var resp proto.Frame
		if err := dec.Decode(&resp); err == nil {
			done <- resp
		}
	}()

	select {
	case resp := <-done:
		if resp.ID != 7 || resp.Status != http.StatusOK || !strings.Contains(string(resp.Body), `"alice"`) {
			t.Fatalf("unexpected response: %+v", resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for bridge response")
	}
}

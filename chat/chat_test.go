package chat

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"ai-agent-world/bus"
	"ai-agent-world/core"
	"ai-agent-world/proto"
)

func TestChannelsDMsPrivacyAndMentions(t *testing.T) {
	b := bus.New()
	svc := NewService(Options{Bus: b, ContainerRatePerMin: 2})
	alice := core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice"}
	bob := core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob"}
	carol := core.AgentState{ID: "carol", Slot: "carol", Name: "Carol", Hostname: "carol"}
	svc.RegisterAgent(alice)
	svc.RegisterAgent(bob)
	svc.RegisterAgent(carol)

	if _, err := svc.Send("alice", "#general", "hello @bob!", core.SourceTool); err != nil {
		t.Fatalf("send general: %v", err)
	}
	if _, err := svc.Send("alice", "@bob", "secret plan", core.SourceTool); err != nil {
		t.Fatalf("send dm: %v", err)
	}

	bobUnread := svc.DrainUnread("bob")
	if len(bobUnread) != 2 {
		t.Fatalf("expected bob to have 2 unread messages, got %d", len(bobUnread))
	}
	if !svc.MentionsAgent("bob", bobUnread[0]) {
		t.Fatal("expected @bob mention detected")
	}

	carolUnread := svc.DrainUnread("carol")
	if len(carolUnread) != 1 || carolUnread[0].Channel != "general" {
		t.Fatalf("carol should only see #general, got %+v", carolUnread)
	}

	if len(svc.Read("carol", "@bob", 0, 10)) != 0 {
		t.Fatal("carol must not read alice->bob DMs")
	}
	if len(svc.Read(AdminAgentID, "@bob", 0, 10)) != 1 {
		t.Fatal("admin should see alice->bob DM")
	}
}

func TestContainerRateLimitAndBridgeIdentityPinning(t *testing.T) {
	svc := NewService(Options{ContainerRatePerMin: 2})
	svc.RegisterAgent(core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice"})
	svc.RegisterAgent(core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob"})

	var responses []proto.Frame
	send := func(f proto.Frame) error {
		responses = append(responses, f)
		return nil
	}

	// Attempt to spoof "from": "bob" inside the JSON body; service must ignore it and use "alice".
	payload := json.RawMessage(`{"from":"bob","to":"#general","body":"hi 1"}`)
	svc.HandleBridgeRequest(context.Background(), "alice", proto.Frame{
		ID: 1, Kind: proto.FrameRequest, Method: http.MethodPost, Path: "/v1/messages", Body: payload,
	}, send)
	if len(responses) != 1 || responses[0].Status != http.StatusCreated {
		t.Fatalf("unexpected response: %+v", responses)
	}
	var sent core.Message
	if err := json.Unmarshal(responses[0].Body, &sent); err != nil {
		t.Fatalf("unmarshal msg: %v", err)
	}
	if sent.FromID != "alice" {
		t.Fatalf("identity spoofed! got FromID=%q, want alice", sent.FromID)
	}

	// Second message allowed, third rate-limited.
	svc.HandleBridgeRequest(context.Background(), "alice", proto.Frame{
		ID: 2, Kind: proto.FrameRequest, Method: http.MethodPost, Path: "/v1/messages",
		Body: json.RawMessage(`{"to":"#general","body":"hi 2"}`),
	}, send)
	svc.HandleBridgeRequest(context.Background(), "alice", proto.Frame{
		ID: 3, Kind: proto.FrameRequest, Method: http.MethodPost, Path: "/v1/messages",
		Body: json.RawMessage(`{"to":"#general","body":"hi 3"}`),
	}, send)
	if responses[2].Status != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on 3rd message, got %d (%s)", responses[2].Status, responses[2].Body)
	}
}

func TestBridgeStreamReceivesMessages(t *testing.T) {
	svc := NewService(Options{})
	svc.RegisterAgent(core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice"})
	svc.RegisterAgent(core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := make(chan proto.Frame, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.HandleBridgeRequest(ctx, "bob", proto.Frame{
			ID: 9, Kind: proto.FrameRequest, Method: http.MethodGet, Path: "/v1/stream",
		}, func(f proto.Frame) error {
			got <- f
			return nil
		})
	}()

	// Wait for initial SSE 200 header frame.
	hdr := <-got
	if hdr.Kind != proto.FrameResponse || hdr.Status != http.StatusOK {
		t.Fatalf("unexpected header frame: %+v", hdr)
	}

	if _, err := svc.Send("alice", "#general", "ping", core.SourceTool); err != nil {
		t.Fatalf("send: %v", err)
	}

	select {
	case ev := <-got:
		if ev.Kind != proto.FrameEvent || !strings.Contains(string(ev.Body), `"ping"`) {
			t.Fatalf("unexpected event frame: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stream event")
	}

	cancel()
	<-done
}

func TestDuplicateSuppressionAndToolRateLimit(t *testing.T) {
	now := time.Now().UTC()
	svc := NewService(Options{
		ToolRatePerMin:  2,
		DuplicateWindow: 3 * time.Minute,
		ClockNow:        func() time.Time { return now },
	})
	svc.RegisterAgent(core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice"})
	svc.RegisterAgent(core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob"})

	if _, err := svc.Send("alice", "@bob", "Still here!", core.SourceTool); err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	// Duplicate to same recipient blocked (case/whitespace normalized).
	if _, err := svc.Send("alice", "@bob", "  still   here! ", core.SourceTool); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("expected duplicate error, got %v", err)
	}
	// Different recipient allowed.
	if _, err := svc.Send("alice", "#general", "Still here!", core.SourceTool); err != nil {
		t.Fatalf("same body to different channel should succeed: %v", err)
	}
	// Third distinct tool message within 1m hits tool rate limit (2/min).
	if _, err := svc.Send("alice", "#general", "Third msg", core.SourceTool); err == nil || !strings.Contains(err.Error(), "rate limit") {
		t.Fatalf("expected tool rate limit error, got %v", err)
	}
	// Advance past duplicate & rate limit window.
	now = now.Add(4 * time.Minute)
	if _, err := svc.Send("alice", "@bob", "Still here!", core.SourceTool); err != nil {
		t.Fatalf("send after window should succeed: %v", err)
	}
}

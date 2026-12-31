package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/OpenRouterTeam/go-sdk/models/components"
)

type stubChatClient struct{}

func (stubChatClient) Send(context.Context, components.ChatRequest) (*components.ChatResult, error) {
	return &components.ChatResult{Model: "mock"}, nil
}

func TestTracingClientWritesJSON(t *testing.T) {
	dir := t.TempDir()
	tc := newTracingClient(stubChatClient{}, dir, "alice", "call")
	if _, err := tc.Send(context.Background(), components.ChatRequest{}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	expected := filepath.Join(dir, "alice", "0001-call.json")
	if _, err := os.Stat(expected); err != nil {
		t.Fatalf("expected trace file %s: %v", expected, err)
	}

	// A new tracing client in the same dir must continue numbering instead of overwriting 0001-call.json.
	tc2 := newTracingClient(stubChatClient{}, dir, "alice", "call")
	if _, err := tc2.Send(context.Background(), components.ChatRequest{}); err != nil {
		t.Fatalf("Send 2: %v", err)
	}
	expected2 := filepath.Join(dir, "alice", "0002-call.json")
	if _, err := os.Stat(expected2); err != nil {
		t.Fatalf("expected continued trace file %s: %v", expected2, err)
	}
}

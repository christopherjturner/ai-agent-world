package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ai-agent-world/agent"
	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/sandbox"
	"ai-agent-world/store"
)

type scriptedBackend struct {
	step atomic.Int32
	peer string
}

func (b *scriptedBackend) Decide(_ context.Context, _ agent.TurnContext) (agent.Decision, error) {
	switch b.step.Add(1) {
	case 1:
		return agent.Decision{Action: agent.Action{Kind: agent.ActionExec, Command: "uname -a"}}, nil
	case 2:
		if b.peer != "" {
			return agent.Decision{Action: agent.Action{Kind: agent.ActionSendMessage, To: "@" + b.peer, Body: "hey!"}}, nil
		}
		return agent.Decision{Action: agent.Action{Kind: agent.ActionWait, Seconds: 60}}, nil
	default:
		return agent.Decision{Action: agent.Action{Kind: agent.ActionWait, Seconds: 60}}, nil
	}
}

func TestHarnessEndToEndGoalsPauseAndResume(t *testing.T) {
	dir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.DataDir = dir
	cfg.SaveEverySeconds = 0
	cfg.Async.MinCycleIntervalMs = 50
	cfg.Async.MinWakeIntervalMs = 20
	cfg.Agents = []config.AgentConfig{
		{Slot: "alice", Name: "Alice", Hostname: "alice", Model: "mock"},
		{Slot: "bob", Name: "Bob", Hostname: "bob", Model: "mock"},
	}

	rt := sandbox.NewFakeRuntime()
	h, err := New(Options{
		Config:     cfg,
		Runtime:    rt,
		EventStore: store.NewMemoryStore(),
		AgentFactory: func(st core.AgentState, _ config.AgentConfig, _ string) (agent.Backend, agent.Consolidator, error) {
			peer := ""
			if st.Slot == "alice" {
				peer = "bob"
			}
			return &scriptedBackend{peer: peer}, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()
	if err := h.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.Chat().Read(core.AgentID("bob"), "@alice", 0, 10)) > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(h.Chat().Read(core.AgentID("bob"), "@alice", 0, 10)) == 0 {
		t.Fatal("expected alice to DM bob")
	}

	h.SetWorldGoal("Collaborate on a shared wiki")
	if err := h.SetAgentGoal("alice", "Create intro page"); err != nil {
		t.Fatalf("SetAgentGoal: %v", err)
	}

	h.Gate().Pause()
	if !rt.PausedIDs["fake-agentworld-net-alice"] {
		t.Fatal("expected Pause to pause alice container")
	}
	h.Gate().Resume()
	if rt.PausedIDs["fake-agentworld-net-alice"] {
		t.Fatal("expected Resume to unpause alice container")
	}

	if err := h.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Verify goals persisted to world.json.
	snap, err := store.LoadState(filepath.Join(dir, "world.json"))
	if err != nil || snap == nil {
		t.Fatalf("LoadState: err=%v snap=%v", err, snap)
	}
	if snap.World.Goal != "Collaborate on a shared wiki" {
		t.Fatalf("world goal did not persist: %q", snap.World.Goal)
	}
	var aliceGoal string
	for _, a := range snap.Agents {
		if a.State.ID == "alice" {
			aliceGoal = a.State.Goal
		}
	}
	if aliceGoal != "Create intro page" {
		t.Fatalf("alice goal did not persist: %q", aliceGoal)
	}
}

func TestHarnessHostnameFromNamePeersSyncAndPruneRemoved(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "world.json")
	prior := store.WorldSnapshot{
		World: core.WorldMeta{WorldID: "test-world", StartedAt: time.Now().UTC()},
		Agents: []store.SavedAgent{
			{State: core.AgentState{ID: "removed", Slot: "removed", Name: "OldBot", Hostname: "oldbot"}},
			{State: core.AgentState{ID: "sw", Slot: "sw", Name: "Still Water"}},
		},
		Chat: store.ChatSnapshot{
			Channels: []core.Channel{{Name: "general", Members: []core.AgentID{"removed", "sw"}}},
		},
	}
	if err := store.SaveState(statePath, prior); err != nil {
		t.Fatalf("SaveState: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.DataDir = dir
	cfg.SaveEverySeconds = 0
	cfg.Async.MinCycleIntervalMs = 50
	cfg.Agents = []config.AgentConfig{
		{Slot: "sw", Name: "Still Water", Model: "mock"},
	}

	rt := sandbox.NewFakeRuntime()
	h, err := New(Options{
		Config:     cfg,
		Runtime:    rt,
		EventStore: store.NewMemoryStore(),
		AgentFactory: func(_ core.AgentState, _ config.AgentConfig, _ string) (agent.Backend, agent.Consolidator, error) {
			return &scriptedBackend{}, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = h.Stop() }()

	agents := h.Agents()
	if len(agents) != 1 || agents[0].Hostname != "still-water" {
		t.Fatalf("expected hostname derived from name 'still-water', got %+v", agents)
	}
	// Verify removed agent pruned from #general.
	for _, ch := range h.Chat().ListChannels() {
		if ch.Name == "general" {
			for _, m := range ch.Members {
				if m == "removed" {
					t.Fatalf("expected removed agent pruned from #general members: %v", ch.Members)
				}
			}
		}
	}
	// Verify hub peers.json written with agent IP and Name.
	rawPeers, err := os.ReadFile(filepath.Join(dir, "hub", "peers.json"))
	if err != nil {
		t.Fatalf("read peers.json: %v", err)
	}
	var peers map[string]struct {
		Name     string `json:"name"`
		Hostname string `json:"hostname"`
	}
	if err := json.Unmarshal(rawPeers, &peers); err != nil {
		t.Fatalf("decode peers.json: %v", err)
	}
	p, ok := peers[agents[0].IP]
	if !ok || p.Name != "Still Water" || p.Hostname != "still-water" {
		t.Fatalf("unexpected peers.json entry for %s: %+v (all=%s)", agents[0].IP, p, string(rawPeers))
	}
}

func TestHarnessClearedGoalsPersistAcrossRestartAndWorldGoalReplacesPersonal(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "world.json")
	prior := store.WorldSnapshot{
		World: core.WorldMeta{WorldID: "test-world", Goal: "", StartedAt: time.Now().UTC()},
		Agents: []store.SavedAgent{
			{State: core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice", Goal: ""}},
		},
	}
	if err := store.SaveState(statePath, prior); err != nil {
		t.Fatalf("SaveState: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.DataDir = dir
	cfg.SaveEverySeconds = 0
	cfg.WorldGoal = "Config world goal should NOT resurrect"
	cfg.Async.MinCycleIntervalMs = 50
	cfg.Agents = []config.AgentConfig{
		{Slot: "alice", Name: "Alice", Hostname: "alice", Goal: "Config agent goal should NOT resurrect", Model: "mock"},
	}

	rt := sandbox.NewFakeRuntime()
	h, err := New(Options{
		Config:     cfg,
		Runtime:    rt,
		EventStore: store.NewMemoryStore(),
		AgentFactory: func(_ core.AgentState, _ config.AgentConfig, _ string) (agent.Backend, agent.Consolidator, error) {
			return &scriptedBackend{}, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = h.Stop() }()

	if g := h.WorldGoal(); g != "" {
		t.Fatalf("cleared world goal resurrected from config: %q", g)
	}
	if g := h.Agents()[0].Goal; g != "" {
		t.Fatalf("cleared agent goal resurrected from config: %q", g)
	}

	// Set a personal goal, then replace it with a world goal using clearAgentGoals=true.
	if err := h.SetAgentGoal("alice", "Old personal task"); err != nil {
		t.Fatalf("SetAgentGoal: %v", err)
	}
	if h.Agents()[0].GoalUpdatedAt.IsZero() {
		t.Fatal("expected GoalUpdatedAt to be set on SetAgentGoal")
	}

	h.SetWorldGoalOptions("New shared objective", true)
	if h.WorldGoal() != "New shared objective" || h.WorldGoalUpdatedAt().IsZero() {
		t.Fatalf("expected updated world goal and timestamp, got %q @ %v", h.WorldGoal(), h.WorldGoalUpdatedAt())
	}
	if h.Agents()[0].Goal != "" {
		t.Fatalf("expected personal goal cleared by SetWorldGoalOptions(..., true), got %q", h.Agents()[0].Goal)
	}
}

func TestHarnessMirrorsSoulFileAndExposesAgentSouls(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "world.json")
	prior := store.WorldSnapshot{
		World: core.WorldMeta{WorldID: "w-soul"},
		Agents: []store.SavedAgent{
			{
				State: core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice"},
				Memory: store.MemorySnapshot{
					Soul:             "Mood: eager to explore.",
					SoulUpdatedCycle: 4,
					SoulUpdatedAt:    time.Date(2026, 12, 31, 8, 0, 0, 0, time.UTC),
					SoulHistory: []store.SoulRevision{
						{Cycle: 1, Text: "Mood: brand new."},
					},
				},
			},
		},
	}
	if err := store.SaveState(statePath, prior); err != nil {
		t.Fatalf("SaveState: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.DataDir = dir
	cfg.SaveEverySeconds = 0
	cfg.Async.MinCycleIntervalMs = 50
	cfg.Agents = []config.AgentConfig{
		{Slot: "alice", Name: "Alice", Hostname: "alice", Model: "mock"},
	}
	rt := sandbox.NewFakeRuntime()
	h, err := New(Options{
		Config:     cfg,
		Runtime:    rt,
		EventStore: store.NewMemoryStore(),
		AgentFactory: func(_ core.AgentState, _ config.AgentConfig, _ string) (agent.Backend, agent.Consolidator, error) {
			return &scriptedBackend{}, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = h.Stop() }()

	souls := h.AgentSouls()
	if info := souls["alice"]; info.Text != "Mood: eager to explore." || info.UpdatedCycle != 4 || info.Revisions != 1 {
		t.Fatalf("unexpected AgentSouls: %+v", souls)
	}
	mdPath := filepath.Join(cfg.SoulsDir(), "alice.md")
	raw, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("expected mirrored soul file %s: %v", mdPath, err)
	}
	if !strings.Contains(string(raw), "# Alice — SOUL") || !strings.Contains(string(raw), "cycle 4") || !strings.Contains(string(raw), "Mood: eager to explore.") {
		t.Fatalf("unexpected soul markdown content:\n%s", raw)
	}

	// OnSoulChange overwrites the mirror atomically.
	h.writeSoulFile(core.AgentState{ID: "alice", Slot: "alice", Name: "Alice"}, "Mood: calm now.", 9, time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC))
	raw2, err := os.ReadFile(mdPath)
	if err != nil || !strings.Contains(string(raw2), "cycle 9") || !strings.Contains(string(raw2), "Mood: calm now.") {
		t.Fatalf("expected updated soul mirror, err=%v content=%s", err, raw2)
	}
}

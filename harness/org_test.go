package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ai-agent-world/agent"
	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/sandbox"
	"ai-agent-world/store"
)

type idleBackend struct{}

func (idleBackend) Decide(_ context.Context, _ agent.TurnContext) (agent.Decision, error) {
	return agent.Decision{Action: agent.Action{Kind: agent.ActionWait, Seconds: 60}}, nil
}

func newTestOrgHarness(t *testing.T, dir string, orgCfg config.OrgConfig) *Harness {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.DataDir = dir
	cfg.SaveEverySeconds = 0
	cfg.Async.MinCycleIntervalMs = 50
	cfg.Async.MinWakeIntervalMs = 20
	cfg.Org = orgCfg
	cfg.Agents = []config.AgentConfig{
		{Slot: "alice", Name: "Alice", Hostname: "alice", Model: "mock", Title: "CEO", Level: "exec", BudgetUSD: 0.10},
		{Slot: "bob", Name: "Bob", Hostname: "bob", Model: "mock", Title: "Data Lead", Level: "lead", BudgetUSD: 0.05},
		{Slot: "carol", Name: "Carol", Hostname: "carol", Model: "mock", Title: "Engineer", Level: "ic", BudgetUSD: 0.05},
		{Slot: "dave", Name: "Dave", Hostname: "dave", Model: "mock", Title: "QA", Level: "ic", BudgetUSD: 0.05},
	}
	h, err := New(Options{
		Config:     cfg,
		Runtime:    sandbox.NewFakeRuntime(),
		EventStore: store.NewMemoryStore(),
		AgentFactory: func(_ core.AgentState, _ config.AgentConfig, _ string) (agent.Backend, agent.Consolidator, error) {
			return idleBackend{}, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = h.Stop() })
	return h
}

func TestOrgTreasuryRolesPauseAndCoup(t *testing.T) {
	dir := t.TempDir()
	h := newTestOrgHarness(t, dir, config.OrgConfig{
		Enabled:     true,
		CompanyName: "Forge Labs",
		BossSlot:    "alice",
		TreasuryUSD: 0.50,
	})

	// Check initial org state & hub org.json mirror.
	org := h.OrgState()
	if !org.Enabled || org.CompanyName != "Forge Labs" || org.BossID != "alice" || org.TreasuryUSD != 0.50 {
		t.Fatalf("unexpected initial org: %+v", org)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "hub", "org.json"))
	if err != nil || !strings.Contains(string(raw), "Forge Labs") {
		t.Fatalf("expected hub org.json mirror, err=%v raw=%s", err, raw)
	}

	// Non-boss cannot allocate budget or set role.
	if _, err := h.ExecuteOrgAction("bob", agent.Action{SubAction: "allocate_budget", Target: "carol", AmountUSD: 0.05}); err == nil {
		t.Fatal("expected non-boss allocate_budget to fail")
	}
	if _, err := h.ExecuteOrgAction("bob", agent.Action{SubAction: "set_role", Target: "carol", Level: "senior"}); err == nil {
		t.Fatal("expected non-boss set_role to fail")
	}

	// Simulate bob exhausting budget and getting paused; boss allocation auto-resumes him.
	h.RecordAgentSpend("bob", 0.06)
	if !h.Gate().IsIndividuallyPaused("bob") {
		t.Fatal("expected bob to be paused when budget exhausted")
	}
	out, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "allocate_budget", Target: "@bob", AmountUSD: 0.20, Reason: "Finish dataset"})
	if err != nil || !strings.Contains(out, "Allocated $0.2000") {
		t.Fatalf("boss allocate_budget failed: out=%q err=%v", out, err)
	}
	if h.Gate().IsIndividuallyPaused("bob") {
		t.Fatal("expected bob to auto-resume after treasury allocation")
	}
	if got := h.OrgState().TreasuryUSD; got < 0.299 || got > 0.301 {
		t.Fatalf("expected treasury 0.30, got %v", got)
	}

	// Over-allocation fails and does not mutate treasury.
	if _, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "allocate_budget", Target: "carol", AmountUSD: 1.00}); err == nil {
		t.Fatal("expected over-allocation to fail")
	}
	if got := h.OrgState().TreasuryUSD; got < 0.299 || got > 0.301 {
		t.Fatalf("treasury mutated on failed allocation: %v", got)
	}

	// Promote carol and assign goal.
	if _, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "set_role", Target: "carol", Title: "Staff ML", Level: "lead", Goal: "Run LoRA sweep"}); err != nil {
		t.Fatalf("set_role failed: %v", err)
	}
	var carolGoal string
	for _, a := range h.Agents() {
		if a.ID == "carol" {
			carolGoal = a.Goal
		}
	}
	if carolGoal != "Run LoRA sweep" {
		t.Fatalf("expected carol goal updated, got %q", carolGoal)
	}

	// Boss cannot pause self, can pause and resume dave.
	if _, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "pause_agent", Target: "alice"}); err == nil {
		t.Fatal("expected self-pause to fail")
	}
	if _, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "pause_agent", Target: "dave", Reason: "PIP"}); err != nil {
		t.Fatalf("pause_agent failed: %v", err)
	}
	if !h.Gate().IsIndividuallyPaused("dave") {
		t.Fatal("expected dave paused")
	}
	if _, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "resume_agent", Target: "dave"}); err != nil {
		t.Fatalf("resume_agent failed: %v", err)
	}
	if h.Gate().IsIndividuallyPaused("dave") {
		t.Fatal("expected dave resumed")
	}

	// Board funds treasury.
	if _, err := h.AdminFundTreasury(0.25, nil, "Series A"); err != nil {
		t.Fatalf("AdminFundTreasury failed: %v", err)
	}
	if got := h.OrgState().TreasuryUSD; got < 0.549 || got > 0.551 {
		t.Fatalf("expected treasury 0.55 after funding, got %v", got)
	}

	// AdminConfigureOrg & AdminSetMemberRole.
	if _, err := h.AdminSetMemberRole("dave", "Senior QA", "senior"); err != nil {
		t.Fatalf("AdminSetMemberRole failed: %v", err)
	}
	if _, err := h.AdminConfigureOrg(true, "Forge AI", "alice"); err != nil {
		t.Fatalf("AdminConfigureOrg failed: %v", err)
	}

	// No-confidence vote: 3 non-bosses (bob, carol, dave); 2 votes for carol triggers coup.
	if _, err := h.ExecuteOrgAction("alice", agent.Action{SubAction: "vote_no_confidence", Target: "carol"}); err == nil {
		t.Fatal("expected boss no-confidence vote to fail")
	}
	out, err = h.ExecuteOrgAction("bob", agent.Action{SubAction: "vote_no_confidence", Target: "carol", Reason: "Hoarding budget"})
	if err != nil || !strings.Contains(out, "1/2 needed") {
		t.Fatalf("unexpected first vote result: out=%q err=%v", out, err)
	}
	out, err = h.ExecuteOrgAction("dave", agent.Action{SubAction: "vote_no_confidence", Target: "carol"})
	if err != nil || !strings.Contains(out, "PASSED") {
		t.Fatalf("expected coup to pass on 2/3 votes, out=%q err=%v", out, err)
	}
	if h.OrgState().BossID != "carol" {
		t.Fatalf("expected carol to be new boss, got %q", h.OrgState().BossID)
	}

	// New boss can transfer leadership to bob.
	if _, err := h.ExecuteOrgAction("carol", agent.Action{SubAction: "transfer_boss", Target: "bob"}); err != nil {
		t.Fatalf("transfer_boss failed: %v", err)
	}
	if h.OrgState().BossID != "bob" {
		t.Fatalf("expected bob as boss after transfer, got %q", h.OrgState().BossID)
	}

	// Verify status text & persistence in world.json.
	status := h.formatOrgStatus("bob")
	if !strings.Contains(status, "Forge AI") || !strings.Contains(status, "Bob (YOU)") {
		t.Fatalf("unexpected org status:\n%s", status)
	}
	if err := h.SaveState(); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	worldRaw, err := os.ReadFile(filepath.Join(dir, "world.json"))
	if err != nil {
		t.Fatalf("read world.json: %v", err)
	}
	var snap store.WorldSnapshot
	if err := json.Unmarshal(worldRaw, &snap); err != nil {
		t.Fatalf("unmarshal world.json: %v", err)
	}
	if snap.Org == nil || snap.Org.BossID != "bob" || snap.Org.CompanyName != "Forge AI" {
		t.Fatalf("org state did not persist cleanly: %+v", snap.Org)
	}
}

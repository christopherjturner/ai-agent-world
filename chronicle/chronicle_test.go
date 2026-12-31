package chronicle

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"

	"ai-agent-world/core"
)

type fakeChronClient struct {
	lastReq components.ChatRequest
}

func (f *fakeChronClient) Send(_ context.Context, req components.ChatRequest) (*components.ChatResult, error) {
	f.lastReq = req
	return &components.ChatResult{
		Model: "test/chron",
		Choices: []components.ChatChoice{
			{
				Message: components.ChatAssistantMessage{
					Content: optionalnullable.From(openrouter.Pointer(components.CreateChatAssistantMessageContentStr("Alice built a status API and Bob tested it."))),
				},
			},
		},
		Usage: &components.ChatUsage{
			PromptTokens:     50,
			CompletionTokens: 15,
			TotalTokens:      65,
			Cost:             optionalnullable.From(openrouter.Pointer(0.001)),
		},
	}, nil
}

func TestGenerateWritesPeriodAndMaster(t *testing.T) {
	dir := t.TempDir()
	var used float64
	fc := &fakeChronClient{}
	gen, err := New(Config{
		Client:    fc,
		Model:     "test/chron",
		OutputDir: dir,
		OnUsage:   func(r UsageRecord) { used += r.CostUSD },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gen.RecordEvent(core.Event{Time: time.Now().UTC(), Type: core.EventLLMUsage, Summary: "ignored"})
	gen.RecordEvent(core.Event{Time: time.Now().UTC(), Type: core.EventChatMessage, Summary: "Alice said hi"})
	if gen.BufferedCount() != 1 {
		t.Fatalf("expected 1 buffered event, got %d", gen.BufferedCount())
	}

	p, md, err := gen.Generate(context.Background(), 1, StateSummary{
		WorldGoal: "Build shared tools",
		Agents:    []core.AgentState{{ID: "alice", Name: "Alice", Hostname: "alice", Goal: "Build API"}},
		Souls:     map[core.AgentID]string{"alice": "Feeling quietly proud of the status API."},
		Hub: core.HubSnapshot{
			Services: []core.HubService{{Name: "svc"}},
			Files:    []core.HubFile{{Path: "docs/a.md"}},
			Tickets:  []core.HubTicket{{ID: 1, Title: "Ship v1"}},
		},
		Org: core.OrgState{
			Enabled:        true,
			CompanyName:    "Forge Labs",
			BossID:         "alice",
			TreasuryUSD:    0.40,
			TotalFundedUSD: 1.00,
			Members:        []core.OrgMember{{AgentID: "alice", Name: "Alice", Title: "CEO", Level: "exec", IsBoss: true, SpentUSD: 0.1, BudgetUSD: 0.5}},
		},
		Forge: core.ForgeState{
			Enabled:          true,
			BaseModel:        "Qwen/Qwen2.5-1.5B",
			ActiveCheckpoint: "v1",
			TrainCostUSD:     0.02,
			Checkpoints:      []core.ForgeCheckpoint{{ID: "base"}, {ID: "v1"}},
		},
	})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if len(fc.lastReq.Messages) < 2 || fc.lastReq.Messages[1].ChatUserMessage == nil || fc.lastReq.Messages[1].ChatUserMessage.Content.Str == nil {
		t.Fatal("expected user prompt to be captured")
	}
	gotPrompt := *fc.lastReq.Messages[1].ChatUserMessage.Content.Str
	if !strings.Contains(gotPrompt, "SOUL.md excerpts") || !strings.Contains(gotPrompt, "quietly proud") {
		t.Fatalf("expected chronicle prompt to include SOUL.md excerpt:\n%s", gotPrompt)
	}
	if !strings.Contains(gotPrompt, "Organization & Treasury (Forge Labs)") || !strings.Contains(gotPrompt, "1 services, 0 git repos, 1 files, 1 tickets") {
		t.Fatalf("expected chronicle prompt to include org and reworked hub summary:\n%s", gotPrompt)
	}
	if !strings.Contains(gotPrompt, "Model Forge: base=Qwen/Qwen2.5-1.5B, active=v1") {
		t.Fatalf("expected chronicle prompt to include Model Forge summary:\n%s", gotPrompt)
	}
	if !strings.HasSuffix(p, "period-01.md") || !strings.Contains(md, "Alice built a status API") {
		t.Fatalf("unexpected output: path=%q md=%q", p, md)
	}
	master, err := os.ReadFile(filepath.Join(dir, "chronicle.md"))
	if err != nil || !strings.Contains(string(master), "Period 1") {
		t.Fatalf("master chronicle missing content: err=%v", err)
	}
	if used <= 0 {
		t.Fatal("expected usage callback to be invoked")
	}
}

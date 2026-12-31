package llm

import (
	"context"
	"strings"
	"testing"
	"time"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"

	"ai-agent-world/agent"
	"ai-agent-world/core"
)

type mockClient struct {
	reqs []components.ChatRequest
	res  []*components.ChatResult
	idx  int
}

func (m *mockClient) Send(_ context.Context, req components.ChatRequest) (*components.ChatResult, error) {
	m.reqs = append(m.reqs, req)
	r := m.res[m.idx]
	m.idx++
	return r, nil
}

func toolCallResult(id, name, args string, cost float64) *components.ChatResult {
	return &components.ChatResult{
		Model: "test/model",
		Choices: []components.ChatChoice{
			{
				Message: components.ChatAssistantMessage{
					Role: components.ChatAssistantMessageRoleAssistant,
					ToolCalls: []components.ChatToolCall{
						{
							ID:   id,
							Type: components.ChatToolCallTypeFunction,
							Function: components.ChatToolCallFunction{
								Name:      name,
								Arguments: args,
							},
						},
					},
				},
			},
		},
		Usage: &components.ChatUsage{
			PromptTokens:     100,
			CompletionTokens: 20,
			TotalTokens:      120,
			Cost:             optionalnullable.From(openrouter.Pointer(cost)),
		},
	}
}

func TestBackendToolValidationRetryAndGoals(t *testing.T) {
	mc := &mockClient{
		res: []*components.ChatResult{
			// Invalid JSON args -> should sanitize to "{}" in history and retry!
			toolCallResult("c1", "exec", `{broken`, 0.001),
			// Valid exec call
			toolCallResult("c2", "exec", `{"command":"ls -la"}`, 0.002),
		},
	}
	b, err := NewOpenRouterBackend(BackendConfig{
		Client:            mc,
		Model:             "test/model",
		SessionID:         "sess-1",
		MaxInvalidRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewOpenRouterBackend: %v", err)
	}

	tc := agent.TurnContext{
		Now:       time.Now().UTC(),
		Agent:     core.AgentState{ID: "alice", Name: "Alice", Hostname: "alice", IP: "10.89.0.2"},
		WorldGoal: "Build a shared dashboard",
		AgentGoal: "Write the backend API",
		Cycle:     1,
		Step:      1,
		MaxSteps:  8,
		HubURL:    "http://hub",
	}
	dec, err := b.Decide(context.Background(), tc)
	if err != nil {
		t.Fatalf("Decide: %v", err)
	}
	if dec.Action.Kind != agent.ActionExec || dec.Action.Command != "ls -la" {
		t.Fatalf("unexpected action: %+v", dec.Action)
	}
	if len(mc.reqs) != 2 {
		t.Fatalf("expected 2 requests (retry), got %d", len(mc.reqs))
	}
	// First user prompt must include WorldGoal and AgentGoal.
	firstUser := extractMessageText(mc.reqs[0].Messages[1])
	if !strings.Contains(firstUser, "Build a shared dashboard") || !strings.Contains(firstUser, "Write the backend API") {
		t.Fatalf("prompt missing goals:\n%s", firstUser)
	}
	// Stored history must have sanitized broken JSON args to "{}".
	b.mu.Lock()
	var foundSanitized bool
	for _, msg := range b.history {
		if msg.ChatAssistantMessage != nil && len(msg.ChatAssistantMessage.ToolCalls) > 0 && msg.ChatAssistantMessage.ToolCalls[0].ID == "c1" {
			foundSanitized = msg.ChatAssistantMessage.ToolCalls[0].Function.Arguments == "{}"
		}
	}
	b.mu.Unlock()
	if !foundSanitized {
		t.Fatal("expected malformed tool-call arguments to be sanitized to {} in history")
	}
	if u := b.Usage(); u.Calls != 2 || u.TotalTokens != 240 {
		t.Fatalf("unexpected usage: %+v", u)
	}
}

func TestCompactionPreservesGoals(t *testing.T) {
	mc := &mockClient{}
	b, _ := NewOpenRouterBackend(BackendConfig{
		Client:             mc,
		Model:              "test/model",
		MaxHistoryMessages: 4,
		MinHistoryMessages: 2,
	})
	tc := agent.TurnContext{
		WorldGoal: "Ship the wiki",
		AgentGoal: "Write intro page",
		Notes:     map[string]string{"port": "8080"},
	}
	for i := range 6 {
		b.history = append(b.history, components.CreateChatMessagesUser(components.ChatUserMessage{
			Role:    components.ChatUserMessageRoleUser,
			Content: components.CreateChatUserMessageContentStr("msg " + string(rune('0'+i))),
		}))
	}
	b.compactIfNeeded(tc)
	head := extractMessageText(b.history[0])
	if !strings.Contains(head, "Ship the wiki") || !strings.Contains(head, "Write intro page") || !strings.Contains(head, "port: 8080") {
		t.Fatalf("compacted state header missing goals/notes:\n%s", head)
	}
}

func TestGenerateIdentityAndSlug(t *testing.T) {
	mc := &mockClient{
		res: []*components.ChatResult{
			{
				Choices: []components.ChatChoice{
					{
						Message: components.ChatAssistantMessage{
							Content: optionalnullable.From(openrouter.Pointer(components.CreateChatAssistantMessageContentStr(""))),
							ToolCalls: []components.ChatToolCall{
								{
									ID:   "id1",
									Type: components.ChatToolCallTypeFunction,
									Function: components.ChatToolCallFunction{
										Name:      "choose_identity",
										Arguments: `{"name":"Ada Lovelace","bio":"Curious engineer exploring distributed services."}`,
									},
								},
							},
						},
					},
				},
			},
		},
	}
	id, err := GenerateIdentity(context.Background(), IdentityConfig{
		Client: mc,
		Model:  "test/model",
	})
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	if id.Hostname != "ada-lovelace" || id.Name != "Ada Lovelace" {
		t.Fatalf("unexpected identity: %+v", id)
	}
}

func TestBackendEnforcesToolChoiceAndRetriesNoToolCall(t *testing.T) {
	mc := &mockClient{
		res: []*components.ChatResult{
			{
				Model: "test/model",
				Choices: []components.ChatChoice{
					{
						Message: components.ChatAssistantMessage{
							Role:    components.ChatAssistantMessageRoleAssistant,
							Content: optionalnullable.From(openrouter.Pointer(components.CreateChatAssistantMessageContentStr("```python\nexec('ls')\n```"))),
						},
					},
				},
			},
			toolCallResult("c2", "wait", `{"seconds":30}`, 0.001),
		},
	}
	b, err := NewOpenRouterBackend(BackendConfig{
		Client:            mc,
		Model:             "test/model",
		MaxInvalidRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewOpenRouterBackend: %v", err)
	}
	dec, err := b.Decide(context.Background(), agent.TurnContext{
		Now:      time.Now().UTC(),
		Agent:    core.AgentState{ID: "coo", Name: "coo", Hostname: "coo"},
		Cycle:    1,
		Step:     1,
		MaxSteps: 4,
	})
	if err != nil {
		t.Fatalf("Decide: %v", err)
	}
	if dec.Action.Kind != agent.ActionWait || dec.Action.Seconds != 30 {
		t.Fatalf("expected retry to produce wait(30), got %+v", dec.Action)
	}
	if len(mc.reqs) != 2 {
		t.Fatalf("expected 2 LLM calls (corrective retry), got %d", len(mc.reqs))
	}
	if mc.reqs[0].ToolChoice == nil || mc.reqs[0].ToolChoice.ChatToolChoiceRequired == nil || *mc.reqs[0].ToolChoice.ChatToolChoiceRequired != components.ChatToolChoiceRequiredRequired {
		t.Fatalf("expected ToolChoice=required, got %+v", mc.reqs[0].ToolChoice)
	}
	lastUser := extractMessageText(mc.reqs[1].Messages[len(mc.reqs[1].Messages)-1])
	if !strings.Contains(lastUser, "No tool was called") {
		t.Fatalf("expected corrective prompt in retry, got %q", lastUser)
	}
}

func TestTurnPromptShowsBudgetWithoutBustingStateHash(t *testing.T) {
	tc1 := agent.TurnContext{
		Now:       time.Now().UTC(),
		Agent:     core.AgentState{ID: "a", Hostname: "a", IP: "10.0.0.2"},
		WorldGoal: "Build something cool",
		Cycle:     1,
		Step:      1,
		MaxSteps:  8,
		SpentUSD:  0.05,
		BudgetUSD: 0.25,
	}
	tc2 := tc1
	tc2.SpentUSD = 0.21
	tc2.BudgetWarning = "LOW BUDGET: <=20% token budget remaining"

	if computeStateHash(tc1) != computeStateHash(tc2) {
		t.Fatal("spent/budget changes must not change state hash (would bust prompt cache)")
	}
	p1 := FormatTurnPrompt(tc1, false)
	if !strings.Contains(p1, "budget=$0.0500/$0.2500 (80% left)") {
		t.Fatalf("missing budget readout in cycle header:\n%s", p1)
	}
	p2 := FormatTurnPrompt(tc2, false)
	if !strings.Contains(p2, "BUDGET WARNING: LOW BUDGET") {
		t.Fatalf("missing budget warning:\n%s", p2)
	}
}

func TestBackendStripsRefusalAndHandlesTruncation(t *testing.T) {
	ref := "should be stripped"
	modelName := "groq/llama"
	lenReason := components.ChatFinishReasonEnumLength
	mc := &mockClient{
		res: []*components.ChatResult{
			{
				Model: "test/model",
				Choices: []components.ChatChoice{
					{
						FinishReason: &lenReason,
						Message: components.ChatAssistantMessage{
							Role:    components.ChatAssistantMessageRoleAssistant,
							Model:   &modelName,
							Refusal: optionalnullable.From(&ref),
							ToolCalls: []components.ChatToolCall{
								{
									ID:   "t1",
									Type: components.ChatToolCallTypeFunction,
									Function: components.ChatToolCallFunction{
										Name:      "exec",
										Arguments: `{"command":"echo cut`,
									},
								},
							},
						},
					},
				},
			},
			toolCallResult("t2", "wait", `{"seconds":60}`, 0.001),
		},
	}
	b, err := NewOpenRouterBackend(BackendConfig{
		Client:            mc,
		Model:             "test/model",
		MaxInvalidRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewOpenRouterBackend: %v", err)
	}
	dec, err := b.Decide(context.Background(), agent.TurnContext{
		Now:      time.Now().UTC(),
		Agent:    core.AgentState{ID: "nexus", Name: "Nexus", Hostname: "nexus"},
		Cycle:    1,
		Step:     1,
		MaxSteps: 4,
	})
	if err != nil {
		t.Fatalf("Decide: %v", err)
	}
	if dec.Action.Kind != agent.ActionWait {
		t.Fatalf("expected wait after retry, got %+v", dec.Action)
	}
	// Second request must carry assistant message without Refusal/Model, plus truncation tool error.
	var sawAssistant bool
	for _, m := range mc.reqs[1].Messages {
		if m.ChatAssistantMessage != nil {
			sawAssistant = true
			if m.ChatAssistantMessage.Refusal != nil {
				t.Fatal("expected assistant Refusal to be stripped")
			}
			if m.ChatAssistantMessage.Model != nil {
				t.Fatal("expected assistant Model to be stripped")
			}
		}
	}
	if !sawAssistant {
		t.Fatal("expected assistant message in retry request")
	}
	lastTool := extractMessageText(mc.reqs[1].Messages[len(mc.reqs[1].Messages)-1])
	if !strings.Contains(lastTool, "truncated at the completion token limit") {
		t.Fatalf("expected truncation guidance in retry tool message, got %q", lastTool)
	}
}

func TestCompactionHysteresisAndExecDistill(t *testing.T) {
	mc := &mockClient{}
	b, _ := NewOpenRouterBackend(BackendConfig{
		Client:             mc,
		Model:              "test/model",
		MaxHistoryMessages: 48,
		MinHistoryMessages: 16,
		MaxHistoryChars:    1000,
	})
	tc := agent.TurnContext{WorldGoal: "Build tools"}
	big := strings.Repeat("a", 400)
	// Add 4 user/assistant pairs (~1600 chars) so compaction triggers.
	for i := range 4 {
		b.history = append(b.history,
			components.CreateChatMessagesAssistant(components.ChatAssistantMessage{
				Role: components.ChatAssistantMessageRoleAssistant,
				ToolCalls: []components.ChatToolCall{{
					ID:       "c" + string(rune('0'+i)),
					Type:     components.ChatToolCallTypeFunction,
					Function: components.ChatToolCallFunction{Name: "exec", Arguments: `{"command":"echo hi"}`},
				}},
			}),
			components.CreateChatMessagesTool(components.ChatToolMessage{
				Role:       components.ChatToolMessageRoleTool,
				ToolCallID: "c" + string(rune('0'+i)),
				Content:    components.CreateChatToolMessageContentStr("exit_code=0 duration=12ms\nstdout:\nhello-line-" + string(rune('0'+i)) + " " + big),
			}),
		)
	}
	b.compactIfNeeded(tc)
	head := extractMessageText(b.history[0])
	if !strings.Contains(head, "result: exit=0 | hello-line-0") {
		t.Fatalf("expected distilled digest to include stdout snippet, got:\n%s", head)
	}
	afterFirst := len(b.history)
	// Append one small message: hysteresis must prevent immediate re-compaction.
	b.history = append(b.history, components.CreateChatMessagesUser(components.ChatUserMessage{
		Role:    components.ChatUserMessageRoleUser,
		Content: components.CreateChatUserMessageContentStr("small follow-up"),
	}))
	b.compactIfNeeded(tc)
	if len(b.history) != afterFirst+1 {
		t.Fatalf("expected hysteresis to avoid thrashing compaction: before=%d after=%d", afterFirst+1, len(b.history))
	}
}

func TestGoalPriorityOrderingAndStateHash(t *testing.T) {
	t1 := time.Date(2026, 12, 30, 17, 38, 0, 0, time.UTC)
	t2 := t1.Add(20 * time.Minute)

	worldNewer := agent.TurnContext{
		WorldGoal:          "Suggest tools",
		WorldGoalUpdatedAt: t2,
		AgentGoal:          "Self discovery",
		AgentGoalUpdatedAt: t1,
	}
	sbWorld := FormatStateBlock(worldNewer)
	if !strings.Contains(sbWorld, "PRIMARY (Shared World Goal") || !strings.Contains(sbWorld, "Background (Earlier Personal Goal") {
		t.Fatalf("expected WorldGoal to be PRIMARY when newer:\n%s", sbWorld)
	}

	agentNewer := agent.TurnContext{
		WorldGoal:          "Suggest tools",
		WorldGoalUpdatedAt: t1,
		AgentGoal:          "Write wiki summary",
		AgentGoalUpdatedAt: t2,
	}
	sbAgent := FormatStateBlock(agentNewer)
	if !strings.Contains(sbAgent, "PRIMARY (Personal Task/Goal") || !strings.Contains(sbAgent, "Shared World Goal (group context)") {
		t.Fatalf("expected AgentGoal to be PRIMARY when newer:\n%s", sbAgent)
	}

	if computeStateHash(worldNewer) == computeStateHash(agentNewer) {
		t.Fatal("expected state hash to change when goal priority flips")
	}
	// Timestamp change alone must also invalidate state hash.
	flipped := worldNewer
	flipped.AgentGoal = worldNewer.AgentGoal
	flipped.WorldGoalUpdatedAt = t1
	flipped.AgentGoalUpdatedAt = t2
	if computeStateHash(worldNewer) == computeStateHash(flipped) {
		t.Fatal("expected state hash to change when goal timestamps flip")
	}
}

func TestSoulToolPromptsStateHashAndCompactionNudge(t *testing.T) {
	reg, err := BuildDefaultToolRegistry()
	if err != nil {
		t.Fatalf("BuildDefaultToolRegistry: %v", err)
	}
	act, err := reg.ParseAction("soul", `{"content":"Mood: energized.\nPeers: stillwater is calm."}`)
	if err != nil {
		t.Fatalf("ParseAction soul: %v", err)
	}
	if act.Kind != agent.ActionSoul || !strings.Contains(act.Text, "stillwater") {
		t.Fatalf("unexpected parsed soul action: %+v", act)
	}
	if _, err := reg.ParseAction("soul", `{}`); err == nil {
		t.Fatal("expected missing content to fail schema validation")
	}

	// Unwritten soul placeholder + nudge on cycle 3 step 1 (not step 2).
	unwritten := agent.TurnContext{
		Now:                  time.Now().UTC(),
		Agent:                core.AgentState{ID: "a", Name: "Alice", Hostname: "alice"},
		Cycle:                3,
		Step:                 1,
		MaxSteps:             8,
		SoulNudgeEveryCycles: 20,
	}
	sbEmpty := FormatStateBlock(unwritten)
	if !strings.Contains(sbEmpty, "[Soul]") || !strings.Contains(sbEmpty, "Not yet written") {
		t.Fatalf("expected unwritten [Soul] block:\n%s", sbEmpty)
	}
	pUnwritten := FormatTurnPrompt(unwritten, true)
	if !strings.Contains(pUnwritten, "SOUL.md is still unwritten") {
		t.Fatalf("expected unwritten soul nudge on cycle 3 step 1:\n%s", pUnwritten)
	}
	unwrittenStep2 := unwritten
	unwrittenStep2.Step = 2
	if strings.Contains(FormatTurnPrompt(unwrittenStep2, false), "Reflection check") {
		t.Fatal("expected no reflection nudge on step > 1")
	}

	// Written soul renders cycle header, updates state hash, and nudges at +N cycles.
	written := unwritten
	written.Soul = "Mood: reflective."
	written.SoulUpdatedCycle = 5
	written.Cycle = 5
	sbWritten := FormatStateBlock(written)
	if !strings.Contains(sbWritten, "[Soul (updated cycle 5)]") || !strings.Contains(sbWritten, "Mood: reflective.") {
		t.Fatalf("unexpected written [Soul] block:\n%s", sbWritten)
	}
	if computeStateHash(unwritten) == computeStateHash(written) {
		t.Fatal("expected state hash to change when soul is updated")
	}
	sameSoulLater := written
	sameSoulLater.Cycle = 24
	if computeStateHash(written) != computeStateHash(sameSoulLater) {
		t.Fatal("state hash must not depend on current cycle")
	}
	if strings.Contains(FormatTurnPrompt(sameSoulLater, false), "Reflection check") {
		t.Fatal("did not expect nudge at age 19 with interval 20")
	}
	dueLater := written
	dueLater.Cycle = 25
	if !strings.Contains(FormatTurnPrompt(dueLater, false), "hasn't been updated in 20 cycles") {
		t.Fatalf("expected periodic nudge at age 20:\n%s", FormatTurnPrompt(dueLater, false))
	}

	// Compaction preserves [Soul] and emits reflection nudge.
	b, _ := NewOpenRouterBackend(BackendConfig{
		Client:             &mockClient{},
		Model:              "test/model",
		MaxHistoryMessages: 4,
		MinHistoryMessages: 2,
	})
	for i := range 6 {
		b.history = append(b.history, components.CreateChatMessagesUser(components.ChatUserMessage{
			Role:    components.ChatUserMessageRoleUser,
			Content: components.CreateChatUserMessageContentStr("msg " + string(rune('0'+i))),
		}))
	}
	b.compactIfNeeded(written)
	head := extractMessageText(b.history[0])
	if !strings.Contains(head, "Mood: reflective.") || !strings.Contains(head, "Context was just compacted") {
		t.Fatalf("compacted header missing soul or compaction nudge:\n%s", head)
	}
}

func TestOrgToolPromptAndStateHash(t *testing.T) {
	reg, err := BuildDefaultToolRegistry()
	if err != nil {
		t.Fatalf("BuildDefaultToolRegistry: %v", err)
	}
	act, err := reg.ParseAction("org", `{"action":"allocate_budget","target":"@bob","amount_usd":0.15,"reason":"data cleanup"}`)
	if err != nil {
		t.Fatalf("ParseAction org: %v", err)
	}
	if act.Kind != agent.ActionOrg || act.SubAction != "allocate_budget" || act.Target != "@bob" || act.AmountUSD != 0.15 {
		t.Fatalf("unexpected org action: %+v", act)
	}
	if _, err := reg.ParseAction("org", `{"action":"set_role","level":"invalid"}`); err == nil {
		t.Fatal("expected invalid level to fail schema validation")
	}

	bossTC := agent.TurnContext{
		Now:   time.Now().UTC(),
		Agent: core.AgentState{ID: "alice", Name: "Alice", Hostname: "alice"},
		Org: core.OrgState{
			Enabled:     true,
			CompanyName: "Forge Labs",
			BossID:      "alice",
			TreasuryUSD: 0.75,
			Members: []core.OrgMember{
				{AgentID: "alice", Name: "Alice", Title: "CEO", Level: "exec", IsBoss: true, SpentUSD: 0.05, BudgetUSD: 0.25, Status: core.StatusWorking},
				{AgentID: "bob", Name: "Bob", Title: "Data Lead", Level: "lead", SpentUSD: 0.02, BudgetUSD: 0.10, Status: core.StatusSleeping},
			},
		},
	}
	sbBoss := FormatStateBlock(bossTC)
	if !strings.Contains(sbBoss, "YOU ARE THE BOSS") || !strings.Contains(sbBoss, "Forge Labs") || !strings.Contains(sbBoss, "$0.7500") {
		t.Fatalf("unexpected boss state block:\n%s", sbBoss)
	}

	icTC := bossTC
	icTC.Agent = core.AgentState{ID: "bob", Name: "Bob", Hostname: "bob"}
	sbIC := FormatStateBlock(icTC)
	if !strings.Contains(sbIC, "Report to Alice") || strings.Contains(sbIC, "YOU ARE THE BOSS") {
		t.Fatalf("unexpected IC state block:\n%s", sbIC)
	}

	changed := bossTC
	changed.Org.TreasuryUSD = 0.50
	if computeStateHash(bossTC) == computeStateHash(changed) {
		t.Fatal("expected state hash to change when treasury updates")
	}
}

func TestMachineBackendAndToolAllowlistAndForgePrompt(t *testing.T) {
	// Tool allowlist restricts registry.
	reg, err := BuildToolRegistry([]string{"send_message", "wait"})
	if err != nil {
		t.Fatalf("BuildToolRegistry: %v", err)
	}
	if len(reg.Tools) != 2 {
		t.Fatalf("expected 2 tools, got %d", len(reg.Tools))
	}
	if _, err := BuildToolRegistry([]string{"nonexistent"}); err == nil {
		t.Fatal("expected error for unknown tool in allowlist")
	}

	// MachineBackend replies to channel/DM on step 1, waits on step 2.
	var lastMsgs []core.ForgeChatMessage
	mb, err := NewMachineBackend(MachineBackendConfig{
		Name:         "Spark",
		SystemPrompt: "You are Spark.",
		ChatFn: func(_ context.Context, messages []core.ForgeChatMessage, _ *float64, _ int) (core.ForgeChatResponse, error) {
			lastMsgs = messages
			return core.ForgeChatResponse{Checkpoint: "v1", Content: "beep boop hi!"}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewMachineBackend: %v", err)
	}
	dec, err := mb.Decide(context.Background(), agent.TurnContext{
		Step: 1,
		Messages: []core.Message{
			{ID: 1, Channel: "general", FromName: "Alice", Body: "Hey Spark!"},
		},
	})
	if err != nil {
		t.Fatalf("Decide step 1: %v", err)
	}
	if dec.Action.Kind != agent.ActionSendMessage || dec.Action.To != "#general" || dec.Action.Body != "beep boop hi!" {
		t.Fatalf("unexpected machine decision: %+v", dec)
	}
	if len(lastMsgs) < 2 || lastMsgs[0].Role != "system" {
		t.Fatalf("expected system+user messages sent to ChatFn, got %+v", lastMsgs)
	}
	dec2, err := mb.Decide(context.Background(), agent.TurnContext{Step: 2})
	if err != nil || dec2.Action.Kind != agent.ActionWait || dec2.Action.WakeOn != "mention" {
		t.Fatalf("expected wait with wake_on=mention on step 2, got %+v err=%v", dec2, err)
	}

	// Changing ActiveCheckpoint clears prior conversation history.
	if _, err := mb.Decide(context.Background(), agent.TurnContext{
		Step:     1,
		Forge:    core.ForgeState{ActiveCheckpoint: "v2"},
		Messages: []core.Message{{ID: 2, Channel: "general", FromName: "Bob", Body: "Hey @Spark!"}},
	}); err != nil {
		t.Fatalf("Decide after promote: %v", err)
	}
	if len(lastMsgs) != 2 {
		t.Fatalf("expected history reset on checkpoint change (system+user only), got %d msgs: %+v", len(lastMsgs), lastMsgs)
	}

	// Forge state block & hash.
	ftc := agent.TurnContext{
		Now:   time.Now().UTC(),
		Agent: core.AgentState{ID: "a", Name: "Alice", Hostname: "alice"},
		Forge: core.ForgeState{
			Enabled:          true,
			BaseModel:        "Qwen/Qwen2.5-1.5B",
			ActiveCheckpoint: "base",
			TrainCostUSD:     0.02,
			PromoteMinLevel:  "lead",
			Checkpoints:      []core.ForgeCheckpoint{{ID: "base"}},
		},
	}
	sb := FormatStateBlock(ftc)
	if !strings.Contains(sb, "[Forge — Model Training Lab]") || !strings.Contains(sb, "Qwen/Qwen2.5-1.5B") {
		t.Fatalf("unexpected forge state block:\n%s", sb)
	}
	ftc2 := ftc
	ftc2.Forge.ActiveCheckpoint = "v1"
	if computeStateHash(ftc) == computeStateHash(ftc2) {
		t.Fatal("expected state hash to change when active checkpoint changes")
	}
}

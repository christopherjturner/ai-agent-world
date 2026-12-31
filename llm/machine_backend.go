package llm

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"ai-agent-world/agent"
	"ai-agent-world/core"
)

// MachineChatFn runs chat completion against the Forge active checkpoint.
type MachineChatFn func(ctx context.Context, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error)

// MachineBackendConfig configures the chat-native local small-model backend.
type MachineBackendConfig struct {
	ChatFn       MachineChatFn
	Name         string
	SystemPrompt string
	Temperature  *float64
	MaxTokens    int
	MaxHistory   int
	OnUsage      func(UsageRecord)
}

// MachineBackend implements agent.Backend for a small fine-tuned model (e.g. 1.5B)
// without requiring brittle JSON function-calling tool schemas.
type MachineBackend struct {
	cfg MachineBackendConfig

	mu      sync.Mutex
	history []core.ForgeChatMessage
}

// NewMachineBackend creates a MachineBackend backed by Forge ChatFn.
func NewMachineBackend(cfg MachineBackendConfig) (*MachineBackend, error) {
	if cfg.ChatFn == nil {
		return nil, fmt.Errorf("MachineBackendConfig.ChatFn is required")
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 200
	}
	if cfg.MaxHistory <= 0 {
		cfg.MaxHistory = 16
	}
	return &MachineBackend{cfg: cfg}, nil
}

// Decide turns unread chat messages or directives into a direct reply on the active checkpoint.
func (m *MachineBackend) Decide(ctx context.Context, tc agent.TurnContext) (agent.Decision, error) {
	// Strictly one reply per wake cycle.
	if tc.Step > 1 {
		return agent.Decision{Action: agent.Action{Kind: agent.ActionWait, Seconds: 120, WakeOn: "any"}}, nil
	}
	if len(tc.Messages) == 0 && len(tc.Directives) == 0 {
		return agent.Decision{Action: agent.Action{Kind: agent.ActionWait, Seconds: 300, WakeOn: "any"}}, nil
	}

	target := "#general"
	var incoming []string
	for _, d := range tc.Directives {
		d = strings.TrimSpace(d)
		if d != "" {
			incoming = append(incoming, "[system notice] "+d)
		}
	}
	for _, msg := range tc.Messages {
		if msg.Channel != "" {
			target = "#" + msg.Channel
			incoming = append(incoming, fmt.Sprintf("%s in #%s: %s", msg.FromName, msg.Channel, msg.Body))
		} else {
			target = "@" + msg.FromName
			incoming = append(incoming, fmt.Sprintf("%s (DM): %s", msg.FromName, msg.Body))
		}
	}
	userTurn := strings.Join(incoming, "\n")

	m.mu.Lock()
	var msgs []core.ForgeChatMessage
	if sp := strings.TrimSpace(m.cfg.SystemPrompt); sp != "" {
		msgs = append(msgs, core.ForgeChatMessage{Role: "system", Content: sp})
	}
	msgs = append(msgs, m.history...)
	msgs = append(msgs, core.ForgeChatMessage{Role: "user", Content: userTurn})
	m.mu.Unlock()

	res, err := m.cfg.ChatFn(ctx, msgs, m.cfg.Temperature, m.cfg.MaxTokens)
	if err != nil {
		return agent.Decision{}, err
	}
	if m.cfg.OnUsage != nil {
		m.cfg.OnUsage(UsageRecord{
			Cycle:            tc.Cycle,
			Model:            "forge:" + res.Checkpoint,
			PromptTokens:     res.PromptTokens,
			CompletionTokens: res.CompletionTokens,
			TotalTokens:      res.PromptTokens + res.CompletionTokens,
			CostUSD:          0,
		})
	}

	reply := strings.TrimSpace(res.Content)
	if reply == "" {
		return agent.Decision{
			Thought: fmt.Sprintf("[checkpoint=%s] (empty output)", res.Checkpoint),
			Action:  agent.Action{Kind: agent.ActionWait, Seconds: 120, WakeOn: "any"},
		}, nil
	}

	m.mu.Lock()
	m.history = append(m.history,
		core.ForgeChatMessage{Role: "user", Content: userTurn},
		core.ForgeChatMessage{Role: "assistant", Content: reply},
	)
	if len(m.history) > m.cfg.MaxHistory {
		m.history = append([]core.ForgeChatMessage(nil), m.history[len(m.history)-m.cfg.MaxHistory:]...)
	}
	m.mu.Unlock()

	return agent.Decision{
		Thought: fmt.Sprintf("[checkpoint=%s]", res.Checkpoint),
		Action: agent.Action{
			Kind: agent.ActionSendMessage,
			To:   target,
			Body: reply,
		},
	}, nil
}

package llm

import (
	"context"
	"fmt"
	"strings"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"

	"ai-agent-world/agent"
)

// MemoryConsolidator summarizes fading agent memories using a lightweight LLM model.
type MemoryConsolidator struct {
	client  ChatClient
	model   string
	maxTok  int64
	onUsage func(UsageRecord)
}

// NewMemoryConsolidator returns an agent.Consolidator backed by OpenRouter.
func NewMemoryConsolidator(client ChatClient, model string, onUsage func(UsageRecord)) *MemoryConsolidator {
	return &MemoryConsolidator{
		client:  client,
		model:   strings.TrimSpace(model),
		maxTok:  1024,
		onUsage: onUsage,
	}
}

func (c *MemoryConsolidator) Consolidate(ctx context.Context, in agent.ConsolidationInput) (string, error) {
	if c.client == nil || c.model == "" {
		return "", fmt.Errorf("consolidator client/model missing")
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Agent: %s\n", in.AgentName)
	if strings.TrimSpace(in.CurrentMemory) != "" {
		fmt.Fprintf(&b, "\nExisting long-term memory:\n%s\n", in.CurrentMemory)
	}
	if len(in.FadingJournals) > 0 {
		b.WriteString("\nOlder journal entries to fold in:\n")
		for _, j := range in.FadingJournals {
			fmt.Fprintf(&b, "- [cycle %d] %s\n", j.Cycle, j.Text)
		}
	}
	if len(in.FadingNotes) > 0 {
		b.WriteString("\nOlder notes to fold in:\n")
		for _, n := range in.FadingNotes {
			fmt.Fprintf(&b, "- %s: %s\n", n.Key, n.Value)
		}
	}

	req := components.ChatRequest{
		Model: openrouter.Pointer(c.model),
		Messages: []components.ChatMessages{
			components.CreateChatMessagesSystem(components.ChatSystemMessage{
				Role:    components.ChatSystemMessageRoleSystem,
				Content: components.CreateChatSystemMessageContentStr("Compress the agent's long-term memory and fading entries into concise factual bullet points (<= 300 words). Preserve built services, peer names/hostnames, ports, repo names, and open tasks."),
			}),
			components.CreateChatMessagesUser(components.ChatUserMessage{
				Role:    components.ChatUserMessageRoleUser,
				Content: components.CreateChatUserMessageContentStr(b.String()),
			}),
		},
		MaxCompletionTokens: optionalnullable.From(openrouter.Pointer(c.maxTok)),
	}
	res, err := c.client.Send(ctx, req)
	if res != nil && res.Usage != nil && c.onUsage != nil {
		c.onUsage(extractUsageRecord(0, c.model, res))
	}
	if err != nil {
		return "", err
	}
	if res == nil || len(res.Choices) == 0 {
		return "", fmt.Errorf("empty consolidation response")
	}
	txt := extractMessageText(components.CreateChatMessagesAssistant(res.Choices[0].Message))
	return strings.TrimSpace(txt), nil
}

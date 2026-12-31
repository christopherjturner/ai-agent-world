package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"

	"ai-agent-world/agent"
)

// BackendConfig configures OpenRouterBackend.
type BackendConfig struct {
	Client              ChatClient
	Model               string
	SystemPrompt        string
	SessionID           string
	Tools               []string
	ReasoningEffort     string
	Temperature         *float64
	MaxCompletionTokens *int64
	MaxHistoryMessages  int
	MinHistoryMessages  int
	MaxHistoryChars     int
	MaxInvalidRetries   int
	EnablePromptCaching *bool
	OnUsage             func(UsageRecord)
}

// OpenRouterBackend implements agent.Backend using OpenRouter tool calling,
// prompt caching, epoch compaction, and reasoning/provider safeguards.
type OpenRouterBackend struct {
	cfg       BackendConfig
	tools     *ToolRegistry
	sysMsg    components.ChatMessages
	effort    *components.ChatRequestReasoningEffort
	highWater int
	lowWater  int
	maxChars  int
	maxRetry  int
	maxTok    int64
	caching   bool

	mu                sync.Mutex
	history           []components.ChatMessages
	digestBullets     []string
	lastStateHash     string
	lastCompactChars  int
	pendingToolCallID string
	callSeq           int64

	usageMu sync.Mutex
	usage   UsageStats
}

// NewOpenRouterBackend constructs a race-safe OpenRouterBackend.
func NewOpenRouterBackend(cfg BackendConfig) (*OpenRouterBackend, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("ChatClient is required")
	}
	if strings.TrimSpace(cfg.Model) == "" {
		return nil, fmt.Errorf("model is required")
	}
	effort, err := parseReasoningEffort(cfg.ReasoningEffort)
	if err != nil {
		return nil, err
	}
	reg, err := BuildToolRegistry(cfg.Tools)
	if err != nil {
		return nil, err
	}

	highWater := cfg.MaxHistoryMessages
	if highWater <= 0 {
		highWater = 48
	}
	lowWater := cfg.MinHistoryMessages
	if lowWater <= 0 {
		lowWater = 16
	}
	if lowWater >= highWater {
		lowWater = max(2, highWater/2)
	}
	maxChars := cfg.MaxHistoryChars
	if maxChars <= 0 {
		maxChars = 48000
	}
	maxRetry := cfg.MaxInvalidRetries
	if maxRetry <= 0 {
		maxRetry = 2
	}
	maxTok := int64(8192)
	if cfg.MaxCompletionTokens != nil && *cfg.MaxCompletionTokens > 0 {
		maxTok = *cfg.MaxCompletionTokens
	}
	caching := true
	if cfg.EnablePromptCaching != nil {
		caching = *cfg.EnablePromptCaching
	}

	return &OpenRouterBackend{
		cfg:       cfg,
		tools:     reg,
		effort:    effort,
		highWater: highWater,
		lowWater:  lowWater,
		maxChars:  maxChars,
		maxRetry:  maxRetry,
		maxTok:    maxTok,
		caching:   caching,
		sysMsg: components.CreateChatMessagesSystem(components.ChatSystemMessage{
			Role:    components.ChatSystemMessageRoleSystem,
			Content: components.CreateChatSystemMessageContentStr(strings.TrimSpace(cfg.SystemPrompt)),
		}),
	}, nil
}

// Usage returns a copy of accumulated token/cost stats.
func (b *OpenRouterBackend) Usage() UsageStats {
	b.usageMu.Lock()
	defer b.usageMu.Unlock()
	return b.usage
}

// Decide advances the conversation by one step and returns the agent's next tool action.
func (b *OpenRouterBackend) Decide(ctx context.Context, tc agent.TurnContext) (agent.Decision, error) {
	b.mu.Lock()
	if b.sysMsg.ChatSystemMessage != nil && b.sysMsg.ChatSystemMessage.Content.Str != nil && *b.sysMsg.ChatSystemMessage.Content.Str == "" {
		b.sysMsg = components.CreateChatMessagesSystem(components.ChatSystemMessage{
			Role:    components.ChatSystemMessageRoleSystem,
			Content: components.CreateChatSystemMessageContentStr(DefaultSystemPrompt(tc.Agent, tc.HubURL)),
		})
	}

	savedLen := len(b.history)
	savedPending := b.pendingToolCallID
	savedHash := b.lastStateHash

	stateHash := computeStateHash(tc)
	includeState := savedLen == 0 || stateHash != b.lastStateHash

	if b.pendingToolCallID != "" {
		var toolBody strings.Builder
		toolBody.WriteString(FormatFeedback(tc.LastFeedback))
		if len(tc.Directives) > 0 || len(tc.Messages) > 0 || includeState {
			toolBody.WriteString("\n\n")
			toolBody.WriteString(FormatTurnPrompt(tc, includeState))
		}
		b.history = append(b.history, components.CreateChatMessagesTool(components.ChatToolMessage{
			Role:       components.ChatToolMessageRoleTool,
			ToolCallID: b.pendingToolCallID,
			Content:    components.CreateChatToolMessageContentStr(toolBody.String()),
		}))
		b.pendingToolCallID = ""
	} else {
		b.history = append(b.history, components.CreateChatMessagesUser(components.ChatUserMessage{
			Role:    components.ChatUserMessageRoleUser,
			Content: components.CreateChatUserMessageContentStr(FormatTurnPrompt(tc, includeState)),
		}))
	}
	b.lastStateHash = stateHash
	b.compactIfNeeded(tc)

	rollback := func() {
		b.history = b.history[:min(savedLen, len(b.history))]
		b.pendingToolCallID = savedPending
		b.lastStateHash = savedHash
	}

	var thoughts []string
	for attempt := 0; attempt <= b.maxRetry; attempt++ {
		msgs := make([]components.ChatMessages, 0, len(b.history)+1)
		msgs = append(msgs, b.sysMsg)
		msgs = append(msgs, b.history...)

		req := components.ChatRequest{
			Model:               openrouter.Pointer(b.cfg.Model),
			Messages:            msgs,
			Tools:               b.tools.WithCacheControl(b.caching),
			ToolChoice:          openrouter.Pointer(components.CreateChatToolChoiceChatToolChoiceRequired(components.ChatToolChoiceRequiredRequired)),
			ParallelToolCalls:   optionalnullable.From(openrouter.Pointer(false)),
			MaxCompletionTokens: optionalnullable.From(openrouter.Pointer(b.maxTok)),
		}
		if b.caching {
			req.CacheControl = &components.AnthropicCacheControlDirective{
				Type: components.AnthropicCacheControlDirectiveTypeEphemeral,
			}
			if b.cfg.SessionID != "" {
				req.PromptCacheKey = optionalnullable.From(openrouter.Pointer(b.cfg.SessionID))
			}
		}
		if b.cfg.Temperature != nil {
			req.Temperature = optionalnullable.From(b.cfg.Temperature)
		}
		if b.effort != nil {
			req.ReasoningEffort = optionalnullable.From(b.effort)
		}
		b.mu.Unlock()

		res, err := b.cfg.Client.Send(ctx, req)
		var usageRec UsageRecord
		if res != nil && res.Usage != nil {
			usageRec = extractUsageRecord(tc.Cycle, b.cfg.Model, res)
			b.recordUsage(usageRec)
			if b.cfg.OnUsage != nil {
				b.cfg.OnUsage(usageRec)
			}
		}

		b.mu.Lock()
		if err != nil {
			rollback()
			b.mu.Unlock()
			return agent.Decision{}, err
		}
		if res == nil || len(res.Choices) == 0 {
			rollback()
			b.mu.Unlock()
			return agent.Decision{}, fmt.Errorf("openrouter returned no choices")
		}

		msg := res.Choices[0].Message
		if msg.Role == "" {
			msg.Role = components.ChatAssistantMessageRoleAssistant
		}
		if r, ok := msg.Reasoning.Get(); ok && r != nil {
			if rt := strings.TrimSpace(*r); rt != "" {
				thoughts = append(thoughts, rt)
			}
		}
		msg.Reasoning = nil
		msg.ReasoningDetails = nil
		msg.Refusal = nil
		msg.Audio = nil
		msg.Images = nil
		msg.Model = nil
		if c, ok := msg.Content.Get(); !ok || c == nil {
			msg.Content = optionalnullable.From(openrouter.Pointer(components.CreateChatAssistantMessageContentStr("")))
		} else if c.Str != nil {
			if txt := strings.TrimSpace(*c.Str); txt != "" {
				thoughts = append(thoughts, txt)
			}
		}

		truncated := false
		if fr := res.Choices[0].FinishReason; fr != nil && *fr == components.ChatFinishReasonEnumLength {
			truncated = true
		} else if res.Usage != nil && res.Usage.CompletionTokens >= b.maxTok {
			truncated = true
		}

		for i := range msg.ToolCalls {
			if msg.ToolCalls[i].ID == "" {
				b.callSeq++
				msg.ToolCalls[i].ID = fmt.Sprintf("call_%d", b.callSeq)
			}
		}

		if len(msg.ToolCalls) == 0 {
			b.history = append(b.history, components.CreateChatMessagesAssistant(msg))
			if attempt < b.maxRetry {
				retryPrompt := "No tool was called, so nothing was executed. Do not write tool calls as plain text or code blocks; invoke one of the provided function tools directly (e.g. exec, send_message, or wait)."
				if truncated {
					retryPrompt = "Your previous response was truncated at the completion token limit before emitting a tool call. Keep your reasoning brief and emit a single concise tool call."
				}
				b.history = append(b.history, components.CreateChatMessagesUser(components.ChatUserMessage{
					Role:    components.ChatUserMessageRoleUser,
					Content: components.CreateChatUserMessageContentStr(retryPrompt),
				}))
				continue
			}
			b.mu.Unlock()
			return agent.Decision{
				Thought: strings.Join(thoughts, "\n"),
				Action:  agent.Action{Kind: agent.ActionNone},
			}, nil
		}

		primary := msg.ToolCalls[0]
		sanitized := sanitizeToolCalls(msg.ToolCalls)
		msg.ToolCalls = sanitized
		b.history = append(b.history, components.CreateChatMessagesAssistant(msg))

		for _, extra := range sanitized[1:] {
			b.history = append(b.history, components.CreateChatMessagesTool(components.ChatToolMessage{
				Role:       components.ChatToolMessageRoleTool,
				ToolCallID: extra.ID,
				Content:    components.CreateChatToolMessageContentStr("Ignored: execute one tool call at a time."),
			}))
		}

		act, parseErr := b.tools.ParseAction(primary.Function.Name, primary.Function.Arguments)
		if parseErr != nil {
			errMsg := "Tool error: " + parseErr.Error() + ". Please fix your arguments and retry."
			if truncated {
				errMsg = fmt.Sprintf("Tool error: your tool call arguments were truncated at the completion token limit (%d tokens). Split large writes into smaller steps or generate them via a short script, and retry.", b.maxTok)
			}
			b.history = append(b.history, components.CreateChatMessagesTool(components.ChatToolMessage{
				Role:       components.ChatToolMessageRoleTool,
				ToolCallID: primary.ID,
				Content:    components.CreateChatToolMessageContentStr(errMsg),
			}))
			continue
		}

		b.pendingToolCallID = primary.ID
		b.mu.Unlock()
		return agent.Decision{
			Thought: strings.Join(thoughts, "\n"),
			Action:  act,
		}, nil
	}

	b.mu.Unlock()
	return agent.Decision{
		Thought: strings.Join(thoughts, "\n"),
		Action:  agent.Action{Kind: agent.ActionNone},
	}, fmt.Errorf("exceeded max invalid tool-call retries (%d)", b.maxRetry)
}

func (b *OpenRouterBackend) recordUsage(rec UsageRecord) {
	b.usageMu.Lock()
	defer b.usageMu.Unlock()
	b.usage.Calls++
	b.usage.PromptTokens += rec.PromptTokens
	b.usage.CompletionTokens += rec.CompletionTokens
	b.usage.CachedTokens += rec.CachedTokens
	b.usage.CacheWriteTokens += rec.CacheWriteTokens
	b.usage.ReasoningTokens += rec.ReasoningTokens
	b.usage.TotalTokens += rec.TotalTokens
	b.usage.TotalCostUSD += rec.CostUSD
}

func sanitizeToolCalls(calls []components.ChatToolCall) []components.ChatToolCall {
	out := make([]components.ChatToolCall, len(calls))
	for i, c := range calls {
		if !json.Valid([]byte(c.Function.Arguments)) {
			c.Function.Arguments = "{}"
		}
		out[i] = c
	}
	return out
}

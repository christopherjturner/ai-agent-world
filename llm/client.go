package llm

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
)

// ChatClient abstracts chat completion calls for easy testing with mock clients.
type ChatClient interface {
	Send(ctx context.Context, req components.ChatRequest) (*components.ChatResult, error)
}

// UsageRecord captures per-call token and cost telemetry from OpenRouter.
type UsageRecord struct {
	Cycle            int64   `json:"cycle"`
	Model            string  `json:"model"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CachedTokens     int64   `json:"cached_tokens,omitempty"`
	CacheWriteTokens int64   `json:"cache_write_tokens,omitempty"`
	ReasoningTokens  int64   `json:"reasoning_tokens,omitempty"`
	TotalTokens      int64   `json:"total_tokens"`
	CostUSD          float64 `json:"cost_usd,omitempty"`
}

// UsageStats aggregates usage across calls for an agent or subsystem.
type UsageStats struct {
	Calls            int64   `json:"calls"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CachedTokens     int64   `json:"cached_tokens,omitempty"`
	CacheWriteTokens int64   `json:"cache_write_tokens,omitempty"`
	ReasoningTokens  int64   `json:"reasoning_tokens,omitempty"`
	TotalTokens      int64   `json:"total_tokens"`
	TotalCostUSD     float64 `json:"total_cost_usd,omitempty"`
}

// ClientConfig configures the OpenRouter SDK client.
type ClientConfig struct {
	APIKey      string
	BaseURL     string
	HTTPReferer string
	AppTitle    string
	Timeout     time.Duration
}

// OpenRouterClient wraps the official OpenRouter Go SDK.
type OpenRouterClient struct {
	sdk *openrouter.OpenRouter
}

// NewOpenRouterClient constructs an OpenRouterClient requiring a non-empty API key.
func NewOpenRouterClient(cfg ClientConfig) (*OpenRouterClient, error) {
	key := strings.TrimSpace(cfg.APIKey)
	if key == "" {
		return nil, fmt.Errorf("openrouter API key is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	opts := []openrouter.SDKOption{
		openrouter.WithSecurity(key),
		openrouter.WithClient(&http.Client{Timeout: timeout}),
		openrouter.WithTimeout(timeout),
	}
	if u := strings.TrimSpace(cfg.BaseURL); u != "" {
		opts = append(opts, openrouter.WithServerURL(u))
	}
	if r := strings.TrimSpace(cfg.HTTPReferer); r != "" {
		opts = append(opts, openrouter.WithHTTPReferer(r))
	}
	title := strings.TrimSpace(cfg.AppTitle)
	if title == "" {
		title = "ai-agent-world"
	}
	opts = append(opts, openrouter.WithXTitle(title))
	return &OpenRouterClient{sdk: openrouter.New(opts...)}, nil
}

func (c *OpenRouterClient) Send(ctx context.Context, req components.ChatRequest) (*components.ChatResult, error) {
	res, err := c.sdk.Chat.Send(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	if res == nil || res.ChatResult == nil {
		return nil, fmt.Errorf("openrouter returned empty chat result")
	}
	return res.ChatResult, nil
}

func extractUsageRecord(cycle int64, fallbackModel string, res *components.ChatResult) UsageRecord {
	rec := UsageRecord{
		Cycle: cycle,
		Model: fallbackModel,
	}
	if res == nil {
		return rec
	}
	if res.Model != "" {
		rec.Model = res.Model
	}
	if u := res.Usage; u != nil {
		rec.PromptTokens = u.PromptTokens
		rec.CompletionTokens = u.CompletionTokens
		rec.TotalTokens = u.TotalTokens
		if d, ok := u.PromptTokensDetails.Get(); ok && d != nil {
			if d.CachedTokens != nil {
				rec.CachedTokens = *d.CachedTokens
			}
			if d.CacheWriteTokens != nil {
				rec.CacheWriteTokens = *d.CacheWriteTokens
			}
		}
		if d, ok := u.CompletionTokensDetails.Get(); ok && d != nil {
			if rt, ok := d.ReasoningTokens.Get(); ok && rt != nil {
				rec.ReasoningTokens = *rt
			}
		}
		if cost, ok := u.Cost.Get(); ok && cost != nil {
			rec.CostUSD = *cost
		}
	}
	return rec
}

func parseReasoningEffort(raw string) (*components.ChatRequestReasoningEffort, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if norm == "" {
		return nil, nil
	}
	effort := components.ChatRequestReasoningEffort(norm)
	if !effort.IsExact() {
		return nil, fmt.Errorf("invalid reasoning_effort %q (must be one of: none, minimal, low, medium, high, xhigh, max)", raw)
	}
	return effort.ToPointer(), nil
}

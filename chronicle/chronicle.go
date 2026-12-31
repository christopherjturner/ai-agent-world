package chronicle

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"

	"ai-agent-world/core"
)

const (
	defaultMaxTokens   = 3072
	maxBufferedEvents  = 1500
	maxPriorChronRunes = 3500
)

// ChatClient abstracts chat completion calls for easy testing with mock clients.
type ChatClient interface {
	Send(ctx context.Context, req components.ChatRequest) (*components.ChatResult, error)
}

// UsageRecord captures token/cost usage for a chronicle generation call.
type UsageRecord struct {
	Model            string  `json:"model"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	CostUSD          float64 `json:"cost_usd,omitempty"`
}

// Config configures the periodic Chronicle generator.
type Config struct {
	Client    ChatClient
	Model     string
	OutputDir string
	MaxTokens int64
	OnUsage   func(UsageRecord)
}

// StateSummary supplies active world/agent goals, souls, org state, and hub snapshot for chronicle context.
type StateSummary struct {
	WorldGoal string
	Agents    []core.AgentState
	Souls     map[core.AgentID]string
	Hub       core.HubSnapshot
	Org       core.OrgState
	Forge     core.ForgeState
}

// Generator buffers notable world events and writes periodic Markdown chronicles.
type Generator struct {
	cfg       Config
	maxTokens int64

	mu     sync.Mutex
	events []core.Event
}

// New constructs a Chronicle Generator.
func New(cfg Config) (*Generator, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("chronicle.Config.Client is required")
	}
	if strings.TrimSpace(cfg.Model) == "" {
		return nil, fmt.Errorf("chronicle.Config.Model is required")
	}
	if strings.TrimSpace(cfg.OutputDir) == "" {
		return nil, fmt.Errorf("chronicle.Config.OutputDir is required")
	}
	maxTok := cfg.MaxTokens
	if maxTok <= 0 {
		maxTok = defaultMaxTokens
	}
	return &Generator{cfg: cfg, maxTokens: maxTok}, nil
}

// RecordEvent buffers relevant events for the next chronicle period.
// Safe to attach directly to bus.Bus.SubscribeAll.
func (g *Generator) RecordEvent(ev core.Event) {
	switch ev.Type {
	case core.EventLLMUsage, core.EventAgentSleep, core.EventAgentWake, core.EventExecStarted:
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.events) >= maxBufferedEvents {
		return
	}
	g.events = append(g.events, ev)
}

// BufferedCount returns how many events are queued for the next chronicle.
func (g *Generator) BufferedCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.events)
}

// Generate summarizes buffered events into period-NN.md and appends to chronicle.md.
// Returns the written file path and generated Markdown text.
func (g *Generator) Generate(ctx context.Context, period int, summary StateSummary) (string, string, error) {
	g.mu.Lock()
	events := g.events
	g.events = nil
	g.mu.Unlock()

	if len(events) == 0 {
		return "", "", nil
	}

	prior := readTail(filepath.Join(g.cfg.OutputDir, "chronicle.md"), maxPriorChronRunes)

	var prompt strings.Builder
	fmt.Fprintf(&prompt, "Chronicle Period #%d\n\n", period)
	if g := strings.TrimSpace(summary.WorldGoal); g != "" {
		fmt.Fprintf(&prompt, "Active World Goal: %s\n\n", g)
	}
	if len(summary.Agents) > 0 {
		prompt.WriteString("Agents & Current Tasks/Goals:\n")
		for _, a := range summary.Agents {
			line := fmt.Sprintf("- %s (@%s, %s, status=%s)", a.Name, a.Hostname, a.IP, a.Status)
			if strings.TrimSpace(a.Goal) != "" {
				line += " — Goal: " + strings.TrimSpace(a.Goal)
			}
			prompt.WriteString(line + "\n")
		}
		prompt.WriteByte('\n')

		var soulLines []string
		for _, a := range summary.Agents {
			if txt := strings.TrimSpace(summary.Souls[a.ID]); txt != "" {
				soulLines = append(soulLines, fmt.Sprintf("- %s: %s", a.Name, truncateRunes(txt, 400)))
			}
		}
		if len(soulLines) > 0 {
			prompt.WriteString("Agent Inner Lives (SOUL.md excerpts):\n")
			for _, ln := range soulLines {
				prompt.WriteString(ln + "\n")
			}
			prompt.WriteByte('\n')
		}
	}
	if summary.Org.Enabled {
		company := summary.Org.CompanyName
		if company == "" {
			company = "Company"
		}
		bossName := "(none)"
		for _, m := range summary.Org.Members {
			if m.IsBoss {
				bossName = m.Name
			}
		}
		fmt.Fprintf(&prompt, "Organization & Treasury (%s): boss=%s, treasury=$%.4f ($%.4f total funded)\n",
			company, bossName, summary.Org.TreasuryUSD, summary.Org.TotalFundedUSD)
		for _, m := range summary.Org.Members {
			bossTag := ""
			if m.IsBoss {
				bossTag = " [BOSS]"
			}
			fmt.Fprintf(&prompt, "- %s: %s (%s)%s — spent $%.4f / $%.4f\n", m.Name, m.Title, m.Level, bossTag, m.SpentUSD, m.BudgetUSD)
		}
		prompt.WriteByte('\n')
	}
	if summary.Forge.Enabled {
		fmt.Fprintf(&prompt, "Model Forge: base=%s, active=%s, checkpoints=%d, jobs=%d, train_cost=$%.4f\n\n",
			summary.Forge.BaseModel, summary.Forge.ActiveCheckpoint, len(summary.Forge.Checkpoints), len(summary.Forge.Jobs), summary.Forge.TrainCostUSD)
	}
	if len(summary.Hub.Services) > 0 || len(summary.Hub.Repos) > 0 || len(summary.Hub.Files) > 0 || len(summary.Hub.Tickets) > 0 {
		fmt.Fprintf(&prompt, "Hub snapshot: %d services, %d git repos, %d files, %d tickets\n\n",
			len(summary.Hub.Services), len(summary.Hub.Repos), len(summary.Hub.Files), len(summary.Hub.Tickets))
	}
	if prior != "" {
		fmt.Fprintf(&prompt, "Prior Chronicle Excerpt:\n%s\n\n", prior)
	}
	prompt.WriteString("Events this period:\n")
	for _, ev := range events {
		fmt.Fprintf(&prompt, "- [%s] (%s) %s\n", ev.Time.Format("15:04:05"), ev.Type, ev.Summary)
	}

	req := components.ChatRequest{
		Model: openrouter.Pointer(g.cfg.Model),
		Messages: []components.ChatMessages{
			components.CreateChatMessagesSystem(components.ChatSystemMessage{
				Role:    components.ChatSystemMessageRoleSystem,
				Content: components.CreateChatSystemMessageContentStr("You are the chronicler of an autonomous multi-agent Linux container world. Write a concise, vivid Markdown summary covering: (1) Key events and collaborations, (2) Things built/deployed on containers and Hub, (3) Progress toward active World and Agent goals, (4) Notable shifts in agent moods, relationships, and self-reflections, and (5) Open threads to watch next."),
			}),
			components.CreateChatMessagesUser(components.ChatUserMessage{
				Role:    components.ChatUserMessageRoleUser,
				Content: components.CreateChatUserMessageContentStr(prompt.String()),
			}),
		},
		MaxCompletionTokens: optionalnullable.From(openrouter.Pointer(g.maxTokens)),
	}

	res, err := g.cfg.Client.Send(ctx, req)
	if res != nil && res.Usage != nil && g.cfg.OnUsage != nil {
		rec := UsageRecord{
			Model:            g.cfg.Model,
			PromptTokens:     res.Usage.PromptTokens,
			CompletionTokens: res.Usage.CompletionTokens,
			TotalTokens:      res.Usage.TotalTokens,
		}
		if res.Model != "" {
			rec.Model = res.Model
		}
		if cost, ok := res.Usage.Cost.Get(); ok && cost != nil {
			rec.CostUSD = *cost
		}
		g.cfg.OnUsage(rec)
	}
	if err != nil {
		// Re-queue events on failure so they are not lost.
		g.mu.Lock()
		g.events = append(events, g.events...)
		g.mu.Unlock()
		return "", "", err
	}
	if res == nil || len(res.Choices) == 0 {
		g.mu.Lock()
		g.events = append(events, g.events...)
		g.mu.Unlock()
		return "", "", fmt.Errorf("chronicle model returned no choices")
	}

	var text string
	msg := res.Choices[0].Message
	if c, ok := msg.Content.Get(); ok && c != nil && c.Str != nil {
		text = strings.TrimSpace(*c.Str)
	}
	if text == "" {
		return "", "", fmt.Errorf("chronicle model returned empty text")
	}

	if err := os.MkdirAll(g.cfg.OutputDir, 0o755); err != nil {
		return "", "", fmt.Errorf("mkdir chronicle dir: %w", err)
	}
	periodPath := filepath.Join(g.cfg.OutputDir, fmt.Sprintf("period-%02d.md", period))
	section := fmt.Sprintf("# Period %d\n\n%s\n", period, text)
	if err := os.WriteFile(periodPath, []byte(section), 0o644); err != nil {
		return "", "", fmt.Errorf("write %s: %w", periodPath, err)
	}

	masterPath := filepath.Join(g.cfg.OutputDir, "chronicle.md")
	f, err := os.OpenFile(masterPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return "", "", fmt.Errorf("open %s: %w", masterPath, err)
	}
	_, _ = f.WriteString("\n" + section)
	_ = f.Close()
	return periodPath, section, nil
}

func readTail(path string, maxRunes int) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	runes := []rune(string(raw))
	if len(runes) <= maxRunes {
		return string(runes)
	}
	return string(runes[len(runes)-maxRunes:])
}

func truncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "…"
}

package control

import (
	"context"
	"net"
	"time"

	"ai-agent-world/core"
	"ai-agent-world/sandbox"
)

// AgentUsageDTO summarizes LLM token and cost consumption for one agent (or subsystem).
type AgentUsageDTO struct {
	Calls            int64   `json:"calls"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CachedTokens     int64   `json:"cached_tokens,omitempty"`
	TotalTokens      int64   `json:"total_tokens"`
	TotalCostUSD     float64 `json:"total_cost_usd,omitempty"`
}

// SpendDTO reports total spend versus configured cap.
type SpendDTO struct {
	TotalCostUSD float64 `json:"total_cost_usd"`
	MaxSpendUSD  float64 `json:"max_spend_usd,omitempty"`
}

// SoulDTO exposes an agent's current SOUL.md and revision count to the Control UI.
type SoulDTO struct {
	Text         string    `json:"text"`
	UpdatedCycle int64     `json:"updated_cycle,omitempty"`
	UpdatedAt    time.Time `json:"updated_at,omitempty"`
	Revisions    int       `json:"revisions,omitempty"`
}

// StateDTO is the full snapshot served by GET /api/state.
type StateDTO struct {
	Paused       bool                           `json:"paused"`
	World        core.WorldMeta                 `json:"world"`
	Org          core.OrgState                  `json:"org"`
	Forge        core.ForgeState                `json:"forge"`
	Agents       []core.AgentState              `json:"agents"`
	Souls        map[core.AgentID]SoulDTO       `json:"souls,omitempty"`
	Channels     []core.Channel                 `json:"channels"`
	Usage        map[core.AgentID]AgentUsageDTO `json:"usage"`
	Spend        SpendDTO                       `json:"spend"`
	Hub          core.HubSnapshot               `json:"hub"`
	HubEnabled   bool                           `json:"hub_enabled"`
	CanChronicle bool                           `json:"can_chronicle"`
	CanSave      bool                           `json:"can_save"`
	ServerTime   time.Time                      `json:"server_time"`
}

// Controller isolates control.Server from Harness internals.
type Controller interface {
	State() StateDTO
	RecentEvents(limit int) []core.Event
	SubscribeEvents(subID string, fn func(core.Event))
	UnsubscribeEvents(subID string)
	ChatMessages(target string, sinceID int64, limit int) []core.Message
	SendAnnounce(channel, body string) (core.Message, error)
	SetWorldGoal(goal string, clearAgentGoals bool)
	SetAgentGoal(agentID core.AgentID, goal string) error
	SetAgentBudget(agentID core.AgentID, budgetUSD, addUSD float64) (core.AgentState, error)
	ConfigureOrg(enabled bool, companyName string, bossID core.AgentID) (core.OrgState, error)
	FundTreasury(addUSD float64, setUSD *float64, note string) (core.OrgState, error)
	SetOrgMember(targetID core.AgentID, title, level string) (core.OrgState, error)
	PromoteCheckpoint(checkpointID, reason string) (core.ForgeState, error)
	ForgeChat(ctx context.Context, checkpointID string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error)
	ForgeComplete(ctx context.Context, checkpointID, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error)
	ForgePlotSVG(name string) ([]byte, error)
	SendDirective(targetID core.AgentID, text string) error
	AgentStats(ctx context.Context, agentID core.AgentID) (sandbox.ContainerStats, error)
	AdminExec(ctx context.Context, agentID core.AgentID, command string, timeout time.Duration) (sandbox.ExecResult, error)
	Pause()
	Resume()
	PauseAgent(agentID core.AgentID) error
	ResumeAgent(agentID core.AgentID) error
	Step(agentID core.AgentID)
	SaveState() error
	HubSnapshot() core.HubSnapshot
	HubDataDir() string
	DialInternal(ctx context.Context, host string, port int) (net.Conn, error)
	ChronicleDir() string
	GenerateChronicle(ctx context.Context) (string, string, error)
}

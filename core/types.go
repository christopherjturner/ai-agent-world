package core

import (
	"regexp"
	"strings"
	"time"
)

var nonSlugRe = regexp.MustCompile(`[^a-z0-9-]+`)

// SlugifyHostname converts a display name into a valid lowercase DNS hostname label.
func SlugifyHostname(name string) string {
	s := strings.ToLower(strings.TrimSpace(name))
	s = strings.ReplaceAll(s, " ", "-")
	s = strings.ReplaceAll(s, "_", "-")
	s = nonSlugRe.ReplaceAllString(s, "")
	s = strings.Trim(s, "-")
	if len(s) > 32 {
		s = strings.TrimRight(s[:32], "-")
	}
	return s
}

// AgentID uniquely identifies an agent inside a world.
type AgentID string

// AgentStatus represents the lifecycle state of an agent runner.
type AgentStatus string

const (
	StatusStarting AgentStatus = "starting"
	StatusWorking  AgentStatus = "working"
	StatusSleeping AgentStatus = "sleeping"
	StatusPaused   AgentStatus = "paused"
	StatusStopped  AgentStatus = "stopped"
	StatusError    AgentStatus = "error"
)

// MessageSource identifies where a chat message originated.
type MessageSource string

const (
	SourceTool      MessageSource = "tool"
	SourceContainer MessageSource = "container"
	SourceAdmin     MessageSource = "admin"
)

// AgentState is the public/observable snapshot of an agent and its sandbox.
type AgentState struct {
	ID            AgentID     `json:"id"`
	Slot          string      `json:"slot"`
	Name          string      `json:"name"`
	Hostname      string      `json:"hostname"`
	Bio           string      `json:"bio,omitempty"`
	Persona       string      `json:"persona,omitempty"`
	Goal          string      `json:"goal,omitempty"`
	GoalUpdatedAt time.Time   `json:"goal_updated_at,omitempty"`
	Model         string      `json:"model,omitempty"`
	IP            string      `json:"ip,omitempty"`
	ContainerID   string      `json:"container_id,omitempty"`
	Status        AgentStatus `json:"status"`
	Paused        bool        `json:"paused,omitempty"`
	SpentUSD      float64     `json:"spent_usd,omitempty"`
	BudgetUSD     float64     `json:"budget_usd,omitempty"`
	CycleCount    int64       `json:"cycle_count"`
	LastActiveAt  time.Time   `json:"last_active_at,omitempty"`
	LastError     string      `json:"last_error,omitempty"`
	Channels      []string    `json:"channels,omitempty"`
}

// Channel represents a shared chat channel.
type Channel struct {
	Name      string    `json:"name"`
	Topic     string    `json:"topic,omitempty"`
	CreatedBy AgentID   `json:"created_by,omitempty"`
	CreatedAt time.Time `json:"created_at,omitempty"`
	Members   []AgentID `json:"members,omitempty"`
}

// Message represents a chat message sent to a channel or directly to an agent.
type Message struct {
	ID       int64         `json:"id"`
	Time     time.Time     `json:"time"`
	Channel  string        `json:"channel,omitempty"`
	FromID   AgentID       `json:"from_id"`
	FromName string        `json:"from_name"`
	ToID     AgentID       `json:"to_id,omitempty"`
	ToName   string        `json:"to_name,omitempty"`
	Body     string        `json:"body"`
	Mentions []string      `json:"mentions,omitempty"`
	Source   MessageSource `json:"source"`
}

// HubService describes a service registered in the internal Hub directory.
type HubService struct {
	Name        string    `json:"name"`
	Owner       string    `json:"owner,omitempty"`
	URL         string    `json:"url"`
	Description string    `json:"description,omitempty"`
	Tags        []string  `json:"tags,omitempty"`
	Healthy     bool      `json:"healthy"`
	LastCheck   time.Time `json:"last_check,omitempty"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
}

// HubFile represents a file stored in the Hub fileshare/bucket.
type HubFile struct {
	Path        string    `json:"path"`
	ContentType string    `json:"content_type"`
	Size        int64     `json:"size"`
	UploadedBy  string    `json:"uploaded_by,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
	Version     int       `json:"version,omitempty"`
	URL         string    `json:"url"`
}

// HubTicketComment is a comment attached to a Hub ticket.
type HubTicketComment struct {
	ID        int64     `json:"id"`
	Author    string    `json:"author"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
}

// HubTicket is a task/work item tracked in Hub.
type HubTicket struct {
	ID          int64              `json:"id"`
	Title       string             `json:"title"`
	Description string             `json:"description,omitempty"`
	Status      string             `json:"status"`
	Priority    string             `json:"priority"`
	Assignee    string             `json:"assignee,omitempty"`
	Labels      []string           `json:"labels,omitempty"`
	CreatedBy   string             `json:"created_by,omitempty"`
	UpdatedBy   string             `json:"updated_by,omitempty"`
	CreatedAt   time.Time          `json:"created_at"`
	UpdatedAt   time.Time          `json:"updated_at"`
	Comments    []HubTicketComment `json:"comments,omitempty"`
}

// HubRepo represents a bare git repository hosted by Hub.
type HubRepo struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	CreatedBy   string    `json:"created_by,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	LastPushAt  time.Time `json:"last_push_at,omitempty"`
}

// HubSnapshot is the host-readable view of the Hub container's state.
type HubSnapshot struct {
	UpdatedAt time.Time    `json:"updated_at,omitempty"`
	Services  []HubService `json:"services,omitempty"`
	Repos     []HubRepo    `json:"repos,omitempty"`
	Files     []HubFile    `json:"files,omitempty"`
	Tickets   []HubTicket  `json:"tickets,omitempty"`
}

// OrgMember describes an agent's position and live spend status in the org chart.
type OrgMember struct {
	AgentID   AgentID     `json:"agent_id"`
	Name      string      `json:"name"`
	Slot      string      `json:"slot"`
	Title     string      `json:"title"`
	Level     string      `json:"level"`
	IsBoss    bool        `json:"is_boss"`
	SpentUSD  float64     `json:"spent_usd"`
	BudgetUSD float64     `json:"budget_usd"`
	Paused    bool        `json:"paused"`
	Status    AgentStatus `json:"status"`
	UpdatedAt time.Time   `json:"updated_at,omitempty"`
}

// TreasuryEntry records an audit event in the org treasury/role ledger.
type TreasuryEntry struct {
	ID         int64     `json:"id"`
	Time       time.Time `json:"time"`
	Kind       string    `json:"kind"`
	ActorID    AgentID   `json:"actor_id,omitempty"`
	ActorName  string    `json:"actor_name,omitempty"`
	TargetID   AgentID   `json:"target_id,omitempty"`
	TargetName string    `json:"target_name,omitempty"`
	AmountUSD  float64   `json:"amount_usd,omitempty"`
	Note       string    `json:"note,omitempty"`
}

// OrgState holds the simulated company org chart, treasury balance, ledger, and votes.
type OrgState struct {
	Enabled           bool                `json:"enabled"`
	CompanyName       string              `json:"company_name,omitempty"`
	BossID            AgentID             `json:"boss_id,omitempty"`
	TreasuryUSD       float64             `json:"treasury_usd"`
	TotalFundedUSD    float64             `json:"total_funded_usd"`
	Members           []OrgMember         `json:"members,omitempty"`
	Ledger            []TreasuryEntry     `json:"ledger,omitempty"`
	NoConfidenceVotes map[AgentID]AgentID `json:"no_confidence_votes,omitempty"`
}

var orgLevelRanks = map[string]int{
	"intern": 1,
	"ic":     2,
	"senior": 3,
	"lead":   4,
	"exec":   5,
}

// NormalizeOrgLevel lowercases and validates an org level name.
func NormalizeOrgLevel(level string) (string, bool) {
	l := strings.ToLower(strings.TrimSpace(level))
	_, ok := orgLevelRanks[l]
	return l, ok
}

// OrgLevelRank returns the numeric rank for an org level name.
func OrgLevelRank(level string) (int, bool) {
	l := strings.ToLower(strings.TrimSpace(level))
	r, ok := orgLevelRanks[l]
	return r, ok
}

// ForgeCheckpoint describes a base model or fine-tuned LoRA adapter checkpoint.
type ForgeCheckpoint struct {
	ID              string    `json:"id"`
	Parent          string    `json:"parent,omitempty"`
	DatasetFile     string    `json:"dataset_file,omitempty"`
	Examples        int       `json:"examples,omitempty"`
	CreatedBy       string    `json:"created_by,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	FinalLoss       float64   `json:"final_loss,omitempty"`
	LossHistory     []float64 `json:"loss_history,omitempty"`
	EvalLoss        float64   `json:"eval_loss,omitempty"`
	EvalLossHistory []float64 `json:"eval_loss_history,omitempty"`
	LatestEvalScore *float64  `json:"latest_eval_score,omitempty"`
	LatestEvalSuite string    `json:"latest_eval_suite,omitempty"`
	Epochs          int       `json:"epochs,omitempty"`
	LearningRate    float64   `json:"learning_rate,omitempty"`
	LoraR           int       `json:"lora_r,omitempty"`
	Notes           string    `json:"notes,omitempty"`
	PlotURL         string    `json:"plot_url,omitempty"`
}

// ForgeJob tracks a single queued/running/completed/failed fine-tuning run.
type ForgeJob struct {
	ID             string    `json:"id"`
	CheckpointID   string    `json:"checkpoint_id"`
	Parent         string    `json:"parent"`
	DatasetFile    string    `json:"dataset_file,omitempty"`
	ValDatasetFile string    `json:"val_dataset_file,omitempty"`
	Examples       int       `json:"examples"`
	ValExamples    int       `json:"val_examples,omitempty"`
	MaskPrompt     bool      `json:"mask_prompt,omitempty"`
	RequestedBy    string    `json:"requested_by,omitempty"`
	Status         string    `json:"status"`
	Epochs         int       `json:"epochs"`
	LearningRate   float64   `json:"learning_rate"`
	LoraR          int       `json:"lora_r"`
	CostUSD        float64   `json:"cost_usd,omitempty"`
	FinalLoss      float64   `json:"final_loss,omitempty"`
	EvalLoss       float64   `json:"eval_loss,omitempty"`
	Error          string    `json:"error,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	StartedAt      time.Time `json:"started_at,omitempty"`
	FinishedAt     time.Time `json:"finished_at,omitempty"`
	DurationSec    float64   `json:"duration_sec,omitempty"`
}

// ForgeEvalCase defines a single chat or completion evaluation prompt and optional graders.
type ForgeEvalCase struct {
	ID               string             `json:"id,omitempty"`
	Name             string             `json:"name,omitempty"`
	Mode             string             `json:"mode,omitempty"`
	Messages         []ForgeChatMessage `json:"messages,omitempty"`
	Prompt           string             `json:"prompt,omitempty"`
	ExpectedContains []string           `json:"expected_contains,omitempty"`
	Forbidden        []string           `json:"forbidden,omitempty"`
	ExpectedExact    string             `json:"expected_exact,omitempty"`
	ExpectedRegex    string             `json:"expected_regex,omitempty"`
	Temperature      *float64           `json:"temperature,omitempty"`
	MaxTokens        int                `json:"max_tokens,omitempty"`
}

// ForgeEvalCaseResult records the output and optional grading verdict for one eval case.
type ForgeEvalCaseResult struct {
	ID               string `json:"id,omitempty"`
	Name             string `json:"name,omitempty"`
	Mode             string `json:"mode,omitempty"`
	Output           string `json:"output"`
	Passed           *bool  `json:"passed,omitempty"`
	Reason           string `json:"reason,omitempty"`
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
	FinishReason     string `json:"finish_reason,omitempty"`
}

// ForgeEvalRun records a completed or externally submitted evaluation run for a checkpoint.
type ForgeEvalRun struct {
	ID           string                `json:"id"`
	CheckpointID string                `json:"checkpoint_id"`
	Suite        string                `json:"suite"`
	SuiteFile    string                `json:"suite_file,omitempty"`
	RequestedBy  string                `json:"requested_by,omitempty"`
	Passed       int                   `json:"passed"`
	Graded       int                   `json:"graded"`
	Total        int                   `json:"total"`
	Score        float64               `json:"score"`
	Metrics      map[string]float64    `json:"metrics,omitempty"`
	Notes        string                `json:"notes,omitempty"`
	DurationSec  float64               `json:"duration_sec,omitempty"`
	CreatedAt    time.Time             `json:"created_at"`
	Results      []ForgeEvalCaseResult `json:"results,omitempty"`
}

// ForgeState summarizes the Model Forge lab, checkpoints, active deployment, jobs, and evals.
type ForgeState struct {
	Enabled          bool              `json:"enabled"`
	Provider         string            `json:"provider,omitempty"`
	BaseModel        string            `json:"base_model,omitempty"`
	ActiveCheckpoint string            `json:"active_checkpoint,omitempty"`
	TrainCostUSD     float64           `json:"train_cost_usd,omitempty"`
	PromoteMinLevel  string            `json:"promote_min_level,omitempty"`
	MachineSlot      string            `json:"machine_slot,omitempty"`
	WorkerHealthy    bool              `json:"worker_healthy"`
	WorkerInfo       string            `json:"worker_info,omitempty"`
	Checkpoints      []ForgeCheckpoint `json:"checkpoints,omitempty"`
	Jobs             []ForgeJob        `json:"jobs,omitempty"`
	Evals            []ForgeEvalRun    `json:"evals,omitempty"`
}

// ForgeChatMessage is a single message turn sent to a Forge checkpoint.
type ForgeChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ForgeChatResponse is returned by Forge chat inference.
type ForgeChatResponse struct {
	Checkpoint       string `json:"checkpoint"`
	Content          string `json:"content"`
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
	FinishReason     string `json:"finish_reason,omitempty"`
}

// ForgeCompleteResponse is returned by Forge raw text completion inference.
type ForgeCompleteResponse struct {
	Checkpoint       string `json:"checkpoint"`
	Text             string `json:"text"`
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
	FinishReason     string `json:"finish_reason,omitempty"`
}

// WorldMeta holds persistent world-level metadata.
type WorldMeta struct {
	WorldID         string    `json:"world_id"`
	Goal            string    `json:"goal,omitempty"`
	GoalUpdatedAt   time.Time `json:"goal_updated_at,omitempty"`
	StartedAt       time.Time `json:"started_at"`
	ChroniclePeriod int       `json:"chronicle_period"`
}

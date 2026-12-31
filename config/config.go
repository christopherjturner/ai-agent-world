package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"ai-agent-world/core"
)

var (
	slotRe     = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	hostnameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
)

// Config defines the full configuration for ai-agent-world.
type Config struct {
	DataDir                  string        `json:"data_dir"`
	EventLogPath             string        `json:"event_log_path"`
	StatePath                string        `json:"state_path"`
	LLMTraceDir              string        `json:"llm_trace_dir"`
	SaveEverySeconds         int           `json:"save_every_seconds"`
	MaxSpendUSD              float64       `json:"max_spend_usd"`
	WorldGoal                string        `json:"world_goal"`
	SummaryModel             string        `json:"summary_model"`
	ChronicleModel           string        `json:"chronicle_model"`
	ChronicleDir             string        `json:"chronicle_dir"`
	ChronicleIntervalMinutes int           `json:"chronicle_interval_minutes"`
	ChronicleEveryCycles     int           `json:"chronicle_every_cycles"`
	Runtime                  RuntimeConfig `json:"runtime"`
	Hub                      HubConfig     `json:"hub"`
	Library                  LibraryConfig `json:"library,omitempty"`
	Org                      OrgConfig     `json:"org,omitempty"`
	Forge                    ForgeConfig   `json:"forge,omitempty"`
	Async                    AsyncConfig   `json:"async"`
	Memory                   MemoryConfig  `json:"memory"`
	Agents                   []AgentConfig `json:"agents"`
}

// RuntimeConfig configures the container sandbox runtime.
type RuntimeConfig struct {
	NetworkName            string  `json:"network_name"`
	AgentImage             string  `json:"agent_image"`
	HubImage               string  `json:"hub_image"`
	MemoryLimit            string  `json:"memory_limit"`
	CPULimit               float64 `json:"cpu_limit"`
	PIDsLimit              int     `json:"pids_limit"`
	PauseContainersOnPause bool    `json:"pause_containers_on_pause"`
}

// HubConfig configures the host-seeded internal network service container.
type HubConfig struct {
	Enabled  bool   `json:"enabled"`
	Hostname string `json:"hostname"`
}

// LibraryConfig configures the host-bridged Hub text/book Library API.
type LibraryConfig struct {
	Enabled         bool     `json:"enabled"`
	Sources         []string `json:"sources,omitempty"`
	MaxBooks        int      `json:"max_books,omitempty"`
	MaxBookBytes    int64    `json:"max_book_bytes,omitempty"`
	RateLimitPerMin int      `json:"rate_limit_per_min,omitempty"`
	TimeoutSec      int      `json:"timeout_sec,omitempty"`
}

// OrgConfig configures the simulated company org chart and treasury.
type OrgConfig struct {
	Enabled     bool    `json:"enabled"`
	CompanyName string  `json:"company_name,omitempty"`
	BossSlot    string  `json:"boss_slot,omitempty"`
	TreasuryUSD float64 `json:"treasury_usd,omitempty"`
}

// ForgeConfig configures the fine-tuning Forge lab and optional live small model citizen.
type ForgeConfig struct {
	Enabled            bool    `json:"enabled"`
	Provider           string  `json:"provider,omitempty"`
	BaseURL            string  `json:"base_url,omitempty"`
	RunPodEndpointID   string  `json:"runpod_endpoint_id,omitempty"`
	InferenceURL       string  `json:"inference_url,omitempty"`
	InferenceAPIKeyEnv string  `json:"inference_api_key_env,omitempty"`
	APIKeyEnv          string  `json:"api_key_env,omitempty"`
	BaseModel          string  `json:"base_model,omitempty"`
	TrainCostUSD       float64 `json:"train_cost_usd,omitempty"`
	MaxExamples        int     `json:"max_examples,omitempty"`
	MaxEpochs          int     `json:"max_epochs,omitempty"`
	PromoteMinLevel    string  `json:"promote_min_level,omitempty"`
	MachineSlot        string  `json:"machine_slot,omitempty"`
	RequestTimeoutSec  int     `json:"request_timeout_sec,omitempty"`
}

// AsyncConfig controls agent loop pacing, tool execution limits, and rate limits.
type AsyncConfig struct {
	MinCycleIntervalMs      int `json:"min_cycle_interval_ms"`
	MinWakeIntervalMs       int `json:"min_wake_interval_ms"`
	MaxStepsPerCycle        int `json:"max_steps_per_cycle"`
	ExecTimeoutSec          int `json:"exec_timeout_sec"`
	LLMTimeoutSec           int `json:"llm_timeout_sec"`
	MaxExecOutputBytes      int `json:"max_exec_output_bytes"`
	ChatRateLimitPerMin     int `json:"chat_rate_limit_per_min"`
	ToolChatRateLimitPerMin int `json:"tool_chat_rate_limit_per_min"`
	MaxChatWakesPerMin      int `json:"max_chat_wakes_per_min"`
}

// MemoryConfig controls agent memory fading, recall, and SOUL.md limits.
type MemoryConfig struct {
	FadeEnabled          bool `json:"fade_enabled"`
	JournalFadeHours     int  `json:"journal_fade_hours"`
	JournalKeepRecent    int  `json:"journal_keep_recent"`
	NoteFadeHours        int  `json:"note_fade_hours"`
	RecallMaxResults     int  `json:"recall_max_results"`
	SoulMaxChars         int  `json:"soul_max_chars"`
	SoulNudgeEveryCycles int  `json:"soul_nudge_every_cycles"`
}

// AgentConfig configures a single autonomous agent slot.
type AgentConfig struct {
	Slot                string   `json:"slot"`
	Name                string   `json:"name,omitempty"`
	Hostname            string   `json:"hostname,omitempty"`
	Persona             string   `json:"persona,omitempty"`
	Bio                 string   `json:"bio,omitempty"`
	Title               string   `json:"title,omitempty"`
	Level               string   `json:"level,omitempty"`
	Goal                string   `json:"goal,omitempty"`
	BudgetUSD           float64  `json:"budget_usd,omitempty"`
	Backend             string   `json:"backend,omitempty"`
	BaseURL             string   `json:"base_url,omitempty"`
	APIKeyEnv           string   `json:"api_key_env,omitempty"`
	Tools               []string `json:"tools,omitempty"`
	SystemPrompt        string   `json:"system_prompt,omitempty"`
	NoContainer         bool     `json:"no_container,omitempty"`
	Model               string   `json:"model"`
	ReasoningEffort     string   `json:"reasoning_effort,omitempty"`
	Temperature         *float64 `json:"temperature,omitempty"`
	MaxCompletionTokens *int64   `json:"max_completion_tokens,omitempty"`
}

// DefaultConfig returns sensible defaults for ai-agent-world.
func DefaultConfig() Config {
	return Config{
		DataDir:                  "data",
		EventLogPath:             "events.jsonl",
		StatePath:                "world.json",
		LLMTraceDir:              "llm_traces",
		SaveEverySeconds:         30,
		MaxSpendUSD:              0,
		WorldGoal:                "",
		SummaryModel:             "openai/gpt-4o-mini",
		ChronicleModel:           "",
		ChronicleDir:             "chronicles",
		ChronicleIntervalMinutes: 15,
		ChronicleEveryCycles:     40,
		Runtime: RuntimeConfig{
			NetworkName:            "agentworld-net",
			AgentImage:             "ai-agent-world/agent:latest",
			HubImage:               "ai-agent-world/hub:latest",
			MemoryLimit:            "512m",
			CPULimit:               1.0,
			PIDsLimit:              256,
			PauseContainersOnPause: true,
		},
		Hub: HubConfig{
			Enabled:  true,
			Hostname: "hub",
		},
		Library: LibraryConfig{
			Enabled:         false,
			Sources:         []string{"gutenberg", "wikipedia", "rfc"},
			MaxBooks:        100,
			MaxBookBytes:    10 << 20,
			RateLimitPerMin: 10,
			TimeoutSec:      30,
		},
		Forge: ForgeConfig{
			BaseModel:         "Qwen/Qwen2.5-1.5B",
			TrainCostUSD:      0.02,
			MaxExamples:       5000,
			MaxEpochs:         10,
			PromoteMinLevel:   "lead",
			RequestTimeoutSec: 600,
		},
		Async: AsyncConfig{
			MinCycleIntervalMs:      5000,
			MinWakeIntervalMs:       3000,
			MaxStepsPerCycle:        8,
			ExecTimeoutSec:          60,
			LLMTimeoutSec:           180,
			MaxExecOutputBytes:      16384,
			ChatRateLimitPerMin:     20,
			ToolChatRateLimitPerMin: 6,
			MaxChatWakesPerMin:      3,
		},
		Memory: MemoryConfig{
			FadeEnabled:          true,
			JournalFadeHours:     12,
			JournalKeepRecent:    5,
			NoteFadeHours:        48,
			RecallMaxResults:     5,
			SoulMaxChars:         2500,
			SoulNudgeEveryCycles: 20,
		},
		Agents: []AgentConfig{},
	}
}

// Load reads and validates a strict JSON configuration file on top of DefaultConfig.
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(raw)
}

// Parse decodes strict JSON configuration bytes on top of DefaultConfig and validates it.
func Parse(raw []byte) (Config, error) {
	cfg := DefaultConfig()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("unexpected trailing config data: %w", err)
	} else if err == nil {
		return Config{}, fmt.Errorf("unexpected trailing JSON value in config")
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks configuration values for consistency and safety.
func (c Config) Validate() error {
	if strings.TrimSpace(c.DataDir) == "" {
		return fmt.Errorf("data_dir must not be empty")
	}
	if math.IsNaN(c.MaxSpendUSD) || math.IsInf(c.MaxSpendUSD, 0) || c.MaxSpendUSD < 0 {
		return fmt.Errorf("max_spend_usd must be a finite non-negative number")
	}
	if c.SaveEverySeconds < 0 {
		return fmt.Errorf("save_every_seconds must be >= 0")
	}
	if c.ChronicleIntervalMinutes < 0 {
		return fmt.Errorf("chronicle_interval_minutes must be >= 0")
	}
	if c.ChronicleEveryCycles < 0 {
		return fmt.Errorf("chronicle_every_cycles must be >= 0")
	}
	if strings.TrimSpace(c.Runtime.NetworkName) == "" {
		return fmt.Errorf("runtime.network_name must not be empty")
	}
	if strings.TrimSpace(c.Runtime.AgentImage) == "" {
		return fmt.Errorf("runtime.agent_image must not be empty")
	}
	if c.Hub.Enabled {
		if strings.TrimSpace(c.Runtime.HubImage) == "" {
			return fmt.Errorf("runtime.hub_image must not be empty when hub.enabled is true")
		}
		if !hostnameRe.MatchString(c.Hub.Hostname) {
			return fmt.Errorf("hub.hostname %q is invalid", c.Hub.Hostname)
		}
	}
	if c.Runtime.CPULimit < 0 {
		return fmt.Errorf("runtime.cpu_limit must be >= 0")
	}
	if c.Runtime.PIDsLimit < 0 {
		return fmt.Errorf("runtime.pids_limit must be >= 0")
	}
	if c.Async.MinCycleIntervalMs < 0 {
		return fmt.Errorf("async.min_cycle_interval_ms must be >= 0")
	}
	if c.Async.MinWakeIntervalMs < 0 {
		return fmt.Errorf("async.min_wake_interval_ms must be >= 0")
	}
	if c.Async.MaxStepsPerCycle < 1 {
		return fmt.Errorf("async.max_steps_per_cycle must be >= 1")
	}
	if c.Async.ExecTimeoutSec < 1 {
		return fmt.Errorf("async.exec_timeout_sec must be >= 1")
	}
	if c.Async.LLMTimeoutSec < 1 {
		return fmt.Errorf("async.llm_timeout_sec must be >= 1")
	}
	if c.Async.MaxExecOutputBytes < 256 {
		return fmt.Errorf("async.max_exec_output_bytes must be >= 256")
	}
	if c.Async.ChatRateLimitPerMin < 0 {
		return fmt.Errorf("async.chat_rate_limit_per_min must be >= 0")
	}
	if c.Async.ToolChatRateLimitPerMin < 0 {
		return fmt.Errorf("async.tool_chat_rate_limit_per_min must be >= 0")
	}
	if c.Async.MaxChatWakesPerMin < 0 {
		return fmt.Errorf("async.max_chat_wakes_per_min must be >= 0")
	}
	if c.Library.MaxBooks < 0 || c.Library.MaxBookBytes < 0 || c.Library.RateLimitPerMin < 0 || c.Library.TimeoutSec < 0 {
		return fmt.Errorf("library bounds must be >= 0")
	}
	for _, rawSrc := range c.Library.Sources {
		switch strings.ToLower(strings.TrimSpace(rawSrc)) {
		case "gutenberg", "wikipedia", "rfc":
		default:
			return fmt.Errorf("library.sources entry %q must be one of gutenberg, wikipedia, rfc", rawSrc)
		}
	}
	if math.IsNaN(c.Org.TreasuryUSD) || math.IsInf(c.Org.TreasuryUSD, 0) || c.Org.TreasuryUSD < 0 {
		return fmt.Errorf("org.treasury_usd must be a finite non-negative number")
	}
	if p := strings.ToLower(strings.TrimSpace(c.Forge.Provider)); p != "" && p != "remote" && p != "runpod" && p != "mock" {
		return fmt.Errorf("forge.provider %q must be 'remote', 'runpod', or 'mock'", c.Forge.Provider)
	}
	if math.IsNaN(c.Forge.TrainCostUSD) || math.IsInf(c.Forge.TrainCostUSD, 0) || c.Forge.TrainCostUSD < 0 {
		return fmt.Errorf("forge.train_cost_usd must be a finite non-negative number")
	}
	if c.Forge.MaxExamples < 0 || c.Forge.MaxEpochs < 0 || c.Forge.RequestTimeoutSec < 0 {
		return fmt.Errorf("forge bounds must be >= 0")
	}
	if lvl := strings.TrimSpace(c.Forge.PromoteMinLevel); lvl != "" {
		if _, ok := core.NormalizeOrgLevel(lvl); !ok {
			return fmt.Errorf("forge.promote_min_level %q must be one of intern, ic, senior, lead, exec", c.Forge.PromoteMinLevel)
		}
	}
	if c.Forge.Enabled && strings.EqualFold(strings.TrimSpace(c.Forge.Provider), "remote") && strings.TrimSpace(c.Forge.BaseURL) == "" {
		return fmt.Errorf("forge.base_url is required when forge.provider is 'remote'")
	}
	if c.Forge.Enabled && strings.EqualFold(strings.TrimSpace(c.Forge.Provider), "runpod") &&
		strings.TrimSpace(c.Forge.RunPodEndpointID) == "" && strings.TrimSpace(c.Forge.BaseURL) == "" {
		return fmt.Errorf("forge.runpod_endpoint_id (or forge.base_url) is required when forge.provider is 'runpod'")
	}
	if c.Memory.JournalFadeHours < 0 || c.Memory.JournalKeepRecent < 0 || c.Memory.NoteFadeHours < 0 || c.Memory.RecallMaxResults < 0 || c.Memory.SoulMaxChars < 0 || c.Memory.SoulNudgeEveryCycles < 0 {
		return fmt.Errorf("memory bounds must be >= 0")
	}

	seenSlots := make(map[string]struct{}, len(c.Agents))
	seenHosts := make(map[string]struct{}, len(c.Agents)+1)
	if c.Hub.Enabled {
		seenHosts[strings.ToLower(c.Hub.Hostname)] = struct{}{}
	}
	for i, a := range c.Agents {
		slot := strings.TrimSpace(a.Slot)
		if !slotRe.MatchString(slot) {
			return fmt.Errorf("agents[%d].slot %q must match %s", i, a.Slot, slotRe.String())
		}
		if _, dup := seenSlots[slot]; dup {
			return fmt.Errorf("duplicate agent slot %q", slot)
		}
		seenSlots[slot] = struct{}{}

		backend := strings.ToLower(strings.TrimSpace(a.Backend))
		if backend != "" && backend != "openrouter" && backend != "machine" {
			return fmt.Errorf("agents[%d].backend %q must be 'openrouter' or 'machine'", i, a.Backend)
		}
		if backend != "machine" && strings.TrimSpace(a.Model) == "" {
			return fmt.Errorf("agents[%d].model must not be empty", i)
		}
		if h := strings.TrimSpace(a.Hostname); h != "" {
			if !hostnameRe.MatchString(h) {
				return fmt.Errorf("agents[%d].hostname %q is invalid", i, h)
			}
			if _, dup := seenHosts[strings.ToLower(h)]; dup {
				return fmt.Errorf("duplicate hostname %q", h)
			}
			seenHosts[strings.ToLower(h)] = struct{}{}
		}
		if a.Temperature != nil && (math.IsNaN(*a.Temperature) || math.IsInf(*a.Temperature, 0) || *a.Temperature < 0 || *a.Temperature > 2) {
			return fmt.Errorf("agents[%d].temperature must be between 0 and 2", i)
		}
		if a.MaxCompletionTokens != nil && *a.MaxCompletionTokens <= 0 {
			return fmt.Errorf("agents[%d].max_completion_tokens must be > 0", i)
		}
		if math.IsNaN(a.BudgetUSD) || math.IsInf(a.BudgetUSD, 0) || a.BudgetUSD < 0 {
			return fmt.Errorf("agents[%d].budget_usd must be a finite non-negative number", i)
		}
		if lvl := strings.TrimSpace(a.Level); lvl != "" {
			if _, ok := core.NormalizeOrgLevel(lvl); !ok {
				return fmt.Errorf("agents[%d].level %q must be one of intern, ic, senior, lead, exec", i, a.Level)
			}
		}
	}
	if boss := strings.TrimSpace(c.Org.BossSlot); boss != "" {
		if _, ok := seenSlots[boss]; !ok {
			return fmt.Errorf("org.boss_slot %q does not match any configured agent slot", boss)
		}
	}
	if ms := strings.TrimSpace(c.Forge.MachineSlot); ms != "" {
		if _, ok := seenSlots[ms]; !ok {
			return fmt.Errorf("forge.machine_slot %q does not match any configured agent slot", ms)
		}
	}
	return nil
}

// ResolvePath resolves p relative to DataDir unless empty, absolute, or already containing a path separator.
func (c Config) ResolvePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if filepath.IsAbs(p) || strings.ContainsRune(p, filepath.Separator) {
		return p
	}
	return filepath.Join(c.DataDir, p)
}

// WorkspacesDir returns the host directory containing per-agent bind-mounted workspaces.
func (c Config) WorkspacesDir() string {
	return filepath.Join(c.DataDir, "workspaces")
}

// HubDataDir returns the host directory bind-mounted into the Hub container at /data.
func (c Config) HubDataDir() string {
	return filepath.Join(c.DataDir, "hub")
}

// SoulsDir returns the host directory containing mirrored per-agent SOUL.md files.
func (c Config) SoulsDir() string {
	return filepath.Join(c.DataDir, "souls")
}

// ForgeDataDir returns the host directory containing Forge loss plots and metadata.
func (c Config) ForgeDataDir() string {
	return filepath.Join(c.DataDir, "forge")
}

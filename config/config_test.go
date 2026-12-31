package config

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestParseValidConfig(t *testing.T) {
	raw := []byte(`{
		"data_dir": "testdata",
		"max_spend_usd": 1.5,
		"world_goal": "Collaborate to build a shared status dashboard on hub.",
		"org": {
			"enabled": true,
			"company_name": "Test Labs",
			"boss_slot": "alice",
			"treasury_usd": 1.25
		},
		"agents": [
			{"slot": "alice", "hostname": "alice", "model": "openai/gpt-4o-mini", "title": "CEO", "level": "exec", "goal": "Build a health monitor."},
			{"slot": "bob", "model": "anthropic/claude-haiku-4.5", "title": "Engineer", "level": "ic", "persona": "Curious systems tinkerer."}
		]
	}`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.WorldGoal == "" {
		t.Fatal("expected world_goal to be preserved")
	}
	if !cfg.Org.Enabled || cfg.Org.CompanyName != "Test Labs" || cfg.Org.BossSlot != "alice" || cfg.Org.TreasuryUSD != 1.25 {
		t.Fatalf("unexpected org config: %+v", cfg.Org)
	}
	if len(cfg.Agents) != 2 || cfg.Agents[0].Goal != "Build a health monitor." || cfg.Agents[0].Title != "CEO" || cfg.Agents[0].Level != "exec" {
		t.Fatalf("unexpected agents: %+v", cfg.Agents)
	}
	if got := cfg.ResolvePath(cfg.StatePath); got != filepath.Join("testdata", "world.json") {
		t.Fatalf("ResolvePath(StatePath) = %q", got)
	}
	if got := cfg.ResolvePath("/abs/path.json"); got != "/abs/path.json" {
		t.Fatalf("ResolvePath(/abs) = %q", got)
	}
	if got := cfg.ResolvePath(""); got != "" {
		t.Fatalf("ResolvePath(empty) = %q", got)
	}
}

func TestParseRejectsUnknownField(t *testing.T) {
	raw := []byte(`{"bogus_field": 123}`)
	if _, err := Parse(raw); err == nil {
		t.Fatal("expected error for unknown field")
	}
}

func TestParseRejectsTrailingData(t *testing.T) {
	raw := []byte(`{} {}`)
	if _, err := Parse(raw); err == nil {
		t.Fatal("expected error for trailing JSON value")
	}
}

func TestValidateRejectsBadValues(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Config)
	}{
		{"negative spend", func(c *Config) { c.MaxSpendUSD = -1 }},
		{"duplicate slot", func(c *Config) {
			c.Agents = []AgentConfig{
				{Slot: "a1", Model: "m"},
				{Slot: "a1", Model: "m"},
			}
		}},
		{"hostname collides with hub", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1", Hostname: "hub", Model: "m"}}
		}},
		{"invalid slot", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "Bad Slot!", Model: "m"}}
		}},
		{"missing model", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1"}}
		}},
		{"bad temperature", func(c *Config) {
			v := 3.0
			c.Agents = []AgentConfig{{Slot: "a1", Model: "m", Temperature: &v}}
		}},
		{"negative agent budget", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1", Model: "m", BudgetUSD: -0.5}}
		}},
		{"negative treasury", func(c *Config) {
			c.Org.TreasuryUSD = -1.0
		}},
		{"unknown boss slot", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1", Model: "m"}}
			c.Org.BossSlot = "ghost"
		}},
		{"invalid agent level", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1", Model: "m", Level: "overlord"}}
		}},
		{"invalid forge provider", func(c *Config) {
			c.Forge.Provider = "gpu-cloud"
		}},
		{"remote forge missing url", func(c *Config) {
			c.Forge.Enabled = true
			c.Forge.Provider = "remote"
			c.Forge.BaseURL = ""
		}},
		{"runpod forge missing endpoint", func(c *Config) {
			c.Forge.Enabled = true
			c.Forge.Provider = "runpod"
			c.Forge.RunPodEndpointID = ""
			c.Forge.BaseURL = ""
		}},
		{"unknown forge machine slot", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1", Model: "m"}}
			c.Forge.MachineSlot = "spark"
		}},
		{"invalid backend", func(c *Config) {
			c.Agents = []AgentConfig{{Slot: "a1", Backend: "unknown", Model: "m"}}
		}},
		{"negative forge train cost", func(c *Config) {
			c.Forge.TrainCostUSD = -0.01
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.edit(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestResolvePathSubdirKept(t *testing.T) {
	cfg := DefaultConfig()
	p := filepath.Join("custom", "events.jsonl")
	if got := cfg.ResolvePath(p); got != p {
		t.Fatalf("expected %q, got %q", p, got)
	}
	if !strings.HasSuffix(cfg.HubDataDir(), filepath.Join("data", "hub")) {
		t.Fatalf("unexpected HubDataDir: %q", cfg.HubDataDir())
	}
	if !strings.HasSuffix(cfg.ForgeDataDir(), filepath.Join("data", "forge")) {
		t.Fatalf("unexpected ForgeDataDir: %q", cfg.ForgeDataDir())
	}
}

func TestMachineAgentAllowsEmptyModelAndForgeDefaults(t *testing.T) {
	raw := []byte(`{
		"forge": {"enabled": true, "provider": "mock", "machine_slot": "spark"},
		"agents": [{"slot": "spark", "name": "Spark", "backend": "machine"}]
	}`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.Forge.BaseModel != "Qwen/Qwen2.5-1.5B" || cfg.Forge.TrainCostUSD != 0.02 || cfg.Forge.PromoteMinLevel != "lead" {
		t.Fatalf("unexpected forge defaults: %+v", cfg.Forge)
	}
}

func TestRunPodForgeConfigAndHybridInferenceURL(t *testing.T) {
	raw := []byte(`{
		"forge": {
			"enabled": true,
			"provider": "runpod",
			"runpod_endpoint_id": "abc123def",
			"inference_url": "http://127.0.0.1:8081"
		},
		"agents": [{"slot": "spark", "name": "Spark", "backend": "machine"}]
	}`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.Forge.Provider != "runpod" || cfg.Forge.RunPodEndpointID != "abc123def" || cfg.Forge.InferenceURL != "http://127.0.0.1:8081" {
		t.Fatalf("unexpected runpod forge config: %+v", cfg.Forge)
	}
}

func TestLibraryConfigValidation(t *testing.T) {
	raw := []byte(`{
		"library": {
			"enabled": true,
			"sources": ["gutenberg", "wikipedia", "rfc"],
			"max_books": 50,
			"max_book_bytes": 1048576,
			"rate_limit_per_min": 5,
			"timeout_sec": 20
		}
	}`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse valid library config failed: %v", err)
	}
	if !cfg.Library.Enabled || cfg.Library.MaxBooks != 50 || len(cfg.Library.Sources) != 3 {
		t.Fatalf("unexpected library config: %+v", cfg.Library)
	}

	badSource := []byte(`{"library": {"enabled": true, "sources": ["arbitrary-web"]}}`)
	if _, err := Parse(badSource); err == nil {
		t.Fatal("expected error for invalid library source")
	}

	badBound := []byte(`{"library": {"enabled": true, "max_books": -1}}`)
	if _, err := Parse(badBound); err == nil {
		t.Fatal("expected error for negative library bound")
	}
}

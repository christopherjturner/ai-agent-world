package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"ai-agent-world/agent"
	"ai-agent-world/chronicle"
	"ai-agent-world/config"
	"ai-agent-world/control"
	"ai-agent-world/core"
	"ai-agent-world/harness"
	"ai-agent-world/llm"
	"ai-agent-world/sandbox"
	"ai-agent-world/store"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "agentworld: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("agentworld", flag.ContinueOnError)
	configPath := fs.String("config", "config.json", "path to JSON config file")
	adminAddr := fs.String("admin", "127.0.0.1:8080", "localhost admin UI listen address (empty disables)")
	startPaused := fs.Bool("paused", false, "start world paused")
	headless := fs.Bool("headless", false, "stream live events to stdout")
	noColor := fs.Bool("no-color", os.Getenv("NO_COLOR") != "", "disable ANSI colors in headless output")
	maxSpend := fs.Float64("max-spend", -1, "override max_spend_usd (0 = unlimited)")
	duration := fs.Duration("duration", 0, "optional run duration limit (e.g. 30m)")
	reset := fs.Bool("reset", false, "remove previous containers/network/state before starting")
	cleanup := fs.Bool("cleanup", false, "remove containers and network on exit")
	buildImages := fs.Bool("build-images", false, "build podman agent and hub images before starting")
	buildOnly := fs.Bool("build-only", false, "build images and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *buildImages || *buildOnly {
		if err := buildContainerImages(context.Background()); err != nil {
			return err
		}
		if *buildOnly {
			return nil
		}
	}

	configExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "config" {
			configExplicit = true
		}
	})

	var cfg config.Config
	var err error
	if configExplicit {
		cfg, err = config.Load(*configPath)
		if err != nil {
			return err
		}
	} else if _, statErr := os.Stat(*configPath); statErr == nil {
		cfg, err = config.Load(*configPath)
		if err != nil {
			return err
		}
	} else {
		cfg = config.DefaultConfig()
	}

	if *maxSpend >= 0 {
		cfg.MaxSpendUSD = *maxSpend
	}

	needsOpenRouter := strings.TrimSpace(cfg.ChronicleModel) != "" || strings.TrimSpace(cfg.SummaryModel) != ""
	for _, ac := range cfg.Agents {
		if !strings.EqualFold(strings.TrimSpace(ac.Backend), "machine") && strings.TrimSpace(ac.BaseURL) == "" && strings.TrimSpace(ac.APIKeyEnv) == "" {
			needsOpenRouter = true
			break
		}
	}
	apiKey := strings.TrimSpace(os.Getenv("OPENROUTER_API_KEY"))
	if needsOpenRouter && len(cfg.Agents) > 0 && apiKey == "" {
		return fmt.Errorf("OPENROUTER_API_KEY is required when OpenRouter agents are configured")
	}

	var baseClient llm.ChatClient
	if apiKey != "" {
		baseClient, err = llm.NewOpenRouterClient(llm.ClientConfig{
			APIKey:   apiKey,
			AppTitle: "ai-agent-world",
			Timeout:  time.Duration(cfg.Async.LLMTimeoutSec) * time.Second,
		})
		if err != nil {
			return err
		}
	}

	spend := newSpendLimiter(cfg.MaxSpendUSD)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	var evStore store.EventStore
	evPath := cfg.ResolvePath(cfg.EventLogPath)
	if evPath != "" {
		evStore, err = store.NewFileStore(evPath, 500)
		if err != nil {
			return err
		}
	} else {
		evStore = store.NewMemoryStore()
	}

	traceDir := cfg.ResolvePath(cfg.LLMTraceDir)

	var h *harness.Harness
	publishUsage := func(id core.AgentID, name string, rec llm.UsageRecord) {
		exceeded := spend.add(id, rec.PromptTokens, rec.CompletionTokens, rec.CachedTokens, rec.TotalTokens, rec.CostUSD)
		if h != nil {
			h.Bus().Publish(core.Event{
				Type:       core.EventLLMUsage,
				ActorID:    id,
				ActorName:  name,
				Scope:      core.ScopePrivate,
				Recipients: []core.AgentID{id},
				Summary:    fmt.Sprintf("%s LLM usage (%s): total=%d cost=$%.6f", name, rec.Model, rec.TotalTokens, rec.CostUSD),
				Data: map[string]any{
					"model":             rec.Model,
					"prompt_tokens":     rec.PromptTokens,
					"completion_tokens": rec.CompletionTokens,
					"cached_tokens":     rec.CachedTokens,
					"total_tokens":      rec.TotalTokens,
					"cost_usd":          rec.CostUSD,
				},
			})
			if rec.CostUSD > 0 {
				h.RecordAgentSpend(id, rec.CostUSD)
			}
		}
		if exceeded {
			fmt.Fprintf(os.Stderr, "agentworld: spend limit reached; shutting down cleanly\n")
			stop()
		}
	}

	var chron *chronicle.Generator
	if strings.TrimSpace(cfg.ChronicleModel) != "" && baseClient != nil {
		chronClient := newTracingClient(baseClient, traceDir, "_chronicle", "chronicle")
		chron, err = chronicle.New(chronicle.Config{
			Client:    chronClient,
			Model:     cfg.ChronicleModel,
			OutputDir: cfg.ResolvePath(cfg.ChronicleDir),
			OnUsage: func(r chronicle.UsageRecord) {
				publishUsage(core.AgentID("_chronicle"), "Chronicle", llm.UsageRecord{
					Model:            r.Model,
					PromptTokens:     r.PromptTokens,
					CompletionTokens: r.CompletionTokens,
					TotalTokens:      r.TotalTokens,
					CostUSD:          r.CostUSD,
				})
			},
		})
		if err != nil {
			return err
		}
	}

	rt := sandbox.NewPodmanRuntime("")
	h, err = harness.New(harness.Options{
		Config:        cfg,
		Runtime:       rt,
		EventStore:    evStore,
		Chronicle:     chron,
		StartPaused:   *startPaused,
		Reset:         *reset,
		CleanupOnExit: *cleanup,
		BeforeCall:    spend.check,
		LogFn: func(format string, args ...any) {
			fmt.Fprintf(os.Stderr, "[agentworld] "+format+"\n", args...)
		},
		IdentityGenerator: func(ictx context.Context, ac config.AgentConfig, takenNames, takenHosts []string) (string, string, string, error) {
			if strings.EqualFold(strings.TrimSpace(ac.Backend), "machine") {
				name := strings.TrimSpace(ac.Name)
				if name == "" {
					name = ac.Slot
				}
				bio := strings.TrimSpace(ac.Bio)
				if bio == "" {
					bio = "Local 1.5B model trained by the lab"
				}
				return name, core.SlugifyHostname(name), bio, nil
			}
			if baseClient == nil {
				return "", "", "", fmt.Errorf("no OpenRouter client")
			}
			ic := newTracingClient(baseClient, traceDir, ac.Slot, "identity")
			id, gerr := llm.GenerateIdentity(ictx, llm.IdentityConfig{
				Client:              ic,
				Model:               ac.Model,
				Persona:             ac.Persona,
				TakenNames:          takenNames,
				TakenHostnames:      takenHosts,
				Temperature:         ac.Temperature,
				MaxCompletionTokens: ac.MaxCompletionTokens,
				ReasoningEffort:     ac.ReasoningEffort,
				OnUsage: func(rec llm.UsageRecord) {
					publishUsage(core.AgentID(ac.Slot), ac.Slot, rec)
				},
			})
			if gerr != nil {
				return "", "", "", gerr
			}
			return id.Name, id.Hostname, id.Bio, nil
		},
		AgentFactory: func(st core.AgentState, ac config.AgentConfig, hubURL string) (agent.Backend, agent.Consolidator, error) {
			if strings.EqualFold(strings.TrimSpace(ac.Backend), "machine") {
				if h == nil || h.Forge() == nil || !cfg.Forge.Enabled {
					return nil, nil, fmt.Errorf("agent %q uses backend 'machine' but forge is not enabled", ac.Slot)
				}
				maxTok := 200
				if ac.MaxCompletionTokens != nil && *ac.MaxCompletionTokens > 0 {
					maxTok = int(*ac.MaxCompletionTokens)
				}
				mb, merr := llm.NewMachineBackend(llm.MachineBackendConfig{
					ChatFn: func(cctx context.Context, msgs []core.ForgeChatMessage, temp *float64, mt int) (core.ForgeChatResponse, error) {
						return h.Forge().Chat(cctx, "active", msgs, temp, mt)
					},
					Name:         st.Name,
					SystemPrompt: ac.SystemPrompt,
					Temperature:  ac.Temperature,
					MaxTokens:    maxTok,
					OnUsage: func(rec llm.UsageRecord) {
						publishUsage(st.ID, st.Name, rec)
					},
				})
				if merr != nil {
					return nil, nil, merr
				}
				return mb, nil, nil
			}

			client := baseClient
			if strings.TrimSpace(ac.BaseURL) != "" || strings.TrimSpace(ac.APIKeyEnv) != "" {
				key := apiKey
				if env := strings.TrimSpace(ac.APIKeyEnv); env != "" {
					key = strings.TrimSpace(os.Getenv(env))
				}
				if key == "" && strings.TrimSpace(ac.BaseURL) != "" {
					key = "local"
				}
				cc, cerr := llm.NewOpenRouterClient(llm.ClientConfig{
					APIKey:   key,
					BaseURL:  ac.BaseURL,
					AppTitle: "ai-agent-world",
					Timeout:  time.Duration(cfg.Async.LLMTimeoutSec) * time.Second,
				})
				if cerr != nil {
					return nil, nil, cerr
				}
				client = cc
			}
			if client == nil {
				return nil, nil, fmt.Errorf("agent %q has no LLM client configured", ac.Slot)
			}

			sysPrompt := strings.TrimSpace(ac.SystemPrompt)
			if sysPrompt == "" {
				sysPrompt = llm.DefaultSystemPrompt(st, hubURL)
			}
			agentClient := newTracingClient(client, traceDir, ac.Slot, "call")
			backend, berr := llm.NewOpenRouterBackend(llm.BackendConfig{
				Client:              agentClient,
				Model:               ac.Model,
				SystemPrompt:        sysPrompt,
				SessionID:           cfg.Runtime.NetworkName + "-" + ac.Slot,
				Tools:               ac.Tools,
				ReasoningEffort:     ac.ReasoningEffort,
				Temperature:         ac.Temperature,
				MaxCompletionTokens: ac.MaxCompletionTokens,
				OnUsage: func(rec llm.UsageRecord) {
					publishUsage(st.ID, st.Name, rec)
				},
			})
			if berr != nil {
				return nil, nil, berr
			}
			var consol agent.Consolidator
			if baseClient != nil && strings.TrimSpace(cfg.SummaryModel) != "" {
				cc := newTracingClient(baseClient, traceDir, ac.Slot, "consolidate")
				consol = llm.NewMemoryConsolidator(cc, cfg.SummaryModel, func(rec llm.UsageRecord) {
					publishUsage(st.ID, st.Name, rec)
				})
			}
			return backend, consol, nil
		},
	})
	if err != nil {
		return err
	}

	if *headless {
		obs := newHeadlessObserver(os.Stdout, *noColor)
		h.Bus().SubscribeAll("headless-observer", obs.Handle)
	}

	if err := h.Start(ctx); err != nil {
		_ = h.Stop()
		return err
	}

	var adminSrv *control.Server
	if strings.TrimSpace(*adminAddr) != "" {
		ctrl := &harnessController{
			h:            h,
			evStore:      evStore,
			spend:        spend,
			hubEnabled:   cfg.Hub.Enabled,
			canChronicle: chron != nil,
			canSave:      cfg.ResolvePath(cfg.StatePath) != "",
		}
		adminSrv, err = control.NewServer(ctrl)
		if err != nil {
			_ = h.Stop()
			return err
		}
		bound, serr := adminSrv.Start(*adminAddr)
		if serr != nil {
			_ = h.Stop()
			return serr
		}
		fmt.Printf("admin UI listening at http://%s\n", bound)
	}

	<-ctx.Done()
	fmt.Println("shutting down...")
	if adminSrv != nil {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = adminSrv.Close(shCtx)
		cancel()
	}
	return h.Stop()
}

func buildContainerImages(ctx context.Context) error {
	for _, spec := range []struct {
		tag  string
		file string
	}{
		{"ai-agent-world/agent:latest", "container/agent/Containerfile"},
		{"ai-agent-world/hub:latest", "container/hub/Containerfile"},
	} {
		fmt.Printf("building %s from %s...\n", spec.tag, spec.file)
		cmd := exec.CommandContext(ctx, "podman", "build", "-t", spec.tag, "-f", spec.file, ".")
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("build %s: %w", spec.tag, err)
		}
	}
	return nil
}

package harness

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"ai-agent-world/chat"
	"ai-agent-world/core"
	"ai-agent-world/forge"
)

func (h *Harness) initForge(saved *core.ForgeState) error {
	fcfg := h.cfg.Forge
	var worker forge.Worker
	provider := strings.ToLower(strings.TrimSpace(fcfg.Provider))
	if provider == "" {
		switch {
		case strings.TrimSpace(fcfg.RunPodEndpointID) != "":
			provider = "runpod"
		case strings.TrimSpace(fcfg.BaseURL) != "":
			provider = "remote"
		default:
			provider = "mock"
		}
	}
	timeout := time.Duration(fcfg.RequestTimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	switch provider {
	case "runpod":
		apiKeyEnv := strings.TrimSpace(fcfg.APIKeyEnv)
		if apiKeyEnv == "" {
			apiKeyEnv = "RUNPOD_API_KEY"
		}
		target := strings.TrimSpace(fcfg.RunPodEndpointID)
		if target == "" {
			target = strings.TrimSpace(fcfg.BaseURL)
		}
		worker = forge.NewRunPodWorker(forge.RunPodConfig{
			EndpointID:   target,
			APIKey:       os.Getenv(apiKeyEnv),
			BaseModel:    fcfg.BaseModel,
			TrainTimeout: timeout,
		})
	case "remote":
		apiKey := ""
		if env := strings.TrimSpace(fcfg.APIKeyEnv); env != "" {
			apiKey = os.Getenv(env)
		}
		worker = forge.NewRemoteWorker(fcfg.BaseURL, apiKey, timeout)
	default:
		worker = forge.NewMockWorker(fcfg.BaseModel)
	}
	if inferURL := strings.TrimSpace(fcfg.InferenceURL); inferURL != "" {
		inferKey := ""
		if env := strings.TrimSpace(fcfg.InferenceAPIKeyEnv); env != "" {
			inferKey = os.Getenv(env)
		}
		inferWorker := forge.NewRemoteWorker(inferURL, inferKey, 2*time.Minute)
		worker = forge.NewHybridWorker(worker, inferWorker, filepath.Join(h.cfg.ForgeDataDir(), "adapters"))
	}

	hubFilesDir := ""
	if h.hubDir != "" {
		hubFilesDir = filepath.Join(h.hubDir, "files")
	}

	periodicHealth := provider != "runpod" || strings.TrimSpace(fcfg.InferenceURL) != ""
	svc, err := forge.NewService(forge.Options{
		Config:         fcfg,
		DataDir:        h.cfg.ForgeDataDir(),
		HubFilesDir:    hubFilesDir,
		Worker:         worker,
		PeriodicHealth: periodicHealth,
		ChargeTreasury: h.ChargeTreasury,
		RefundTreasury: h.RefundTreasury,
		CanPromote: func(actorID core.AgentID) (bool, string) {
			return h.CanPromoteForge(actorID, fcfg.PromoteMinLevel)
		},
		OnEvent: func(actorID core.AgentID, actorName, summary string, data map[string]any) {
			h.bus.Publish(core.Event{
				Type:      core.EventForge,
				ActorID:   actorID,
				ActorName: actorName,
				Scope:     core.ScopeGlobal,
				Summary:   summary,
				Data:      data,
			})
		},
		OnJobDone: func(job core.ForgeJob, ckpt *core.ForgeCheckpoint) {
			if ckpt == nil {
				refund := ""
				if job.CostUSD > 0 {
					refund = fmt.Sprintf(" ($%.4f refunded to treasury)", job.CostUSD)
				}
				msg := fmt.Sprintf("Forge job %s FAILED (%s requested by %s): %s%s", job.ID, job.CheckpointID, job.RequestedBy, job.Error, refund)
				_, _ = h.chat.SendAdminAnnounce("general", msg)
				return
			}
			lossPart := fmt.Sprintf("train_loss=%.4f", ckpt.FinalLoss)
			if len(ckpt.LossHistory) > 1 {
				startL := ckpt.LossHistory[0]
				minL := ckpt.LossHistory[0]
				for _, v := range ckpt.LossHistory[1:] {
					if v < minL {
						minL = v
					}
				}
				lossPart = fmt.Sprintf("train_loss %.4f → %.4f", startL, ckpt.FinalLoss)
				if minL < ckpt.FinalLoss-1e-4 {
					lossPart += fmt.Sprintf(" (min %.4f)", minL)
				}
			}
			if ckpt.EvalLoss > 0 {
				lossPart += fmt.Sprintf(", eval_loss=%.4f", ckpt.EvalLoss)
			}
			msg := fmt.Sprintf("Forge job %s completed: checkpoint %q ready (parent=%s, %d ex, %s, %.1fs, requested by %s).",
				job.ID, ckpt.ID, ckpt.Parent, ckpt.Examples, lossPart, job.DurationSec, job.RequestedBy)
			_, _ = h.chat.SendAdminAnnounce("general", msg)
		},
		OnPromoted: func(checkpointID, actorName, reason string) {
			msg := fmt.Sprintf("Forge deployment: checkpoint %q is now active (promoted by %s).", checkpointID, actorName)
			if reason != "" {
				msg += " Reason: " + reason
			}
			_, _ = h.chat.SendAdminAnnounce("general", msg)
			if ms := strings.TrimSpace(fcfg.MachineSlot); ms != "" {
				_ = h.SendDirective(core.AgentID(ms), fmt.Sprintf("You have been updated to checkpoint %q by %s. Say hello in #general!", checkpointID, actorName))
			}
		},
		OnChanged: func() {
			_ = h.SaveState()
		},
	})
	if err != nil {
		return err
	}
	if saved != nil {
		svc.Restore(saved)
	}
	h.mu.Lock()
	h.forge = svc
	h.mu.Unlock()
	if fcfg.Enabled && h.runCtx != nil {
		svc.Start(h.runCtx)
	}
	return nil
}

// Forge returns the underlying Forge service (may be nil before Start).
func (h *Harness) Forge() *forge.Service {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.forge
}

// ForgeState returns the current Forge state snapshot (disabled struct when nil).
func (h *Harness) ForgeState() core.ForgeState {
	h.mu.RLock()
	f := h.forge
	h.mu.RUnlock()
	if f == nil {
		return core.ForgeState{}
	}
	return f.State()
}

// AdminPromoteCheckpoint promotes checkpointID to active production as the Board/Admin.
func (h *Harness) AdminPromoteCheckpoint(checkpointID, reason string) (core.ForgeState, error) {
	f := h.Forge()
	if f == nil || !h.cfg.Forge.Enabled {
		return core.ForgeState{}, fmt.Errorf("forge is not enabled")
	}
	return f.Promote(chat.AdminAgentID, chat.AdminDisplayName, true, checkpointID, reason)
}

// AdminForgeChat invokes chat inference against checkpointID (or "active") from the Control UI.
func (h *Harness) AdminForgeChat(ctx context.Context, checkpointID string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error) {
	f := h.Forge()
	if f == nil || !h.cfg.Forge.Enabled {
		return core.ForgeChatResponse{}, fmt.Errorf("forge is not enabled")
	}
	return f.Chat(ctx, checkpointID, messages, temp, maxTokens)
}

// AdminForgeComplete invokes raw text completion against checkpointID from the Control UI.
func (h *Harness) AdminForgeComplete(ctx context.Context, checkpointID, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	f := h.Forge()
	if f == nil || !h.cfg.Forge.Enabled {
		return core.ForgeCompleteResponse{}, fmt.Errorf("forge is not enabled")
	}
	return f.Complete(ctx, checkpointID, prompt, temp, maxTokens)
}

// ForgePlotSVG reads a generated loss-curve SVG by filename.
func (h *Harness) ForgePlotSVG(name string) ([]byte, error) {
	f := h.Forge()
	if f == nil {
		return nil, fmt.Errorf("forge is not enabled")
	}
	return f.PlotSVG(name)
}

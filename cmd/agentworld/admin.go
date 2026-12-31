package main

import (
	"context"
	"net"
	"time"

	"ai-agent-world/chat"
	"ai-agent-world/control"
	"ai-agent-world/core"
	"ai-agent-world/harness"
	"ai-agent-world/sandbox"
	"ai-agent-world/store"
)

type harnessController struct {
	h            *harness.Harness
	evStore      store.EventStore
	spend        *spendLimiter
	hubEnabled   bool
	canChronicle bool
	canSave      bool
}

func (c *harnessController) State() control.StateDTO {
	sp, byAgent := c.spend.snapshot()
	rawSouls := c.h.AgentSouls()
	var souls map[core.AgentID]control.SoulDTO
	if len(rawSouls) > 0 {
		souls = make(map[core.AgentID]control.SoulDTO, len(rawSouls))
		for id, info := range rawSouls {
			souls[id] = control.SoulDTO{
				Text:         info.Text,
				UpdatedCycle: info.UpdatedCycle,
				UpdatedAt:    info.UpdatedAt,
				Revisions:    info.Revisions,
			}
		}
	}
	return control.StateDTO{
		Paused:       c.h.Gate().IsPaused(),
		World:        c.h.WorldMeta(),
		Org:          c.h.OrgState(),
		Forge:        c.h.ForgeState(),
		Agents:       c.h.Agents(),
		Souls:        souls,
		Channels:     c.h.Chat().ListChannels(),
		Usage:        byAgent,
		Spend:        sp,
		Hub:          c.h.HubSnapshot(),
		HubEnabled:   c.hubEnabled,
		CanChronicle: c.canChronicle,
		CanSave:      c.canSave,
		ServerTime:   time.Now().UTC(),
	}
}

func (c *harnessController) RecentEvents(limit int) []core.Event {
	if c.evStore == nil {
		return nil
	}
	evs, _ := c.evStore.Recent(limit)
	return evs
}

func (c *harnessController) SubscribeEvents(subID string, fn func(core.Event)) {
	c.h.Bus().SubscribeAll(subID, fn)
}

func (c *harnessController) UnsubscribeEvents(subID string) {
	c.h.Bus().Unsubscribe(subID)
}

func (c *harnessController) ChatMessages(target string, sinceID int64, limit int) []core.Message {
	return c.h.Chat().Read(chat.AdminAgentID, target, sinceID, limit)
}

func (c *harnessController) SendAnnounce(channel, body string) (core.Message, error) {
	return c.h.Chat().SendAdminAnnounce(channel, body)
}

func (c *harnessController) SetWorldGoal(goal string, clearAgentGoals bool) {
	c.h.SetWorldGoalOptions(goal, clearAgentGoals)
}

func (c *harnessController) SetAgentGoal(agentID core.AgentID, goal string) error {
	return c.h.SetAgentGoal(agentID, goal)
}

func (c *harnessController) SetAgentBudget(agentID core.AgentID, budgetUSD, addUSD float64) (core.AgentState, error) {
	return c.h.SetAgentBudget(agentID, budgetUSD, addUSD)
}

func (c *harnessController) ConfigureOrg(enabled bool, companyName string, bossID core.AgentID) (core.OrgState, error) {
	return c.h.AdminConfigureOrg(enabled, companyName, bossID)
}

func (c *harnessController) FundTreasury(addUSD float64, setUSD *float64, note string) (core.OrgState, error) {
	return c.h.AdminFundTreasury(addUSD, setUSD, note)
}

func (c *harnessController) SetOrgMember(targetID core.AgentID, title, level string) (core.OrgState, error) {
	return c.h.AdminSetMemberRole(targetID, title, level)
}

func (c *harnessController) PromoteCheckpoint(checkpointID, reason string) (core.ForgeState, error) {
	return c.h.AdminPromoteCheckpoint(checkpointID, reason)
}

func (c *harnessController) ForgeChat(ctx context.Context, checkpointID string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error) {
	return c.h.AdminForgeChat(ctx, checkpointID, messages, temp, maxTokens)
}

func (c *harnessController) ForgeComplete(ctx context.Context, checkpointID, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	return c.h.AdminForgeComplete(ctx, checkpointID, prompt, temp, maxTokens)
}

func (c *harnessController) ForgePlotSVG(name string) ([]byte, error) {
	return c.h.ForgePlotSVG(name)
}

func (c *harnessController) SendDirective(targetID core.AgentID, text string) error {
	return c.h.SendDirective(targetID, text)
}

func (c *harnessController) AgentStats(ctx context.Context, agentID core.AgentID) (sandbox.ContainerStats, error) {
	return c.h.AgentStats(ctx, agentID)
}

func (c *harnessController) AdminExec(ctx context.Context, agentID core.AgentID, command string, timeout time.Duration) (sandbox.ExecResult, error) {
	return c.h.AdminExec(ctx, agentID, command, timeout)
}

func (c *harnessController) Pause() { c.h.Gate().Pause() }

func (c *harnessController) Resume() { c.h.Gate().Resume() }

func (c *harnessController) PauseAgent(agentID core.AgentID) error {
	return c.h.PauseAgent(agentID)
}

func (c *harnessController) ResumeAgent(agentID core.AgentID) error {
	return c.h.ResumeAgent(agentID)
}

func (c *harnessController) Step(agentID core.AgentID) {
	if agentID == "" {
		c.h.Gate().StepAll()
		return
	}
	c.h.Gate().StepAgent(agentID)
}

func (c *harnessController) SaveState() error { return c.h.SaveState() }

func (c *harnessController) HubSnapshot() core.HubSnapshot { return c.h.HubSnapshot() }

func (c *harnessController) HubDataDir() string { return c.h.HubDataDir() }

func (c *harnessController) DialInternal(ctx context.Context, host string, port int) (net.Conn, error) {
	return c.h.DialInternal(ctx, host, port)
}

func (c *harnessController) ChronicleDir() string { return c.h.ChronicleDir() }

func (c *harnessController) GenerateChronicle(ctx context.Context) (string, string, error) {
	return c.h.GenerateChronicle(ctx)
}

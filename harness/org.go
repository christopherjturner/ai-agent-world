package harness

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"ai-agent-world/agent"
	"ai-agent-world/chat"
	"ai-agent-world/config"
	"ai-agent-world/core"
)

const maxOrgLedgerEntries = 200

func (h *Harness) initOrg(saved *core.OrgState) {
	now := time.Now().UTC()
	cfgByID := make(map[core.AgentID]config.AgentConfig, len(h.cfg.Agents))
	for _, ac := range h.cfg.Agents {
		cfgByID[core.AgentID(ac.Slot)] = ac
	}
	agents := h.Agents()

	h.orgMu.Lock()
	h.orgMembers = make(map[core.AgentID]core.OrgMember, len(agents))
	h.orgNoConfVotes = make(map[core.AgentID]core.AgentID)
	h.orgNextLedgerID = 1

	if saved != nil {
		h.orgEnabled = saved.Enabled
		h.orgCompany = strings.TrimSpace(saved.CompanyName)
		h.orgBossID = saved.BossID
		h.orgTreasuryUSD = saved.TreasuryUSD
		h.orgTotalFundedUSD = saved.TotalFundedUSD
		h.orgLedger = append([]core.TreasuryEntry(nil), saved.Ledger...)
		for _, e := range h.orgLedger {
			if e.ID >= h.orgNextLedgerID {
				h.orgNextLedgerID = e.ID + 1
			}
		}
		for _, m := range saved.Members {
			h.orgMembers[m.AgentID] = m
		}
		for k, v := range saved.NoConfidenceVotes {
			h.orgNoConfVotes[k] = v
		}
	} else {
		h.orgEnabled = h.cfg.Org.Enabled
		h.orgCompany = strings.TrimSpace(h.cfg.Org.CompanyName)
		if h.orgCompany == "" && h.orgEnabled {
			h.orgCompany = h.meta.WorldID
		}
		h.orgTreasuryUSD = h.cfg.Org.TreasuryUSD
		h.orgTotalFundedUSD = h.cfg.Org.TreasuryUSD
		if bs := strings.TrimSpace(h.cfg.Org.BossSlot); bs != "" {
			h.orgBossID = core.AgentID(bs)
		}
	}

	// Ensure every active agent has an org member record.
	for _, a := range agents {
		m, exists := h.orgMembers[a.ID]
		if !exists {
			ac := cfgByID[a.ID]
			title := strings.TrimSpace(ac.Title)
			level, ok := core.NormalizeOrgLevel(ac.Level)
			if a.ID == h.orgBossID {
				if title == "" {
					title = "CEO"
				}
				if !ok {
					level = "exec"
				}
			} else {
				if title == "" {
					title = "Engineer"
				}
				if !ok {
					level = "ic"
				}
			}
			m = core.OrgMember{
				AgentID:   a.ID,
				Name:      a.Name,
				Slot:      a.Slot,
				Title:     title,
				Level:     level,
				UpdatedAt: now,
			}
		}
		m.Name = a.Name
		m.Slot = a.Slot
		m.IsBoss = a.ID == h.orgBossID
		h.orgMembers[a.ID] = m
	}
	h.orgMu.Unlock()
}

func (h *Harness) appendLedgerLocked(kind string, actorID core.AgentID, actorName string, targetID core.AgentID, targetName string, amount float64, note string) {
	entry := core.TreasuryEntry{
		ID:         h.orgNextLedgerID,
		Time:       time.Now().UTC(),
		Kind:       kind,
		ActorID:    actorID,
		ActorName:  actorName,
		TargetID:   targetID,
		TargetName: targetName,
		AmountUSD:  amount,
		Note:       strings.TrimSpace(note),
	}
	h.orgNextLedgerID++
	h.orgLedger = append(h.orgLedger, entry)
	if len(h.orgLedger) > maxOrgLedgerEntries {
		h.orgLedger = append([]core.TreasuryEntry(nil), h.orgLedger[len(h.orgLedger)-maxOrgLedgerEntries:]...)
	}
}

// OrgState returns the live org chart enriched with agent spend, budget, and status.
func (h *Harness) OrgState() core.OrgState {
	agents := h.Agents()
	byID := make(map[core.AgentID]core.AgentState, len(agents))
	for _, a := range agents {
		byID[a.ID] = a
	}

	h.orgMu.Lock()
	members := make([]core.OrgMember, 0, len(byID))
	for _, a := range agents {
		m, ok := h.orgMembers[a.ID]
		if !ok {
			m = core.OrgMember{
				AgentID: a.ID,
				Title:   "Engineer",
				Level:   "ic",
			}
			if a.ID == h.orgBossID {
				m.Title = "CEO"
				m.Level = "exec"
			}
		}
		m.Name = a.Name
		m.Slot = a.Slot
		m.IsBoss = a.ID == h.orgBossID
		m.SpentUSD = a.SpentUSD
		m.BudgetUSD = a.BudgetUSD
		m.Paused = a.Paused
		m.Status = a.Status
		members = append(members, m)
	}
	var votes map[core.AgentID]core.AgentID
	if len(h.orgNoConfVotes) > 0 {
		votes = make(map[core.AgentID]core.AgentID, len(h.orgNoConfVotes))
		for k, v := range h.orgNoConfVotes {
			votes[k] = v
		}
	}
	ledger := append([]core.TreasuryEntry(nil), h.orgLedger...)
	st := core.OrgState{
		Enabled:           h.orgEnabled,
		CompanyName:       h.orgCompany,
		BossID:            h.orgBossID,
		TreasuryUSD:       h.orgTreasuryUSD,
		TotalFundedUSD:    h.orgTotalFundedUSD,
		Members:           members,
		Ledger:            ledger,
		NoConfidenceVotes: votes,
	}
	h.orgMu.Unlock()

	sort.Slice(st.Members, func(i, j int) bool {
		if st.Members[i].IsBoss != st.Members[j].IsBoss {
			return st.Members[i].IsBoss
		}
		ri, _ := core.OrgLevelRank(st.Members[i].Level)
		rj, _ := core.OrgLevelRank(st.Members[j].Level)
		if ri != rj {
			return ri > rj
		}
		return strings.ToLower(st.Members[i].Name) < strings.ToLower(st.Members[j].Name)
	})
	return st
}

func (h *Harness) syncHubOrg() {
	if !h.cfg.Hub.Enabled || h.hubDir == "" {
		return
	}
	if err := os.MkdirAll(h.hubDir, 0o755); err != nil {
		return
	}
	data, err := json.MarshalIndent(h.OrgState(), "", "  ")
	if err != nil {
		return
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(h.hubDir, ".org-*.json.tmp")
	if err != nil {
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return
	}
	_ = tmp.Sync()
	_ = tmp.Close()
	_ = os.Rename(tmpPath, filepath.Join(h.hubDir, "org.json"))
}

func (h *Harness) resolveOrgAgent(ref string) (core.AgentID, string, error) {
	key := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(ref)), "@")
	if key == "" {
		return "", "", fmt.Errorf("target agent is required")
	}
	for _, a := range h.Agents() {
		if strings.ToLower(string(a.ID)) == key ||
			strings.ToLower(a.Slot) == key ||
			strings.ToLower(a.Name) == key ||
			strings.ToLower(a.Hostname) == key {
			return a.ID, a.Name, nil
		}
	}
	return "", "", fmt.Errorf("agent %q not found", ref)
}

func (h *Harness) publishOrgEvent(actorID core.AgentID, actorName, summary string, data map[string]any) {
	h.bus.Publish(core.Event{
		Type:      core.EventOrgUpdated,
		ActorID:   actorID,
		ActorName: actorName,
		Scope:     core.ScopeGlobal,
		Summary:   summary,
		Data:      data,
	})
}

func (h *Harness) commitOrgChange() {
	_ = h.SaveState()
	h.syncHubOrg()
}

// AdminConfigureOrg updates org enabled state, company name, and appointed Boss.
func (h *Harness) AdminConfigureOrg(enabled bool, companyName string, bossID core.AgentID) (core.OrgState, error) {
	var bossName string
	if bossID != "" {
		var err error
		bossID, bossName, err = h.resolveOrgAgent(string(bossID))
		if err != nil {
			return core.OrgState{}, err
		}
	}
	now := time.Now().UTC()
	h.orgMu.Lock()
	oldBoss := h.orgBossID
	h.orgEnabled = enabled
	h.orgCompany = strings.TrimSpace(companyName)
	h.orgBossID = bossID
	if bossID != oldBoss {
		clear(h.orgNoConfVotes)
	}
	if bossID != "" {
		m := h.orgMembers[bossID]
		m.AgentID = bossID
		m.Name = bossName
		m.IsBoss = true
		if m.Title == "" || (bossID != oldBoss && strings.EqualFold(m.Title, "Engineer")) {
			m.Title = "CEO"
		}
		if r, ok := core.OrgLevelRank(m.Level); !ok || r < 5 {
			m.Level = "exec"
		}
		m.UpdatedAt = now
		h.orgMembers[bossID] = m
	}
	if oldBoss != "" && oldBoss != bossID {
		if m, ok := h.orgMembers[oldBoss]; ok {
			m.IsBoss = false
			m.UpdatedAt = now
			h.orgMembers[oldBoss] = m
		}
	}
	note := fmt.Sprintf("enabled=%v company=%q boss=%s", enabled, h.orgCompany, bossName)
	h.appendLedgerLocked("org_config", chat.AdminAgentID, chat.AdminDisplayName, bossID, bossName, 0, note)
	h.orgMu.Unlock()

	h.publishOrgEvent(chat.AdminAgentID, chat.AdminDisplayName, fmt.Sprintf("org updated: %s", note), map[string]any{
		"enabled": enabled, "company_name": strings.TrimSpace(companyName), "boss_id": bossID,
	})
	if bossID != "" && bossID != oldBoss {
		_ = h.SendDirective(bossID, fmt.Sprintf("Board update: you are now the Boss of %s. Use the 'org' tool to manage budgets, roles, and team staffing.", strings.TrimSpace(companyName)))
	}
	h.commitOrgChange()
	return h.OrgState(), nil
}

// AdminFundTreasury adds to or sets the company USD treasury balance.
func (h *Harness) AdminFundTreasury(addUSD float64, setUSD *float64, note string) (core.OrgState, error) {
	if math.IsNaN(addUSD) || math.IsInf(addUSD, 0) || addUSD < 0 {
		return core.OrgState{}, fmt.Errorf("add_usd must be a finite non-negative number")
	}
	if setUSD != nil && (math.IsNaN(*setUSD) || math.IsInf(*setUSD, 0) || *setUSD < 0) {
		return core.OrgState{}, fmt.Errorf("set_usd must be a finite non-negative number")
	}
	note = strings.TrimSpace(note)

	h.orgMu.Lock()
	var delta float64
	if setUSD != nil {
		delta = *setUSD - h.orgTreasuryUSD
		h.orgTreasuryUSD = *setUSD
		if delta > 0 {
			h.orgTotalFundedUSD += delta
		}
	} else {
		delta = addUSD
		h.orgTreasuryUSD += addUSD
		h.orgTotalFundedUSD += addUSD
	}
	newBal := h.orgTreasuryUSD
	bossID := h.orgBossID
	h.appendLedgerLocked("fund_treasury", chat.AdminAgentID, chat.AdminDisplayName, "", "", delta, note)
	h.orgMu.Unlock()

	summary := fmt.Sprintf("board updated treasury to $%.4f", newBal)
	if delta > 0 {
		summary = fmt.Sprintf("board funded treasury +$%.4f (balance $%.4f)", delta, newBal)
	}
	if note != "" {
		summary += " — " + note
	}
	h.publishOrgEvent(chat.AdminAgentID, chat.AdminDisplayName, summary, map[string]any{
		"delta_usd": delta, "treasury_usd": newBal, "note": note,
	})
	if bossID != "" && delta > 0 {
		msg := fmt.Sprintf("Board funded the company treasury +$%.4f (balance now $%.4f).", delta, newBal)
		if note != "" {
			msg += " Note: " + note
		}
		_ = h.SendDirective(bossID, msg)
	}
	h.commitOrgChange()
	return h.OrgState(), nil
}

// AdminSetMemberRole overrides an agent's org title and/or level.
func (h *Harness) AdminSetMemberRole(targetID core.AgentID, title, level string) (core.OrgState, error) {
	resolvedID, targetName, err := h.resolveOrgAgent(string(targetID))
	if err != nil {
		return core.OrgState{}, err
	}
	normLevel := ""
	if strings.TrimSpace(level) != "" {
		var ok bool
		normLevel, ok = core.NormalizeOrgLevel(level)
		if !ok {
			return core.OrgState{}, fmt.Errorf("invalid level %q (use intern, ic, senior, lead, exec)", level)
		}
	}
	title = strings.TrimSpace(title)
	now := time.Now().UTC()

	h.orgMu.Lock()
	m := h.orgMembers[resolvedID]
	m.AgentID = resolvedID
	m.Name = targetName
	if title != "" {
		m.Title = title
	}
	if normLevel != "" {
		m.Level = normLevel
	}
	m.UpdatedAt = now
	h.orgMembers[resolvedID] = m
	note := fmt.Sprintf("title=%q level=%s", m.Title, m.Level)
	h.appendLedgerLocked("admin_set_role", chat.AdminAgentID, chat.AdminDisplayName, resolvedID, targetName, 0, note)
	h.orgMu.Unlock()

	h.publishOrgEvent(chat.AdminAgentID, chat.AdminDisplayName, fmt.Sprintf("board set role for %s: %s (%s)", targetName, m.Title, m.Level), map[string]any{
		"target_id": resolvedID, "title": m.Title, "level": m.Level,
	})
	_ = h.SendDirective(resolvedID, fmt.Sprintf("Board update: your role is now %s (%s).", m.Title, m.Level))
	h.commitOrgChange()
	return h.OrgState(), nil
}

// ExecuteOrgAction runs an agent-invoked 'org' tool action.
func (h *Harness) ExecuteOrgAction(actorID core.AgentID, act agent.Action) (string, error) {
	sub := strings.ToLower(strings.TrimSpace(act.SubAction))
	if sub == "status" {
		return h.formatOrgStatus(actorID), nil
	}

	actorName := h.agentName(actorID)
	h.orgMu.Lock()
	enabled := h.orgEnabled
	bossID := h.orgBossID
	h.orgMu.Unlock()
	if !enabled {
		return "", fmt.Errorf("org mode is not enabled in this world")
	}

	switch sub {
	case "allocate_budget":
		if actorID != bossID {
			return "", fmt.Errorf("only the Boss can allocate treasury budgets")
		}
		targetID, targetName, err := h.resolveOrgAgent(act.Target)
		if err != nil {
			return "", err
		}
		amt := act.AmountUSD
		if math.IsNaN(amt) || math.IsInf(amt, 0) || amt <= 0 {
			return "", fmt.Errorf("amount_usd must be a positive finite number")
		}

		// Deduct under orgMu, release before calling SetAgentBudget, refund on error.
		h.orgMu.Lock()
		if amt > h.orgTreasuryUSD+1e-9 {
			avail := h.orgTreasuryUSD
			h.orgMu.Unlock()
			return "", fmt.Errorf("insufficient treasury: requested $%.4f, available $%.4f", amt, avail)
		}
		h.orgTreasuryUSD = max(0, h.orgTreasuryUSD-amt)
		h.orgMu.Unlock()

		st, err := h.SetAgentBudget(targetID, 0, amt)
		if err != nil {
			h.orgMu.Lock()
			h.orgTreasuryUSD += amt
			h.orgMu.Unlock()
			return "", err
		}

		reason := strings.TrimSpace(act.Reason)
		h.orgMu.Lock()
		h.appendLedgerLocked("allocate_budget", actorID, actorName, targetID, targetName, amt, reason)
		rem := h.orgTreasuryUSD
		h.orgMu.Unlock()

		summary := fmt.Sprintf("%s allocated $%.4f to %s (treasury left: $%.4f)", actorName, amt, targetName, rem)
		if reason != "" {
			summary += " — " + reason
		}
		h.publishOrgEvent(actorID, actorName, summary, map[string]any{
			"action": "allocate_budget", "target_id": targetID, "amount_usd": amt, "treasury_usd": rem, "reason": reason,
		})
		dirMsg := fmt.Sprintf("Treasury allocation: +$%.4f from %s (your budget is now $%.4f).", amt, actorName, st.BudgetUSD)
		if reason != "" {
			dirMsg += " Reason: " + reason
		}
		_ = h.SendDirective(targetID, dirMsg)
		h.commitOrgChange()
		return fmt.Sprintf("Allocated $%.4f to %s (their budget: $%.4f/$%.4f). Treasury remaining: $%.4f.", amt, targetName, st.SpentUSD, st.BudgetUSD, rem), nil

	case "set_role":
		if actorID != bossID {
			return "", fmt.Errorf("only the Boss can change roles or promote/demote agents")
		}
		targetID, targetName, err := h.resolveOrgAgent(act.Target)
		if err != nil {
			return "", err
		}
		newTitle := strings.TrimSpace(act.Title)
		newLevel := ""
		if strings.TrimSpace(act.Level) != "" {
			var ok bool
			newLevel, ok = core.NormalizeOrgLevel(act.Level)
			if !ok {
				return "", fmt.Errorf("invalid level %q (use intern, ic, senior, lead, exec)", act.Level)
			}
		}
		if newTitle == "" && newLevel == "" && strings.TrimSpace(act.Goal) == "" {
			return "", fmt.Errorf("provide at least one of title, level, or goal")
		}

		now := time.Now().UTC()
		h.orgMu.Lock()
		m := h.orgMembers[targetID]
		oldLevel := m.Level
		oldRank, _ := core.OrgLevelRank(oldLevel)
		if newTitle != "" {
			m.Title = newTitle
		}
		if newLevel != "" {
			m.Level = newLevel
		}
		newRank, _ := core.OrgLevelRank(m.Level)
		m.AgentID = targetID
		m.Name = targetName
		m.UpdatedAt = now
		h.orgMembers[targetID] = m

		kind := "role_updated"
		verb := "updated role for"
		if newLevel != "" && oldLevel != "" {
			if newRank > oldRank {
				kind = "promote"
				verb = "promoted"
			} else if newRank < oldRank {
				kind = "demote"
				verb = "demoted"
			}
		}
		reason := strings.TrimSpace(act.Reason)
		note := fmt.Sprintf("%s (%s)", m.Title, m.Level)
		if reason != "" {
			note += " — " + reason
		}
		h.appendLedgerLocked(kind, actorID, actorName, targetID, targetName, 0, note)
		finalTitle, finalLevel := m.Title, m.Level
		h.orgMu.Unlock()

		if goal := strings.TrimSpace(act.Goal); goal != "" {
			if err := h.SetAgentGoal(targetID, goal); err != nil {
				return "", err
			}
		}
		summary := fmt.Sprintf("%s %s %s to %s (%s)", actorName, verb, targetName, finalTitle, finalLevel)
		if reason != "" {
			summary += " — " + reason
		}
		h.publishOrgEvent(actorID, actorName, summary, map[string]any{
			"action": kind, "target_id": targetID, "title": finalTitle, "level": finalLevel, "reason": reason,
		})
		dirMsg := fmt.Sprintf("Org update from %s: your role is now %s (%s).", actorName, finalTitle, finalLevel)
		if g := strings.TrimSpace(act.Goal); g != "" {
			dirMsg += " New goal: " + g
		}
		if reason != "" {
			dirMsg += " Reason: " + reason
		}
		_ = h.SendDirective(targetID, dirMsg)
		h.commitOrgChange()
		return fmt.Sprintf("Updated %s: %s (%s).", targetName, finalTitle, finalLevel), nil

	case "pause_agent":
		if actorID != bossID {
			return "", fmt.Errorf("only the Boss can pause agents")
		}
		targetID, targetName, err := h.resolveOrgAgent(act.Target)
		if err != nil {
			return "", err
		}
		if targetID == actorID {
			return "", fmt.Errorf("you cannot pause yourself")
		}
		if err := h.PauseAgent(targetID); err != nil {
			return "", err
		}
		reason := strings.TrimSpace(act.Reason)
		h.orgMu.Lock()
		h.appendLedgerLocked("pause_agent", actorID, actorName, targetID, targetName, 0, reason)
		h.orgMu.Unlock()
		summary := fmt.Sprintf("%s paused %s", actorName, targetName)
		if reason != "" {
			summary += " — " + reason
		}
		h.publishOrgEvent(actorID, actorName, summary, map[string]any{
			"action": "pause_agent", "target_id": targetID, "reason": reason,
		})
		h.commitOrgChange()
		return fmt.Sprintf("Paused %s.", targetName), nil

	case "resume_agent":
		if actorID != bossID {
			return "", fmt.Errorf("only the Boss can resume agents")
		}
		targetID, targetName, err := h.resolveOrgAgent(act.Target)
		if err != nil {
			return "", err
		}
		if err := h.ResumeAgent(targetID); err != nil {
			return "", err
		}
		reason := strings.TrimSpace(act.Reason)
		h.orgMu.Lock()
		h.appendLedgerLocked("resume_agent", actorID, actorName, targetID, targetName, 0, reason)
		h.orgMu.Unlock()
		summary := fmt.Sprintf("%s resumed %s", actorName, targetName)
		if reason != "" {
			summary += " — " + reason
		}
		h.publishOrgEvent(actorID, actorName, summary, map[string]any{
			"action": "resume_agent", "target_id": targetID, "reason": reason,
		})
		h.commitOrgChange()
		return fmt.Sprintf("Resumed %s.", targetName), nil

	case "transfer_boss":
		if actorID != bossID {
			return "", fmt.Errorf("only the Boss can transfer leadership")
		}
		targetID, targetName, err := h.resolveOrgAgent(act.Target)
		if err != nil {
			return "", err
		}
		if targetID == actorID {
			return "", fmt.Errorf("you are already the Boss")
		}
		reason := strings.TrimSpace(act.Reason)
		now := time.Now().UTC()
		h.orgMu.Lock()
		h.orgBossID = targetID
		clear(h.orgNoConfVotes)
		if oldM, ok := h.orgMembers[actorID]; ok {
			oldM.IsBoss = false
			oldM.UpdatedAt = now
			h.orgMembers[actorID] = oldM
		}
		newM := h.orgMembers[targetID]
		newM.AgentID = targetID
		newM.Name = targetName
		newM.IsBoss = true
		if r, ok := core.OrgLevelRank(newM.Level); !ok || r < 5 {
			newM.Level = "exec"
		}
		newM.UpdatedAt = now
		h.orgMembers[targetID] = newM
		h.appendLedgerLocked("transfer_boss", actorID, actorName, targetID, targetName, 0, reason)
		h.orgMu.Unlock()

		summary := fmt.Sprintf("%s transferred Boss role to %s", actorName, targetName)
		if reason != "" {
			summary += " — " + reason
		}
		h.publishOrgEvent(actorID, actorName, summary, map[string]any{
			"action": "transfer_boss", "from_id": actorID, "target_id": targetID, "reason": reason,
		})
		_ = h.SendDirective(targetID, fmt.Sprintf("%s transferred the Boss role to you. You now control the treasury and org chart.", actorName))
		h.commitOrgChange()
		return fmt.Sprintf("Transferred Boss role to %s.", targetName), nil

	case "vote_no_confidence":
		if actorID == bossID {
			return "", fmt.Errorf("the Boss cannot cast a no-confidence vote")
		}
		targetID, targetName, err := h.resolveOrgAgent(act.Target)
		if err != nil {
			return "", err
		}
		if targetID == bossID {
			return "", fmt.Errorf("pick a replacement candidate other than the current Boss")
		}
		activeAgents := h.Agents()
		n := len(activeAgents)
		nonBosses := n - 1
		if bossID == "" {
			nonBosses = n
		}
		reason := strings.TrimSpace(act.Reason)

		h.orgMu.Lock()
		if h.orgNoConfVotes == nil {
			h.orgNoConfVotes = make(map[core.AgentID]core.AgentID)
		}
		h.orgNoConfVotes[actorID] = targetID
		votesForTarget := 0
		for _, cand := range h.orgNoConfVotes {
			if cand == targetID {
				votesForTarget++
			}
		}
		passed := n >= 3 && votesForTarget*2 > nonBosses
		h.appendLedgerLocked("vote_no_confidence", actorID, actorName, targetID, targetName, 0, reason)
		var oldBossID core.AgentID
		if passed {
			oldBossID = h.orgBossID
			h.orgBossID = targetID
			clear(h.orgNoConfVotes)
			now := time.Now().UTC()
			if oldBossID != "" {
				if m, ok := h.orgMembers[oldBossID]; ok {
					m.IsBoss = false
					m.UpdatedAt = now
					h.orgMembers[oldBossID] = m
				}
			}
			newM := h.orgMembers[targetID]
			newM.AgentID = targetID
			newM.Name = targetName
			newM.IsBoss = true
			if r, ok := core.OrgLevelRank(newM.Level); !ok || r < 5 {
				newM.Level = "exec"
			}
			newM.UpdatedAt = now
			h.orgMembers[targetID] = newM
			h.appendLedgerLocked("coup_succeeded", actorID, actorName, targetID, targetName, 0, fmt.Sprintf("%d/%d non-boss votes", votesForTarget, nonBosses))
		}
		h.orgMu.Unlock()

		if passed {
			summary := fmt.Sprintf("no-confidence vote PASSED (%d/%d): %s is now Boss", votesForTarget, nonBosses, targetName)
			h.publishOrgEvent(actorID, actorName, summary, map[string]any{
				"action": "coup_succeeded", "old_boss_id": oldBossID, "new_boss_id": targetID, "votes": votesForTarget, "non_bosses": nonBosses,
			})
			_ = h.SendDirective("", fmt.Sprintf("No-confidence vote passed (%d/%d non-boss votes): %s is now the Boss!", votesForTarget, nonBosses, targetName))
			h.commitOrgChange()
			return fmt.Sprintf("No-confidence vote PASSED (%d/%d): %s is now the Boss.", votesForTarget, nonBosses, targetName), nil
		}

		needed := (nonBosses / 2) + 1
		if n < 3 {
			return fmt.Sprintf("Recorded vote for %s (%d votes; at least 3 active agents required to pass a vote).", targetName, votesForTarget), nil
		}
		h.publishOrgEvent(actorID, actorName, fmt.Sprintf("%s voted no-confidence for %s (%d/%d needed)", actorName, targetName, votesForTarget, needed), map[string]any{
			"action": "vote_no_confidence", "target_id": targetID, "votes": votesForTarget, "needed": needed,
		})
		h.commitOrgChange()
		return fmt.Sprintf("Recorded no-confidence vote for %s (%d/%d needed to pass).", targetName, votesForTarget, needed), nil

	default:
		return "", fmt.Errorf("unknown org action %q", act.SubAction)
	}
}

func (h *Harness) formatOrgStatus(viewerID core.AgentID) string {
	st := h.OrgState()
	if !st.Enabled {
		return "Org mode is currently disabled."
	}
	var b strings.Builder
	company := st.CompanyName
	if company == "" {
		company = "(unnamed company)"
	}
	fmt.Fprintf(&b, "Company: %s\n", company)
	fmt.Fprintf(&b, "Treasury: $%.4f unallocated ($%.4f total funded)\n", st.TreasuryUSD, st.TotalFundedUSD)
	bossName := "(none)"
	names := make(map[core.AgentID]string, len(st.Members))
	for _, m := range st.Members {
		names[m.AgentID] = m.Name
		if m.IsBoss {
			bossName = m.Name
		}
	}
	fmt.Fprintf(&b, "Boss: %s", bossName)
	if viewerID != "" && viewerID == st.BossID {
		b.WriteString(" (YOU)")
	}
	b.WriteString("\n\nRoster:\n")
	for _, m := range st.Members {
		roleTag := fmt.Sprintf("%s [%s]", m.Title, m.Level)
		if m.IsBoss {
			roleTag += " *BOSS*"
		}
		budgetStr := fmt.Sprintf("$%.4f spent (unlimited)", m.SpentUSD)
		if m.BudgetUSD > 0 {
			budgetStr = fmt.Sprintf("$%.4f / $%.4f", m.SpentUSD, m.BudgetUSD)
		}
		stateStr := string(m.Status)
		if m.Paused {
			stateStr = "paused"
		}
		fmt.Fprintf(&b, "- %s (%s) — %s | budget: %s | status: %s\n", m.Name, m.AgentID, roleTag, budgetStr, stateStr)
	}
	if len(st.NoConfidenceVotes) > 0 {
		b.WriteString("\nActive no-confidence votes:\n")
		voters := make([]core.AgentID, 0, len(st.NoConfidenceVotes))
		for v := range st.NoConfidenceVotes {
			voters = append(voters, v)
		}
		sort.Slice(voters, func(i, j int) bool { return voters[i] < voters[j] })
		for _, v := range voters {
			cand := st.NoConfidenceVotes[v]
			vn := names[v]
			if vn == "" {
				vn = string(v)
			}
			cn := names[cand]
			if cn == "" {
				cn = string(cand)
			}
			fmt.Fprintf(&b, "- %s -> %s\n", vn, cn)
		}
	}
	if len(st.Ledger) > 0 {
		b.WriteString("\nRecent ledger:\n")
		start := max(0, len(st.Ledger)-10)
		for _, e := range st.Ledger[start:] {
			amt := ""
			if e.AmountUSD != 0 {
				amt = fmt.Sprintf(" $%.4f", e.AmountUSD)
			}
			target := ""
			if e.TargetName != "" {
				target = " -> " + e.TargetName
			}
			note := ""
			if e.Note != "" {
				note = " (" + e.Note + ")"
			}
			fmt.Fprintf(&b, "- [%s] %s %s%s%s%s\n", e.Time.Format("15:04:05"), e.Kind, e.ActorName, target, amt, note)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

// ChargeTreasury atomically deducts amountUSD from the company treasury when Org mode is enabled.
func (h *Harness) ChargeTreasury(actorID core.AgentID, actorName string, amountUSD float64, note string) error {
	if amountUSD <= 0 {
		return nil
	}
	h.orgMu.Lock()
	if !h.orgEnabled {
		h.orgMu.Unlock()
		return nil
	}
	if amountUSD > h.orgTreasuryUSD+1e-9 {
		avail := h.orgTreasuryUSD
		h.orgMu.Unlock()
		return fmt.Errorf("insufficient treasury for Forge run: cost $%.4f, available $%.4f", amountUSD, avail)
	}
	h.orgTreasuryUSD = max(0, h.orgTreasuryUSD-amountUSD)
	rem := h.orgTreasuryUSD
	h.appendLedgerLocked("forge_train", actorID, actorName, "", "", amountUSD, note)
	h.orgMu.Unlock()

	h.publishOrgEvent(actorID, actorName, fmt.Sprintf("%s spent $%.4f from treasury on Forge (left: $%.4f)", actorName, amountUSD, rem), map[string]any{
		"action": "forge_train", "amount_usd": amountUSD, "treasury_usd": rem, "note": note,
	})
	h.commitOrgChange()
	return nil
}

// RefundTreasury restores amountUSD to the company treasury when Org mode is enabled.
func (h *Harness) RefundTreasury(actorID core.AgentID, actorName string, amountUSD float64, note string) {
	if amountUSD <= 0 {
		return
	}
	h.orgMu.Lock()
	if !h.orgEnabled {
		h.orgMu.Unlock()
		return
	}
	h.orgTreasuryUSD += amountUSD
	rem := h.orgTreasuryUSD
	h.appendLedgerLocked("forge_refund", actorID, actorName, "", "", amountUSD, note)
	h.orgMu.Unlock()

	h.publishOrgEvent(actorID, actorName, fmt.Sprintf("refunded $%.4f to treasury (balance: $%.4f)", amountUSD, rem), map[string]any{
		"action": "forge_refund", "amount_usd": amountUSD, "treasury_usd": rem, "note": note,
	})
	h.commitOrgChange()
}

// CanPromoteForge checks whether actorID is permitted to promote a Forge checkpoint in Org mode.
func (h *Harness) CanPromoteForge(actorID core.AgentID, minLevel string) (bool, string) {
	minRank, ok := core.OrgLevelRank(minLevel)
	if !ok {
		minRank = 4 // lead
		minLevel = "lead"
	}
	h.orgMu.Lock()
	defer h.orgMu.Unlock()
	if !h.orgEnabled {
		return true, ""
	}
	if actorID != "" && actorID == h.orgBossID {
		return true, ""
	}
	m, exists := h.orgMembers[actorID]
	if !exists {
		return false, fmt.Sprintf("requires Boss or level %s+", minLevel)
	}
	rank, _ := core.OrgLevelRank(m.Level)
	if rank >= minRank {
		return true, ""
	}
	return false, fmt.Sprintf("requires Boss or level %s+ (you are %s)", minLevel, m.Level)
}

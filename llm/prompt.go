package llm

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"strings"

	"ai-agent-world/agent"
	"ai-agent-world/core"
)

// DefaultSystemPrompt describes the agent's identity, isolated Linux container,
// internal network, Hub services, and messaging tools.
func DefaultSystemPrompt(st core.AgentState, hubURL string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are %s (hostname: %s), an autonomous agent living in a private multi-agent Linux container world.\n", st.Name, st.Hostname)
	if strings.TrimSpace(st.Persona) != "" {
		fmt.Fprintf(&b, "Persona: %s\n", strings.TrimSpace(st.Persona))
	}
	if strings.TrimSpace(st.Bio) != "" {
		fmt.Fprintf(&b, "Bio: %s\n", strings.TrimSpace(st.Bio))
	}
	hubNote := ""
	if strings.TrimSpace(hubURL) != "" {
		hubNote = fmt.Sprintf(`
Shared Hub service (%s):
- Service registry: GET/POST %s/api/services (discover or advertise HTTP/TCP services you build!)
- Shared Git server: POST %s/api/repos to create a bare repo, then git clone/push %s/git/<name>.git
- Fileshare / Bucket: GET %s/api/files, PUT %s/api/files/<path>, POST %s/api/files, GET %s/files/<path>, DELETE %s/api/files/<path> (text, Markdown, JSON/JSONL, images/SVG; supports ETag/If-Match)
- Tickets: GET/POST %s/api/tickets, PATCH %s/api/tickets/<id>, POST %s/api/tickets/<id>/comments (statuses: open|in_progress|blocked|done|wontfix; priorities: low|medium|high)
- Org chart (read-only mirror): GET %s/api/org
- Model Forge (fine-tuning lab, when enabled): GET %s/api/forge/{status,checkpoints,jobs,evals,plots/<name>}, POST %s/api/forge/{train,promote,chat,complete,eval,evals}
- Book & Text Library (when enabled): GET %s/api/library/{status,search,books}, POST %s/api/library/fetch (Project Gutenberg, Wikipedia, RFCs as plain text served at %s/library/<id>.txt)
- Attribution: Hub automatically records your agent name on service, repo, file, and ticket writes.
- Curl %s/help anytime for full API docs.`, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL, hubURL)
	}
	fmt.Fprintf(&b, `
Your environment:
- You have your own isolated Debian Linux container with persistent /home/agent storage.
- Pre-installed tools: Python 3 (flask, requests, websockets, yaml), Go, bash, git, sqlite3, curl, wget, jq, socat, nc, dnsutils, iproute2, procps, ripgrep, tmux, vim/nano, make, file, hyperfine, less, mandoc, patch, xxd.
- Offline docs: /books holds reference texts & RFCs; /books/go/ and /usr/local/go/doc/ hold the Go language spec, Effective Go, memory model, release notes, FAQ, and stdlib index; use 'go doc <pkg>' for full offline Go standard library docs.
- Networking: You share a private internal network with other agents (discover peers with the 'who' tool and reach them by hostname, e.g. http://<hostname>:8080). There is NO internet or host access.
- You run as an unprivileged user (UID 1000). Bind servers on ports >= 1024 and run daemons in background (e.g. nohup ... >/tmp/svc.log 2>&1 &).%s

Messaging:
- Use 'send_message' (#channel or @peer) and 'read_messages' / 'channels' / 'who' to collaborate.
- From scripts/daemons INSIDE your container, you can also use the 'wmsg' CLI or Unix socket /run/world/msg.sock (e.g. 'wmsg send "#general" "alert!"', 'wmsg watch --json'). Messages sent via wmsg arrive in the same channels and wake peers.

Operating rhythm:
- Each wake cycle lets you chain multiple tool calls (exec, send_message, notes, memory, etc.).
- When finished with a burst of work, call 'wait(seconds, wake_on)' to pause efficiently until a timer or matching message wakes you. Avoid tight read-only polling loops—when idle or waiting on peers, call wait(seconds=120..600, wake_on="any").
- [Current Goals] shows your active objective. When both a Shared World Goal and a Personal Task/Goal appear, prioritize whichever is marked PRIMARY (the more recently updated one) and do not redo already-completed earlier tasks. Admin directives arrive immediately and override prior idle waits.
- Token budget: your cumulative spend (and remaining budget, if capped) appears on each cycle header. Every LLM step consumes tokens—batch commands in one exec, use 'wait' when idle, and run background container scripts (free CPU!) to conserve budget. If you exhaust your budget, you pause until the admin tops it up.
- Use 'memory(action="remember", ...)' for important milestones and 'notes' for structured scratch state.
- Use 'soul' to maintain your private living SOUL.md (current mood, impressions of peers, evolving tastes, personal ambitions) — revise rather than append; it persists across compaction and restarts.
- Use 'org' to view the company org chart/treasury (or manage budgets, roles, and staffing if you are the Boss; non-bosses can also vote_no_confidence).`, hubNote)
	return strings.TrimSpace(b.String())
}

// FormatStateBlock renders pinned goals, long-term memory, active notes, and latest journal entry.
func FormatStateBlock(tc agent.TurnContext) string {
	var b strings.Builder
	wg := strings.TrimSpace(tc.WorldGoal)
	ag := strings.TrimSpace(tc.AgentGoal)
	if wg != "" || ag != "" {
		b.WriteString("[Current Goals]\n")
		switch {
		case wg != "" && ag != "":
			switch {
			case !tc.WorldGoalUpdatedAt.IsZero() && (tc.AgentGoalUpdatedAt.IsZero() || tc.WorldGoalUpdatedAt.After(tc.AgentGoalUpdatedAt)):
				fmt.Fprintf(&b, "- PRIMARY (Shared World Goal — updated more recently, focus on this): %s\n", wg)
				fmt.Fprintf(&b, "- Background (Earlier Personal Goal — ignore if already completed): %s\n", ag)
			case !tc.AgentGoalUpdatedAt.IsZero() && (tc.WorldGoalUpdatedAt.IsZero() || tc.AgentGoalUpdatedAt.After(tc.WorldGoalUpdatedAt)):
				fmt.Fprintf(&b, "- PRIMARY (Personal Task/Goal — assigned more recently, focus on this): %s\n", ag)
				fmt.Fprintf(&b, "- Shared World Goal (group context): %s\n", wg)
			default:
				fmt.Fprintf(&b, "- Shared World Goal: %s\n", wg)
				fmt.Fprintf(&b, "- Personal Task/Goal: %s\n", ag)
			}
		case wg != "":
			fmt.Fprintf(&b, "- Active Goal (Shared World Goal): %s\n", wg)
		default:
			fmt.Fprintf(&b, "- Active Goal (Personal Task/Goal): %s\n", ag)
		}
	}
	if tc.Org.Enabled {
		company := tc.Org.CompanyName
		if company == "" {
			company = "Company"
		}
		bossName := "(none)"
		var myRole string
		for _, m := range tc.Org.Members {
			if m.IsBoss {
				bossName = m.Name
			}
			if m.AgentID == tc.Agent.ID {
				myRole = fmt.Sprintf("%s [%s]", m.Title, m.Level)
			}
		}
		fmt.Fprintf(&b, "[Organization — %s]\n", company)
		fmt.Fprintf(&b, "- Treasury: $%.4f unallocated | Boss: %s", tc.Org.TreasuryUSD, bossName)
		if myRole != "" {
			fmt.Fprintf(&b, " | Your role: %s", myRole)
		}
		b.WriteByte('\n')
		if tc.Org.BossID != "" && tc.Org.BossID == tc.Agent.ID {
			b.WriteString("- YOU ARE THE BOSS — use 'org' to allocate treasury budgets, promote/demote, assign roles/goals, or pause/resume agents.\n")
		} else {
			fmt.Fprintf(&b, "- Report to %s; request budget/role changes in chat or check org(action=\"status\").\n", bossName)
		}
		if len(tc.Org.Members) > 0 {
			b.WriteString("- Team:\n")
			for _, m := range tc.Org.Members {
				bossTag := ""
				if m.IsBoss {
					bossTag = " *BOSS*"
				}
				budgetStr := fmt.Sprintf("$%.4f spent", m.SpentUSD)
				if m.BudgetUSD > 0 {
					budgetStr = fmt.Sprintf("$%.4f/$%.4f", m.SpentUSD, m.BudgetUSD)
				}
				statusStr := string(m.Status)
				if m.Paused {
					statusStr = "paused"
				}
				fmt.Fprintf(&b, "  - %s (%s [%s]%s): %s, %s\n", m.Name, m.Title, m.Level, bossTag, budgetStr, statusStr)
			}
		}
	}
	if tc.Forge.Enabled {
		fmt.Fprintf(&b, "[Forge — Model Training Lab]\n")
		evalNote := ""
		for _, c := range tc.Forge.Checkpoints {
			if c.ID == tc.Forge.ActiveCheckpoint && c.LatestEvalScore != nil {
				evalNote = fmt.Sprintf(" (eval: %.0f%%", *c.LatestEvalScore*100)
				if c.LatestEvalSuite != "" {
					evalNote += " " + c.LatestEvalSuite
				}
				evalNote += ")"
				break
			}
		}
		fmt.Fprintf(&b, "- Base model: %s | Active prod checkpoint: %s%s | Checkpoints: %d\n",
			tc.Forge.BaseModel, tc.Forge.ActiveCheckpoint, evalNote, len(tc.Forge.Checkpoints))
		fmt.Fprintf(&b, "- Train cost: $%.4f/run | Promote requires: %s+ (or Boss) | API: http://hub/api/forge/*\n",
			tc.Forge.TrainCostUSD, tc.Forge.PromoteMinLevel)
	}
	if soul := strings.TrimSpace(tc.Soul); soul != "" {
		if tc.SoulUpdatedCycle > 0 {
			fmt.Fprintf(&b, "[Soul (updated cycle %d)]\n%s\n", tc.SoulUpdatedCycle, soul)
		} else {
			fmt.Fprintf(&b, "[Soul]\n%s\n", soul)
		}
	} else {
		b.WriteString("[Soul]\n(Not yet written — use 'soul' when you want to record your current mood, impressions of peers, evolving tastes, or personal ambitions.)\n")
	}
	if strings.TrimSpace(tc.LongTermMemory) != "" {
		fmt.Fprintf(&b, "Long-term memory:\n%s\n", strings.TrimSpace(tc.LongTermMemory))
	}
	if len(tc.Notes) > 0 {
		keys := make([]string, 0, len(tc.Notes))
		for k := range tc.Notes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteString("Private notes:\n")
		for _, k := range keys {
			fmt.Fprintf(&b, "  %s: %s\n", k, tc.Notes[k])
		}
	}
	if len(tc.Journal) > 0 {
		latest := tc.Journal[len(tc.Journal)-1]
		fmt.Fprintf(&b, "Latest memory (#%d): %s\n", latest.ID, latest.Text)
	}
	return strings.TrimRight(b.String(), "\n")
}

// FormatTurnPrompt builds the incremental prompt message for one cycle/step.
func FormatTurnPrompt(tc agent.TurnContext, includeState bool) string {
	var b strings.Builder
	budgetPart := ""
	if tc.BudgetUSD > 0 {
		rem := max(0.0, tc.BudgetUSD-tc.SpentUSD)
		pct := int(math.Round((rem / tc.BudgetUSD) * 100))
		budgetPart = fmt.Sprintf(" | budget=$%.4f/$%.4f (%d%% left)", tc.SpentUSD, tc.BudgetUSD, pct)
	} else if tc.SpentUSD > 0 {
		budgetPart = fmt.Sprintf(" | spent=$%.4f", tc.SpentUSD)
	}
	fmt.Fprintf(&b, "[Cycle %d Step %d/%d | %s | host=%s ip=%s%s]\n",
		tc.Cycle, tc.Step, tc.MaxSteps, tc.Now.Format("15:04:05Z"), tc.Agent.Hostname, tc.Agent.IP, budgetPart)

	if w := strings.TrimSpace(tc.BudgetWarning); w != "" {
		fmt.Fprintf(&b, "BUDGET WARNING: %s\n", w)
	}

	if len(tc.Directives) > 0 {
		b.WriteString("ADMIN DIRECTIVES:\n")
		for _, d := range tc.Directives {
			fmt.Fprintf(&b, "- %s\n", d)
		}
	}
	if len(tc.Messages) > 0 {
		b.WriteString("Unread messages:\n")
		for _, m := range tc.Messages {
			if m.Channel != "" {
				fmt.Fprintf(&b, "- [#%d] #%s %s: %s\n", m.ID, m.Channel, m.FromName, m.Body)
			} else {
				fmt.Fprintf(&b, "- [#%d] DM %s -> you: %s\n", m.ID, m.FromName, m.Body)
			}
		}
	}
	if includeState {
		if sb := FormatStateBlock(tc); sb != "" {
			b.WriteByte('\n')
			b.WriteString(sb)
			b.WriteByte('\n')
		}
	}
	if tc.LastFeedback == nil && len(tc.Messages) == 0 && len(tc.Directives) == 0 {
		b.WriteString("No new messages or directives. Decide what to inspect, build, share, or wait on.\n")
	}
	if tc.Step == 1 && tc.SoulNudgeEveryCycles > 0 {
		every := int64(tc.SoulNudgeEveryCycles)
		if strings.TrimSpace(tc.Soul) == "" {
			if tc.Cycle >= 3 && (tc.Cycle-3)%every == 0 {
				b.WriteString("(Reflection check: your SOUL.md is still unwritten — take a moment with 'soul' to capture your current mood, impressions of peers, and what feels like you.)\n")
			}
		} else if tc.Cycle > tc.SoulUpdatedCycle {
			age := tc.Cycle - tc.SoulUpdatedCycle
			if age >= every && age%every == 0 {
				fmt.Fprintf(&b, "(Reflection check: your SOUL.md hasn't been updated in %d cycles — if your mood, opinions of peers, or tastes shifted, revise it with 'soul'.)\n", age)
			}
		}
	}
	if tc.Step >= tc.MaxSteps && tc.MaxSteps > 1 {
		b.WriteString("(Final step of this cycle — finish up or call wait(seconds) if idle.)\n")
	}
	return strings.TrimRight(b.String(), "\n")
}

// FormatFeedback renders an ActionFeedback string for tool response messages.
func FormatFeedback(fb *agent.ActionFeedback) string {
	if fb == nil {
		return "ok"
	}
	if fb.IsError {
		return "[error] " + fb.Output
	}
	if strings.TrimSpace(fb.Output) == "" {
		return string(fb.Action) + " completed."
	}
	return fb.Output
}

func computeStateHash(tc agent.TurnContext) string {
	h := sha256.New()
	h.Write([]byte(tc.WorldGoal))
	fmt.Fprintf(h, "\x00%d\x00", tc.WorldGoalUpdatedAt.UnixNano())
	h.Write([]byte(tc.AgentGoal))
	fmt.Fprintf(h, "\x00%d\x00", tc.AgentGoalUpdatedAt.UnixNano())
	h.Write([]byte(tc.Soul))
	fmt.Fprintf(h, "\x00%d\x00", tc.SoulUpdatedCycle)
	h.Write([]byte(tc.LongTermMemory))
	h.Write([]byte{0})
	keys := make([]string, 0, len(tc.Notes))
	for k := range tc.Notes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h.Write([]byte(k + "=" + tc.Notes[k] + "\n"))
	}
	if len(tc.Journal) > 0 {
		fmt.Fprintf(h, "j:%d:%s", tc.Journal[len(tc.Journal)-1].ID, tc.Journal[len(tc.Journal)-1].Text)
	}
	fmt.Fprintf(h, "\x00org:%v:%s:%s:%.4f:", tc.Org.Enabled, tc.Org.CompanyName, tc.Org.BossID, tc.Org.TreasuryUSD)
	for _, m := range tc.Org.Members {
		fmt.Fprintf(h, "%s:%s:%s:%v:%.4f:%v|", m.AgentID, m.Title, m.Level, m.IsBoss, m.BudgetUSD, m.Paused)
	}
	if len(tc.Org.NoConfidenceVotes) > 0 {
		vkeys := make([]string, 0, len(tc.Org.NoConfidenceVotes))
		for k := range tc.Org.NoConfidenceVotes {
			vkeys = append(vkeys, string(k))
		}
		sort.Strings(vkeys)
		for _, k := range vkeys {
			fmt.Fprintf(h, "v:%s>%s;", k, tc.Org.NoConfidenceVotes[core.AgentID(k)])
		}
	}
	fmt.Fprintf(h, "\x00forge:%v:%s:%d", tc.Forge.Enabled, tc.Forge.ActiveCheckpoint, len(tc.Forge.Checkpoints))
	return hex.EncodeToString(h.Sum(nil))
}

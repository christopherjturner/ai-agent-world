package agent

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"ai-agent-world/bus"
	"ai-agent-world/chat"
	"ai-agent-world/core"
	"ai-agent-world/sandbox"
	"ai-agent-world/store"
)

// ActionKind identifies which tool action an agent backend requested.
type ActionKind string

const (
	ActionNone         ActionKind = ""
	ActionExec         ActionKind = "exec"
	ActionSendMessage  ActionKind = "send_message"
	ActionReadMessages ActionKind = "read_messages"
	ActionChannels     ActionKind = "channels"
	ActionWho          ActionKind = "who"
	ActionNotes        ActionKind = "notes"
	ActionMemory       ActionKind = "memory"
	ActionSoul         ActionKind = "soul"
	ActionOrg          ActionKind = "org"
	ActionWait         ActionKind = "wait"
)

// Action represents a single structured decision emitted by Backend.Decide.
type Action struct {
	Kind       ActionKind
	Command    string  // exec
	TimeoutSec int     // exec
	WorkDir    string  // exec
	To         string  // send_message
	Body       string  // send_message
	Target     string  // read_messages, org
	SinceID    int64   // read_messages
	Limit      int     // read_messages
	SubAction  string  // channels, notes, memory, org
	Name       string  // channels name
	Topic      string  // channels topic
	Key        string  // notes key
	Value      string  // notes value
	Text       string  // memory text or recall query
	AmountUSD  float64 // org allocate_budget
	Title      string  // org set_role
	Level      string  // org set_role
	Goal       string  // org set_role
	Reason     string  // org actions
	Seconds    int     // wait duration
	WakeOn     string  // wait condition: any|dm|mention|directive|none
}

// Decision is the output of Backend.Decide for one step of an agent cycle.
type Decision struct {
	Thought string
	Action  Action
}

// ActionFeedback reports the outcome of an executed Action back to the backend.
type ActionFeedback struct {
	Action  ActionKind
	Output  string
	IsError bool
}

// TurnContext is the immutable snapshot passed to Backend.Decide on each step.
type TurnContext struct {
	Now                  time.Time
	Agent                core.AgentState
	WorldGoal            string
	WorldGoalUpdatedAt   time.Time
	AgentGoal            string
	AgentGoalUpdatedAt   time.Time
	SpentUSD             float64
	BudgetUSD            float64
	BudgetWarning        string
	Cycle                int64
	Step                 int
	MaxSteps             int
	Messages             []core.Message
	Directives           []string
	LastFeedback         *ActionFeedback
	LongTermMemory       string
	Notes                map[string]string
	Journal              []store.JournalEntry
	Soul                 string
	SoulUpdatedCycle     int64
	SoulNudgeEveryCycles int
	Peers                []core.AgentState
	Channels             []core.Channel
	HubURL               string
	Org                  core.OrgState
	Forge                core.ForgeState
}

// Backend generates agent decisions from TurnContext.
type Backend interface {
	Decide(ctx context.Context, tc TurnContext) (Decision, error)
}

// SoulInfo summarizes an agent's current SOUL.md and revision count.
type SoulInfo struct {
	Text         string
	UpdatedCycle int64
	UpdatedAt    time.Time
	Revisions    int
}

// Config configures a Runner instance.
type Config struct {
	State                core.AgentState
	HubURL               string
	MinCycleInterval     time.Duration
	MinWakeInterval      time.Duration
	MaxChatWakesPerMin   int
	MaxStepsPerCycle     int
	ExecTimeout          time.Duration
	MaxExecOutput        int
	Memory               MemoryConfig
	WorldGoalFn          func() string
	WorldGoalUpdatedAtFn func() time.Time
	BeforeCall           func() error // optional spend-limit guard checked before each LLM call
	OnStateChange        func(core.AgentState)
	OnSoulChange         func(st core.AgentState, soul string, cycle int64, updatedAt time.Time)
	OrgFn                func() core.OrgState
	OrgExecFn            func(actorID core.AgentID, act Action) (string, error)
	ForgeFn              func() core.ForgeState
	Consolidator         Consolidator
}

// Runner drives a single autonomous agent asynchronously in its own goroutine.
//
// Lock ordering invariant: inboxMu and stateMu are NEVER held simultaneously,
// and neither lock is held across Backend.Decide, Runtime.Exec, Consolidator,
// chat.Service calls, or Bus.Publish.
type Runner struct {
	cfg     Config
	rt      sandbox.Runtime
	chat    *chat.Service
	bus     *bus.Bus
	gate    *WorldGate
	backend Backend

	inboxMu    sync.Mutex
	directives []string
	budgetWarn string
	chatWake   bool
	goalWake   bool
	wakeReason string

	stateMu      sync.RWMutex
	state        core.AgentState
	mem          MemoryState
	wakeOn       string
	warned80     bool
	warned95     bool
	budgetPaused bool

	wakeCh        chan struct{}
	chatWakes     []time.Time
	idleStreak    int
	maxStepStreak int
	pendingFB     *ActionFeedback
}

// NewRunner constructs a Runner wired to rt, chat, bus, gate, and backend.
func NewRunner(cfg Config, rt sandbox.Runtime, chatSvc *chat.Service, b *bus.Bus, gate *WorldGate, backend Backend) *Runner {
	if cfg.MaxStepsPerCycle <= 0 {
		cfg.MaxStepsPerCycle = 8
	}
	if cfg.ExecTimeout <= 0 {
		cfg.ExecTimeout = 60 * time.Second
	}
	if cfg.MaxExecOutput <= 0 {
		cfg.MaxExecOutput = 16384
	}
	st := cfg.State
	if st.Status == "" {
		st.Status = core.StatusStarting
	}
	return &Runner{
		cfg:     cfg,
		rt:      rt,
		chat:    chatSvc,
		bus:     b,
		gate:    gate,
		backend: backend,
		state:   st,
		mem:     newMemoryState(),
		wakeOn:  "any",
		wakeCh:  make(chan struct{}, 1),
	}
}

// Restore loads persisted memory, directives, and wake preference.
func (r *Runner) Restore(saved store.SavedAgent) {
	r.stateMu.Lock()
	r.mem.restore(saved.Memory)
	if saved.WakeOn != "" {
		r.wakeOn = saved.WakeOn
	}
	if saved.State.CycleCount > r.state.CycleCount {
		r.state.CycleCount = saved.State.CycleCount
	}
	if r.state.Goal != "" && r.state.GoalUpdatedAt.IsZero() && !saved.State.GoalUpdatedAt.IsZero() {
		r.state.GoalUpdatedAt = saved.State.GoalUpdatedAt
	}
	if saved.State.SpentUSD > r.state.SpentUSD {
		r.state.SpentUSD = saved.State.SpentUSD
	}
	if saved.State.BudgetUSD > 0 && r.state.BudgetUSD == 0 {
		r.state.BudgetUSD = saved.State.BudgetUSD
	}
	if r.state.BudgetUSD > 0 && r.state.SpentUSD >= r.state.BudgetUSD {
		r.budgetPaused = true
	}
	r.stateMu.Unlock()

	if len(saved.PendingDirectives) > 0 {
		r.inboxMu.Lock()
		r.directives = append(r.directives, saved.PendingDirectives...)
		r.inboxMu.Unlock()
	}
}

// Export returns a serializable snapshot of this agent without holding both locks together.
func (r *Runner) Export() store.SavedAgent {
	r.inboxMu.Lock()
	dirs := append([]string(nil), r.directives...)
	r.inboxMu.Unlock()

	r.stateMu.RLock()
	st := r.state
	mem := r.mem.snapshot()
	wakeOn := r.wakeOn
	r.stateMu.RUnlock()

	return store.SavedAgent{
		State:             st,
		Memory:            mem,
		PendingDirectives: dirs,
		WakeOn:            wakeOn,
	}
}

// State returns a copy of the agent's current state.
func (r *Runner) State() core.AgentState {
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()
	return r.state
}

// SoulInfo returns a copy of the agent's current SOUL.md metadata and revision count.
func (r *Runner) SoulInfo() SoulInfo {
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()
	return SoulInfo{
		Text:         r.mem.Soul,
		UpdatedCycle: r.mem.SoulUpdatedCycle,
		UpdatedAt:    r.mem.SoulUpdatedAt,
		Revisions:    len(r.mem.SoulHistory),
	}
}

// UpdateContainer records updated container ID/IP metadata on the runner.
func (r *Runner) UpdateContainer(containerID, ip string) {
	r.stateMu.Lock()
	r.state.ContainerID = containerID
	r.state.IP = ip
	st := r.state
	r.stateMu.Unlock()
	r.notifyStateChange(st)
}

// RecordSpend adds costUSD to the agent's cumulative spend, queues one-time
// low-budget warnings at 80% and 95%, and returns true if the budget is now exhausted.
func (r *Runner) RecordSpend(costUSD float64) bool {
	if costUSD <= 0 {
		return false
	}
	var warn string
	var exhausted bool
	r.stateMu.Lock()
	r.state.SpentUSD += costUSD
	spent := r.state.SpentUSD
	budget := r.state.BudgetUSD
	if budget > 0 {
		ratio := spent / budget
		switch {
		case ratio >= 1.0:
			exhausted = true
			r.budgetPaused = true
			r.state.LastError = fmt.Sprintf("budget exhausted ($%.4f / $%.4f)", spent, budget)
		case ratio >= 0.95 && !r.warned95:
			r.warned95 = true
			warn = "CRITICAL: <=5% token budget remaining — publish/save any final work and call wait()."
		case ratio >= 0.80 && !r.warned80:
			r.warned80 = true
			warn = "LOW BUDGET: <=20% token budget remaining — batch commands, wrap up key work, and conserve turns."
		}
	}
	st := r.state
	r.stateMu.Unlock()

	r.notifyStateChange(st)
	if warn != "" {
		r.inboxMu.Lock()
		r.budgetWarn = warn
		r.inboxMu.Unlock()
	}
	return exhausted
}

// SetBudget sets an explicit budget cap (or adds addUSD to max(budget, spent) if addUSD > 0).
// Returns the resulting budget cap, whether this unblocked a budget-paused agent, and updated state.
func (r *Runner) SetBudget(budgetUSD, addUSD float64) (float64, bool, core.AgentState) {
	var wasBudgetPaused bool
	r.stateMu.Lock()
	if addUSD > 0 {
		base := max(r.state.BudgetUSD, r.state.SpentUSD)
		r.state.BudgetUSD = base + addUSD
	} else {
		r.state.BudgetUSD = max(0, budgetUSD)
	}
	newBudget := r.state.BudgetUSD
	spent := r.state.SpentUSD
	if newBudget == 0 || spent/newBudget < 0.80 {
		r.warned80 = false
		r.warned95 = false
	} else if spent/newBudget < 0.95 {
		r.warned95 = false
	}
	if r.budgetPaused && (newBudget == 0 || spent < newBudget) {
		wasBudgetPaused = true
		r.budgetPaused = false
		if strings.HasPrefix(r.state.LastError, "budget exhausted") {
			r.state.LastError = ""
		}
	}
	st := r.state
	r.stateMu.Unlock()

	r.notifyStateChange(st)

	var note string
	if newBudget == 0 {
		note = "Admin removed your token budget cap (unlimited)."
	} else {
		rem := max(0.0, newBudget-spent)
		note = fmt.Sprintf("Admin updated your token budget to $%.4f ($%.4f remaining).", newBudget, rem)
	}
	r.inboxMu.Lock()
	r.directives = append(r.directives, note)
	r.budgetWarn = ""
	r.goalWake = true
	r.wakeReason = "budget_updated"
	r.inboxMu.Unlock()
	r.signalWake()

	return newBudget, wasBudgetPaused, st
}

// SendDirective queues an admin directive and wakes the agent immediately.
func (r *Runner) SendDirective(text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	r.inboxMu.Lock()
	r.directives = append(r.directives, text)
	r.wakeReason = "directive"
	r.inboxMu.Unlock()
	r.signalWake()

	st := r.State()
	r.publish(core.Event{
		Type:       core.EventDirective,
		ActorID:    chat.AdminAgentID,
		ActorName:  chat.AdminDisplayName,
		Scope:      core.ScopePrivate,
		Recipients: []core.AgentID{st.ID},
		Summary:    fmt.Sprintf("directive to %s: %s", st.Name, text),
		Data:       map[string]any{"target_id": st.ID, "text": text},
	})
}

// SetGoal updates this agent's persistent task/goal and wakes it immediately.
func (r *Runner) SetGoal(goal string) {
	goal = strings.TrimSpace(goal)
	r.stateMu.Lock()
	r.state.Goal = goal
	if goal != "" {
		r.state.GoalUpdatedAt = time.Now().UTC()
	} else {
		r.state.GoalUpdatedAt = time.Time{}
	}
	st := r.state
	r.stateMu.Unlock()
	r.notifyStateChange(st)

	note := "Your task/goal has been cleared by the admin."
	if goal != "" {
		note = "Admin assigned you a NEW personal task/goal (prioritize this now): " + goal
	}
	r.inboxMu.Lock()
	r.directives = append(r.directives, note)
	r.goalWake = true
	r.wakeReason = "goal_updated"
	r.inboxMu.Unlock()
	r.signalWake()

	r.publish(core.Event{
		Type:       core.EventGoalUpdated,
		ActorID:    chat.AdminAgentID,
		ActorName:  chat.AdminDisplayName,
		Scope:      core.ScopePrivate,
		Recipients: []core.AgentID{st.ID},
		Summary:    fmt.Sprintf("updated goal for %s: %s", st.Name, summaryOrCleared(goal)),
		Data:       map[string]any{"scope": "agent", "agent_id": st.ID, "goal": goal},
	})
}

// ClearGoalQuiet clears this agent's persistent personal goal without emitting a separate directive.
// Returns true if a non-empty goal was cleared.
func (r *Runner) ClearGoalQuiet() bool {
	r.stateMu.Lock()
	had := strings.TrimSpace(r.state.Goal) != ""
	r.state.Goal = ""
	r.state.GoalUpdatedAt = time.Time{}
	st := r.state
	r.stateMu.Unlock()
	if had {
		r.notifyStateChange(st)
	}
	return had
}

// NotifyWorldGoal notifies this runner that the shared world goal changed and wakes it.
func (r *Runner) NotifyWorldGoal(goal string, replacedPersonal bool) {
	goal = strings.TrimSpace(goal)
	note := "The shared world goal has been cleared by the admin."
	if goal != "" && replacedPersonal {
		note = "Admin set a NEW shared world goal (replacing your earlier personal goal — focus on this now): " + goal
	} else if goal != "" {
		note = "Admin set a NEW shared world goal (treat this as your current primary focus): " + goal
	}
	r.inboxMu.Lock()
	r.directives = append(r.directives, note)
	r.goalWake = true
	r.wakeReason = "world_goal_updated"
	r.inboxMu.Unlock()
	r.signalWake()
}

// NotifyChat checks whether an incoming chat message should wake this sleeping agent.
func (r *Runner) NotifyChat(msg core.Message) {
	r.stateMu.RLock()
	id := r.state.ID
	wakeOn := r.wakeOn
	r.stateMu.RUnlock()

	if msg.FromID == id {
		return
	}
	shouldWake := false
	reason := ""
	switch wakeOn {
	case "none", "directive":
		shouldWake = false
	case "dm":
		if msg.Channel == "" && msg.ToID == id {
			shouldWake = true
			reason = "dm from " + msg.FromName
		}
	case "mention":
		if (msg.Channel == "" && msg.ToID == id) || r.chat.MentionsAgent(id, msg) {
			shouldWake = true
			reason = "mentioned by " + msg.FromName
		}
	default: // "any"
		shouldWake = true
		if msg.Channel != "" {
			reason = "message in #" + msg.Channel
		} else {
			reason = "dm from " + msg.FromName
		}
	}
	if !shouldWake {
		return
	}
	r.inboxMu.Lock()
	r.chatWake = true
	if r.wakeReason == "" {
		r.wakeReason = reason
	}
	r.inboxMu.Unlock()
	r.signalWake()
}

// NotifyPause nudges a sleeping runner so it immediately observes its paused gate state.
func (r *Runner) NotifyPause() {
	r.signalWake()
}

func (r *Runner) signalWake() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

func (r *Runner) setStatus(status core.AgentStatus, lastErr string) core.AgentState {
	r.stateMu.Lock()
	r.state.Status = status
	r.state.LastError = lastErr
	st := r.state
	r.stateMu.Unlock()
	r.notifyStateChange(st)
	return st
}

func (r *Runner) notifyStateChange(st core.AgentState) {
	if r.cfg.OnStateChange != nil {
		r.cfg.OnStateChange(st)
	}
}

func (r *Runner) publish(ev core.Event) {
	if r.bus != nil {
		r.bus.Publish(ev)
	}
}

// Run executes the async agent loop until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	st := r.State()
	subID := "runner-" + string(st.ID)
	r.chat.Subscribe(subID, st.ID, r.NotifyChat)
	defer func() {
		r.chat.Unsubscribe(subID)
		if r.gate != nil {
			r.gate.Unregister(st.ID)
		}
		r.setStatus(core.StatusStopped, "")
	}()

	r.publish(core.Event{
		Type:      core.EventAgentStarted,
		ActorID:   st.ID,
		ActorName: st.Name,
		Scope:     core.ScopeGlobal,
		Summary:   fmt.Sprintf("%s started (@%s, %s)", st.Name, st.Hostname, st.IP),
		Data:      map[string]any{"hostname": st.Hostname, "ip": st.IP, "model": st.Model},
	})

	for {
		if ctx.Err() != nil {
			return
		}
		manualStep := false
		if r.gate != nil {
			if r.gate.IsAgentPaused(st.ID) {
				r.setStatus(core.StatusPaused, "")
			}
			var err error
			manualStep, err = r.gate.WaitIfPaused(ctx, st.ID)
			if err != nil {
				return
			}
		}

		if r.cfg.BeforeCall != nil {
			if err := r.cfg.BeforeCall(); err != nil {
				r.setStatus(core.StatusStopped, err.Error())
				return
			}
		}

		sleepDur := r.runCycle(ctx, manualStep)
		if ctx.Err() != nil {
			return
		}
		r.maybeConsolidate(ctx)

		if manualStep {
			// Return immediately to WaitIfPaused so the world stays paused after 1 step.
			continue
		}
		r.sleep(ctx, sleepDur)
	}
}

func (r *Runner) runCycle(ctx context.Context, manualStep bool) time.Duration {
	r.stateMu.Lock()
	r.state.CycleCount++
	r.state.Status = core.StatusWorking
	r.state.LastActiveAt = time.Now().UTC()
	r.state.LastError = ""
	st := r.state
	r.stateMu.Unlock()
	r.notifyStateChange(st)

	// Clear wake flag at cycle start.
	r.inboxMu.Lock()
	r.chatWake = false
	r.goalWake = false
	r.wakeReason = ""
	r.inboxMu.Unlock()

	lastFB := r.pendingFB
	r.pendingFB = nil
	waitDur := r.cfg.MinCycleInterval
	if waitDur <= 0 {
		waitDur = 5 * time.Second
	}
	didRealWork := false
	explicitWait := false
	hadInbox := false
	hitMaxSteps := true

	for step := 1; step <= r.cfg.MaxStepsPerCycle; step++ {
		if ctx.Err() != nil {
			hitMaxSteps = false
			break
		}
		if !manualStep && r.gate != nil && r.gate.IsAgentPaused(st.ID) {
			hitMaxSteps = false
			break
		}
		if r.cfg.BeforeCall != nil {
			if err := r.cfg.BeforeCall(); err != nil {
				hitMaxSteps = false
				r.setStatus(core.StatusStopped, err.Error())
				break
			}
		}

		tc := r.buildTurnContext(step, lastFB)
		if tc.BudgetUSD > 0 && tc.SpentUSD >= tc.BudgetUSD {
			hitMaxSteps = false
			if r.gate != nil {
				r.gate.PauseAgent(st.ID)
			}
			break
		}
		if len(tc.Messages) > 0 || len(tc.Directives) > 0 {
			didRealWork = true
			hadInbox = true
		}
		dec, err := r.backend.Decide(ctx, tc)
		if err != nil {
			r.pendingFB = lastFB
			if ctx.Err() != nil {
				return waitDur
			}
			r.setStatus(core.StatusError, err.Error())
			r.publish(core.Event{
				Type:       core.EventContainerStatus,
				ActorID:    st.ID,
				ActorName:  st.Name,
				Scope:      core.ScopePrivate,
				Recipients: []core.AgentID{st.ID},
				Summary:    fmt.Sprintf("%s LLM error: %v", st.Name, err),
			})
			return max(waitDur, 10*time.Second)
		}
		// Feedback was consumed by Decide above.
		lastFB = nil

		if strings.TrimSpace(dec.Thought) != "" {
			r.stateMu.Lock()
			r.mem.addThought(dec.Thought)
			r.stateMu.Unlock()
			r.publish(core.Event{
				Type:       core.EventThought,
				ActorID:    st.ID,
				ActorName:  st.Name,
				Scope:      core.ScopePrivate,
				Recipients: []core.AgentID{st.ID},
				Summary:    fmt.Sprintf("%s thinks: %s", st.Name, truncate(dec.Thought, 220)),
				Data:       map[string]any{"thought": dec.Thought},
			})
		}

		if dec.Action.Kind == ActionNone {
			hitMaxSteps = false
			break
		}
		if dec.Action.Kind == ActionWait {
			hitMaxSteps = false
			explicitWait = true
			dur := time.Duration(dec.Action.Seconds) * time.Second
			if dur < r.cfg.MinCycleInterval {
				dur = r.cfg.MinCycleInterval
			}
			if dur > 10*time.Minute {
				dur = 10 * time.Minute
			}
			wakeOn := strings.ToLower(strings.TrimSpace(dec.Action.WakeOn))
			if wakeOn == "" {
				wakeOn = "any"
			}
			r.stateMu.Lock()
			r.wakeOn = wakeOn
			r.stateMu.Unlock()
			waitDur = dur
			lastFB = &ActionFeedback{
				Action: ActionWait,
				Output: fmt.Sprintf("Waited (%ds requested, wake_on=%s).", int(dur.Seconds()), wakeOn),
			}
			break
		}

		// Re-check pause state after Decide returns so we never exec against a paused container.
		if !manualStep && r.gate != nil && r.gate.IsAgentPaused(st.ID) {
			r.setStatus(core.StatusPaused, "")
			if _, werr := r.gate.WaitIfPaused(ctx, st.ID); werr != nil {
				hitMaxSteps = false
				break
			}
			r.setStatus(core.StatusWorking, "")
		}

		if dec.Action.Kind == ActionExec {
			didRealWork = true
		}
		lastFB = r.execAction(ctx, st, dec.Action)
	}

	r.pendingFB = lastFB

	if hitMaxSteps && !explicitWait && !hadInbox {
		r.maxStepStreak++
		if r.maxStepStreak >= 3 {
			shift := min(r.maxStepStreak-2, 3)
			backed := min(waitDur*time.Duration(1<<shift), 30*time.Second)
			waitDur = max(waitDur, backed)
		}
	} else {
		r.maxStepStreak = 0
	}

	if didRealWork || explicitWait {
		r.idleStreak = 0
	} else {
		r.idleStreak++
		shift := min(r.idleStreak, 4)
		backed := waitDur * time.Duration(1<<shift)
		if backed > 60*time.Second {
			backed = 60 * time.Second
		}
		waitDur = max(waitDur, backed)
	}

	return waitDur
}

func (r *Runner) buildTurnContext(step int, lastFB *ActionFeedback) TurnContext {
	r.inboxMu.Lock()
	dirs := r.directives
	r.directives = nil
	warn := r.budgetWarn
	r.budgetWarn = ""
	r.inboxMu.Unlock()

	r.stateMu.RLock()
	st := r.state
	ltm := r.mem.LongTermMemory
	notes := r.mem.activeNotes()
	journal := r.mem.activeJournal(5)
	soul := r.mem.Soul
	soulCycle := r.mem.SoulUpdatedCycle
	r.stateMu.RUnlock()

	unread := r.chat.DrainUnread(st.ID)
	worldGoal := ""
	if r.cfg.WorldGoalFn != nil {
		worldGoal = r.cfg.WorldGoalFn()
	}
	var worldGoalUpdatedAt time.Time
	if r.cfg.WorldGoalUpdatedAtFn != nil {
		worldGoalUpdatedAt = r.cfg.WorldGoalUpdatedAtFn()
	}
	var orgState core.OrgState
	if r.cfg.OrgFn != nil {
		orgState = r.cfg.OrgFn()
	}
	var forgeState core.ForgeState
	if r.cfg.ForgeFn != nil {
		forgeState = r.cfg.ForgeFn()
	}

	return TurnContext{
		Now:                  time.Now().UTC(),
		Agent:                st,
		WorldGoal:            worldGoal,
		WorldGoalUpdatedAt:   worldGoalUpdatedAt,
		AgentGoal:            st.Goal,
		AgentGoalUpdatedAt:   st.GoalUpdatedAt,
		SpentUSD:             st.SpentUSD,
		BudgetUSD:            st.BudgetUSD,
		BudgetWarning:        warn,
		Cycle:                st.CycleCount,
		Step:                 step,
		MaxSteps:             r.cfg.MaxStepsPerCycle,
		Messages:             unread,
		Directives:           dirs,
		LastFeedback:         lastFB,
		LongTermMemory:       ltm,
		Notes:                notes,
		Journal:              journal,
		Soul:                 soul,
		SoulUpdatedCycle:     soulCycle,
		SoulNudgeEveryCycles: r.cfg.Memory.SoulNudgeEveryCycles,
		Peers:                r.chat.ListAgents(),
		Channels:             r.chat.ListChannels(),
		HubURL:               r.cfg.HubURL,
		Org:                  orgState,
		Forge:                forgeState,
	}
}

func (r *Runner) execAction(ctx context.Context, st core.AgentState, act Action) *ActionFeedback {
	switch act.Kind {
	case ActionExec:
		return r.execShell(ctx, st, act)
	case ActionSendMessage:
		msg, err := r.chat.Send(st.ID, act.To, act.Body, core.SourceTool)
		if err != nil {
			return &ActionFeedback{Action: act.Kind, Output: err.Error(), IsError: true}
		}
		if msg.Channel != "" {
			return &ActionFeedback{Action: act.Kind, Output: fmt.Sprintf("Sent message #%d to #%s.", msg.ID, msg.Channel)}
		}
		return &ActionFeedback{Action: act.Kind, Output: fmt.Sprintf("Sent DM #%d to %s.", msg.ID, msg.ToName)}
	case ActionReadMessages:
		msgs := r.chat.Read(st.ID, act.Target, act.SinceID, act.Limit)
		if len(msgs) == 0 {
			return &ActionFeedback{Action: act.Kind, Output: "No matching messages."}
		}
		var b strings.Builder
		for _, m := range msgs {
			if m.Channel != "" {
				fmt.Fprintf(&b, "[#%d] #%s %s: %s\n", m.ID, m.Channel, m.FromName, m.Body)
			} else {
				fmt.Fprintf(&b, "[#%d] DM %s -> %s: %s\n", m.ID, m.FromName, m.ToName, m.Body)
			}
		}
		return &ActionFeedback{Action: act.Kind, Output: strings.TrimRight(b.String(), "\n")}
	case ActionChannels:
		return r.execChannels(st, act)
	case ActionWho:
		peers := r.chat.ListAgents()
		var b strings.Builder
		for _, p := range peers {
			fmt.Fprintf(&b, "- %s (@%s, ip=%s, status=%s) %s\n", p.Name, p.Hostname, p.IP, p.Status, p.Bio)
		}
		return &ActionFeedback{Action: act.Kind, Output: strings.TrimRight(b.String(), "\n")}
	case ActionNotes:
		return r.execNotes(act)
	case ActionMemory:
		return r.execMemory(st, act)
	case ActionSoul:
		return r.execSoul(st, act)
	case ActionOrg:
		if r.cfg.OrgExecFn == nil {
			return &ActionFeedback{Action: ActionOrg, Output: "org tool is not configured", IsError: true}
		}
		out, err := r.cfg.OrgExecFn(st.ID, act)
		if err != nil {
			return &ActionFeedback{Action: ActionOrg, Output: err.Error(), IsError: true}
		}
		return &ActionFeedback{Action: ActionOrg, Output: out}
	default:
		return &ActionFeedback{Action: act.Kind, Output: fmt.Sprintf("unknown action %q", act.Kind), IsError: true}
	}
}

func (r *Runner) execShell(ctx context.Context, st core.AgentState, act Action) *ActionFeedback {
	if strings.TrimSpace(st.ContainerID) == "" {
		return &ActionFeedback{Action: ActionExec, Output: "this agent does not have a container", IsError: true}
	}
	cmd := strings.TrimSpace(act.Command)
	if cmd == "" {
		return &ActionFeedback{Action: ActionExec, Output: "command is required", IsError: true}
	}
	timeout := r.cfg.ExecTimeout
	if act.TimeoutSec > 0 {
		timeout = time.Duration(act.TimeoutSec) * time.Second
		if timeout > 5*time.Minute {
			timeout = 5 * time.Minute
		}
	}
	r.publish(core.Event{
		Type:      core.EventExecStarted,
		ActorID:   st.ID,
		ActorName: st.Name,
		Scope:     core.ScopeGlobal,
		Summary:   fmt.Sprintf("%s$ %s", st.Name, truncate(cmd, 120)),
		Data:      map[string]any{"command": cmd, "workdir": act.WorkDir},
	})
	res, err := r.rt.Exec(ctx, st.ContainerID, sandbox.ExecRequest{
		Command:   cmd,
		WorkDir:   act.WorkDir,
		User:      "1000:1000",
		Timeout:   timeout,
		MaxOutput: r.cfg.MaxExecOutput,
	})
	if err != nil {
		return &ActionFeedback{Action: ActionExec, Output: err.Error(), IsError: true}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "exit_code=%d duration=%s", res.ExitCode, res.Duration.Round(time.Millisecond))
	if res.TimedOut {
		b.WriteString(" (timed out)")
	}
	if res.Stdout != "" {
		fmt.Fprintf(&b, "\nstdout:\n%s", strings.TrimRight(res.Stdout, "\n"))
	}
	if res.Stderr != "" {
		fmt.Fprintf(&b, "\nstderr:\n%s", strings.TrimRight(res.Stderr, "\n"))
	}
	r.publish(core.Event{
		Type:      core.EventExecFinished,
		ActorID:   st.ID,
		ActorName: st.Name,
		Scope:     core.ScopeGlobal,
		Summary:   fmt.Sprintf("%s exec exit=%d (%s)", st.Name, res.ExitCode, res.Duration.Round(time.Millisecond)),
		Data: map[string]any{
			"command":   cmd,
			"exit_code": res.ExitCode,
			"timed_out": res.TimedOut,
			"stdout":    truncate(res.Stdout, 500),
			"stderr":    truncate(res.Stderr, 500),
		},
	})
	return &ActionFeedback{
		Action:  ActionExec,
		Output:  b.String(),
		IsError: res.ExitCode != 0 || res.TimedOut,
	}
}

func (r *Runner) execChannels(st core.AgentState, act Action) *ActionFeedback {
	switch strings.ToLower(strings.TrimSpace(act.SubAction)) {
	case "", "list":
		chans := r.chat.ListChannels()
		var b strings.Builder
		for _, ch := range chans {
			fmt.Fprintf(&b, "#%s (%d members) — %s\n", ch.Name, len(ch.Members), ch.Topic)
		}
		return &ActionFeedback{Action: ActionChannels, Output: strings.TrimRight(b.String(), "\n")}
	case "create":
		ch, err := r.chat.CreateChannel(st.ID, act.Name, act.Topic)
		if err != nil {
			return &ActionFeedback{Action: ActionChannels, Output: err.Error(), IsError: true}
		}
		return &ActionFeedback{Action: ActionChannels, Output: fmt.Sprintf("Channel #%s ready.", ch.Name)}
	case "join":
		ch, err := r.chat.JoinChannel(st.ID, act.Name)
		if err != nil {
			return &ActionFeedback{Action: ActionChannels, Output: err.Error(), IsError: true}
		}
		return &ActionFeedback{Action: ActionChannels, Output: fmt.Sprintf("Joined #%s.", ch.Name)}
	case "leave":
		if err := r.chat.LeaveChannel(st.ID, act.Name); err != nil {
			return &ActionFeedback{Action: ActionChannels, Output: err.Error(), IsError: true}
		}
		return &ActionFeedback{Action: ActionChannels, Output: fmt.Sprintf("Left #%s.", strings.TrimPrefix(act.Name, "#"))}
	default:
		return &ActionFeedback{Action: ActionChannels, Output: "unknown channels action (use list, create, join, leave)", IsError: true}
	}
}

func (r *Runner) execNotes(act Action) *ActionFeedback {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	switch strings.ToLower(strings.TrimSpace(act.SubAction)) {
	case "", "list":
		active := r.mem.activeNotes()
		if len(active) == 0 {
			return &ActionFeedback{Action: ActionNotes, Output: "No active notes."}
		}
		keys := make([]string, 0, len(active))
		for k := range active {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, "%s: %s\n", k, active[k])
		}
		return &ActionFeedback{Action: ActionNotes, Output: strings.TrimRight(b.String(), "\n")}
	case "get":
		n, ok := r.mem.Notes[strings.TrimSpace(act.Key)]
		if !ok {
			return &ActionFeedback{Action: ActionNotes, Output: "Note not found.", IsError: true}
		}
		return &ActionFeedback{Action: ActionNotes, Output: fmt.Sprintf("%s: %s", n.Key, n.Value)}
	case "set":
		key := strings.TrimSpace(act.Key)
		if key == "" {
			return &ActionFeedback{Action: ActionNotes, Output: "key is required", IsError: true}
		}
		r.mem.Notes[key] = store.NoteEntry{
			Key:       key,
			Value:     act.Value,
			UpdatedAt: time.Now().UTC(),
		}
		return &ActionFeedback{Action: ActionNotes, Output: fmt.Sprintf("Saved note %q.", key)}
	case "delete":
		delete(r.mem.Notes, strings.TrimSpace(act.Key))
		return &ActionFeedback{Action: ActionNotes, Output: fmt.Sprintf("Deleted note %q.", strings.TrimSpace(act.Key))}
	default:
		return &ActionFeedback{Action: ActionNotes, Output: "unknown notes action (use list, get, set, delete)", IsError: true}
	}
}

func (r *Runner) execMemory(st core.AgentState, act Action) *ActionFeedback {
	switch strings.ToLower(strings.TrimSpace(act.SubAction)) {
	case "remember":
		text := strings.TrimSpace(act.Text)
		if text == "" {
			return &ActionFeedback{Action: ActionMemory, Output: "text is required to remember", IsError: true}
		}
		r.stateMu.Lock()
		entry := r.mem.addJournal(st.CycleCount, text, time.Now().UTC())
		r.stateMu.Unlock()
		return &ActionFeedback{Action: ActionMemory, Output: fmt.Sprintf("Saved memory #%d.", entry.ID)}
	case "recall":
		r.stateMu.RLock()
		hits := r.mem.recall(act.Text, r.cfg.Memory.RecallMaxResults)
		r.stateMu.RUnlock()
		if len(hits) == 0 {
			return &ActionFeedback{Action: ActionMemory, Output: "No matching memories."}
		}
		var b strings.Builder
		for _, h := range hits {
			tag := h.Kind
			if h.Archived {
				tag += "/archived"
			}
			fmt.Fprintf(&b, "[%s %.2f] %s\n", tag, h.Score, h.Text)
		}
		return &ActionFeedback{Action: ActionMemory, Output: strings.TrimRight(b.String(), "\n")}
	default:
		return &ActionFeedback{Action: ActionMemory, Output: "unknown memory action (use remember or recall)", IsError: true}
	}
}

func (r *Runner) execSoul(st core.AgentState, act Action) *ActionFeedback {
	now := time.Now().UTC()
	r.stateMu.Lock()
	runeCount, effectiveMax, err := r.mem.setSoul(st.CycleCount, act.Text, now, r.cfg.Memory.SoulMaxChars)
	savedText := r.mem.Soul
	r.stateMu.Unlock()
	if err != nil {
		return &ActionFeedback{Action: ActionSoul, Output: err.Error(), IsError: true}
	}
	if r.cfg.OnSoulChange != nil {
		r.cfg.OnSoulChange(st, savedText, st.CycleCount, now)
	}
	r.publish(core.Event{
		Type:       core.EventSoulUpdated,
		ActorID:    st.ID,
		ActorName:  st.Name,
		Scope:      core.ScopePrivate,
		Recipients: []core.AgentID{st.ID},
		Summary:    fmt.Sprintf("%s updated SOUL.md (%d chars)", st.Name, runeCount),
		Data: map[string]any{
			"soul":  savedText,
			"cycle": st.CycleCount,
			"chars": runeCount,
		},
	})
	return &ActionFeedback{
		Action: ActionSoul,
		Output: fmt.Sprintf("Updated SOUL.md (cycle %d, %d/%d chars).", st.CycleCount, runeCount, effectiveMax),
	}
}

func (r *Runner) sleep(ctx context.Context, dur time.Duration) {
	st := r.setStatus(core.StatusSleeping, "")
	r.publish(core.Event{
		Type:      core.EventAgentSleep,
		ActorID:   st.ID,
		ActorName: st.Name,
		Scope:     core.ScopeGlobal,
		Summary:   fmt.Sprintf("%s sleeping for %s", st.Name, dur.Round(time.Second)),
		Data:      map[string]any{"seconds": int(dur.Seconds())},
	})

	timer := time.NewTimer(dur)
	defer timer.Stop()

	minWake := r.cfg.MinWakeInterval
	wakeAt := time.Now().Add(minWake)
	var throttleTimer *time.Timer
	var throttleC <-chan time.Time
	var pendingReason string
	defer func() {
		if throttleTimer != nil {
			throttleTimer.Stop()
		}
	}()

	pruneChatWakes := func(now time.Time) {
		cutoff := now.Add(-time.Minute)
		kept := r.chatWakes[:0]
		for _, ts := range r.chatWakes {
			if ts.After(cutoff) {
				kept = append(kept, ts)
			}
		}
		r.chatWakes = kept
	}

	emitWake := func(reason string, countAsChat bool) {
		if countAsChat {
			r.chatWakes = append(r.chatWakes, time.Now())
		}
		if reason == "" {
			reason = "wakeup"
		}
		r.publish(core.Event{
			Type:      core.EventAgentWake,
			ActorID:   st.ID,
			ActorName: st.Name,
			Scope:     core.ScopeGlobal,
			Summary:   fmt.Sprintf("%s woke (%s)", st.Name, reason),
			Data:      map[string]any{"reason": reason},
		})
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			return
		case <-throttleC:
			emitWake(pendingReason, true)
			return
		case <-r.wakeCh:
			if r.gate != nil && r.gate.IsAgentPaused(st.ID) {
				return
			}
			// Enforce min_wake_interval and max_chat_wakes_per_min for chat wakeups;
			// admin directives and goal updates always wake immediately.
			r.inboxMu.Lock()
			urgent := len(r.directives) > 0 || r.goalWake
			reason := r.wakeReason
			r.inboxMu.Unlock()

			if urgent {
				emitWake(reason, false)
				return
			}

			now := time.Now()
			var delay time.Duration
			if minWake > 0 && now.Before(wakeAt) {
				delay = time.Until(wakeAt)
			}
			if r.cfg.MaxChatWakesPerMin > 0 {
				pruneChatWakes(now)
				if len(r.chatWakes) >= r.cfg.MaxChatWakesPerMin {
					if d := time.Until(r.chatWakes[0].Add(time.Minute)); d > delay {
						delay = d
					}
				}
			}
			if delay > 0 {
				pendingReason = reason
				if throttleTimer == nil {
					throttleTimer = time.NewTimer(delay)
				} else {
					if !throttleTimer.Stop() {
						select {
						case <-throttleTimer.C:
						default:
						}
					}
					throttleTimer.Reset(delay)
				}
				throttleC = throttleTimer.C
				continue
			}
			emitWake(reason, true)
			return
		}
	}
}

func (r *Runner) maybeConsolidate(ctx context.Context) {
	if r.cfg.Consolidator == nil || !r.cfg.Memory.FadeEnabled {
		return
	}
	now := time.Now().UTC()
	r.stateMu.RLock()
	fadingJ, fadingN := r.mem.collectFading(r.cfg.Memory, now)
	curLTM := r.mem.LongTermMemory
	name := r.state.Name
	r.stateMu.RUnlock()

	if len(fadingJ) == 0 && len(fadingN) == 0 {
		return
	}
	summary, err := r.cfg.Consolidator.Consolidate(ctx, ConsolidationInput{
		AgentName:      name,
		CurrentMemory:  curLTM,
		FadingJournals: fadingJ,
		FadingNotes:    fadingN,
	})
	if err != nil || strings.TrimSpace(summary) == "" {
		// Fail open: leave memories active and retry later.
		return
	}
	r.stateMu.Lock()
	r.mem.LongTermMemory = strings.TrimSpace(summary)
	r.mem.markArchived(fadingJ, fadingN, now)
	r.stateMu.Unlock()
}

func summaryOrCleared(s string) string {
	if s == "" {
		return "(cleared)"
	}
	return truncate(s, 140)
}

func truncate(s string, maxRunes int) string {
	runes := []rune(strings.TrimSpace(s))
	if len(runes) <= maxRunes {
		return string(runes)
	}
	return string(runes[:maxRunes]) + "…"
}

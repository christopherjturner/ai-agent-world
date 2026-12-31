package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"ai-agent-world/agent"
	"ai-agent-world/bus"
	"ai-agent-world/chat"
	"ai-agent-world/chronicle"
	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/forge"
	"ai-agent-world/library"
	"ai-agent-world/proto"
	"ai-agent-world/sandbox"
	"ai-agent-world/store"
)

// AgentFactory builds an agent.Backend and optional agent.Consolidator for an agent.
type AgentFactory func(st core.AgentState, ac config.AgentConfig, hubURL string) (agent.Backend, agent.Consolidator, error)

// IdentityGenerator chooses an initial name, hostname, and bio for an unnamed agent slot.
type IdentityGenerator func(ctx context.Context, ac config.AgentConfig, takenNames, takenHosts []string) (name, hostname, bio string, err error)

// Options wires external dependencies into Harness.
type Options struct {
	Config            config.Config
	Runtime           sandbox.Runtime
	EventStore        store.EventStore
	Chronicle         *chronicle.Generator
	AgentFactory      AgentFactory
	IdentityGenerator IdentityGenerator
	BeforeCall        func() error
	StartPaused       bool
	Reset             bool
	CleanupOnExit     bool
	LogFn             func(format string, args ...any)
}

// Harness orchestrates the container network, Hub, messaging, async runners,
// persistence, pause/resume gate, goals, and periodic chronicles.
type Harness struct {
	cfg           config.Config
	rt            sandbox.Runtime
	evStore       store.EventStore
	chron         *chronicle.Generator
	bus           *bus.Bus
	chat          *chat.Service
	gate          *agent.WorldGate
	bridges       *sandbox.BridgeManager
	forgeBridge   *sandbox.BridgeManager
	libraryBridge *sandbox.BridgeManager
	opts          Options

	statePath string
	hubDir    string
	hubURL    string

	mu            sync.RWMutex
	meta          core.WorldMeta
	hubID         string
	forge         *forge.Service
	library       *library.Service
	runners       map[core.AgentID]*agent.Runner
	savedRunners  map[core.AgentID]store.SavedAgent
	containerIDs  map[core.AgentID]string
	lastChronTime time.Time
	lastChronCyc  int64

	// orgMu protects all org/treasury fields below. Never hold orgMu while calling
	// SetAgentBudget, SetAgentGoal, PauseAgent, ResumeAgent, SendDirective, SaveState,
	// Agents, or bus.Publish.
	orgMu             sync.Mutex
	orgEnabled        bool
	orgCompany        string
	orgBossID         core.AgentID
	orgTreasuryUSD    float64
	orgTotalFundedUSD float64
	orgMembers        map[core.AgentID]core.OrgMember
	orgLedger         []core.TreasuryEntry
	orgNextLedgerID   int64
	orgNoConfVotes    map[core.AgentID]core.AgentID

	runCtx    context.Context
	runCancel context.CancelFunc
	wg        sync.WaitGroup
	started   bool
	stopped   bool
}

// New constructs a Harness ready for Start(ctx).
func New(opts Options) (*Harness, error) {
	if opts.Runtime == nil {
		return nil, fmt.Errorf("harness.Options.Runtime is required")
	}
	if opts.AgentFactory == nil {
		return nil, fmt.Errorf("harness.Options.AgentFactory is required")
	}
	cfg := opts.Config
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{
		Bus:                 b,
		ContainerRatePerMin: cfg.Async.ChatRateLimitPerMin,
		ToolRatePerMin:      cfg.Async.ToolChatRateLimitPerMin,
	})
	gate := agent.NewWorldGate(opts.StartPaused)

	hubURL := ""
	if cfg.Hub.Enabled {
		hubURL = "http://" + cfg.Hub.Hostname
	}
	now := time.Now().UTC()
	initialGoal := strings.TrimSpace(cfg.WorldGoal)
	var initialGoalAt time.Time
	if initialGoal != "" {
		initialGoalAt = now
	}
	h := &Harness{
		cfg:           cfg,
		rt:            opts.Runtime,
		evStore:       opts.EventStore,
		chron:         opts.Chronicle,
		bus:           b,
		chat:          chatSvc,
		gate:          gate,
		opts:          opts,
		statePath:     cfg.ResolvePath(cfg.StatePath),
		hubDir:        cfg.HubDataDir(),
		hubURL:        hubURL,
		runners:       make(map[core.AgentID]*agent.Runner),
		savedRunners:  make(map[core.AgentID]store.SavedAgent),
		containerIDs:  make(map[core.AgentID]string),
		lastChronTime: now,
		meta: core.WorldMeta{
			WorldID:       cfg.Runtime.NetworkName,
			Goal:          initialGoal,
			GoalUpdatedAt: initialGoalAt,
			StartedAt:     now,
		},
	}

	h.bridges = sandbox.NewBridgeManager(opts.Runtime, sandbox.BridgeSpec{
		User:    "999:999",
		Command: []string{"/usr/local/bin/wmsg-bridge"},
	}, func(ctx context.Context, agentID core.AgentID, req proto.Frame, send func(proto.Frame) error) {
		chatSvc.HandleBridgeRequest(ctx, agentID, req, send)
	})
	if opts.LogFn != nil {
		h.bridges.SetLogger(opts.LogFn)
	}

	if opts.EventStore != nil {
		b.SubscribeAll("harness-event-store", func(ev core.Event) {
			_ = opts.EventStore.Append(ev)
		})
	}
	if opts.Chronicle != nil {
		b.SubscribeAll("harness-chronicle", opts.Chronicle.RecordEvent)
	}

	gate.SetHooks(
		func() {
			b.Publish(core.Event{
				Type:    core.EventWorldPaused,
				Scope:   core.ScopeGlobal,
				Summary: "world paused",
			})
			if cfg.Runtime.PauseContainersOnPause {
				h.setContainersPaused(true, false)
			}
		},
		func() {
			if cfg.Runtime.PauseContainersOnPause {
				h.setContainersPaused(false, false)
			}
			b.Publish(core.Event{
				Type:    core.EventWorldResumed,
				Scope:   core.ScopeGlobal,
				Summary: "world resumed",
			})
		},
	)
	gate.SetAgentHooks(
		func(id core.AgentID) {
			name := h.agentName(id)
			b.Publish(core.Event{
				Type:      core.EventWorldPaused,
				ActorID:   id,
				ActorName: name,
				Scope:     core.ScopeGlobal,
				Summary:   fmt.Sprintf("%s paused", name),
				Data:      map[string]any{"scope": "agent", "agent_id": id},
			})
			if cfg.Runtime.PauseContainersOnPause {
				h.setAgentContainerPaused(id, true)
			}
		},
		func(id core.AgentID) {
			if cfg.Runtime.PauseContainersOnPause {
				h.setAgentContainerPaused(id, false)
			}
			name := h.agentName(id)
			b.Publish(core.Event{
				Type:      core.EventWorldResumed,
				ActorID:   id,
				ActorName: name,
				Scope:     core.ScopeGlobal,
				Summary:   fmt.Sprintf("%s resumed", name),
				Data:      map[string]any{"scope": "agent", "agent_id": id},
			})
		},
	)
	return h, nil
}

// Bus returns the world event bus.
func (h *Harness) Bus() *bus.Bus { return h.bus }

// Chat returns the canonical host-owned messaging service.
func (h *Harness) Chat() *chat.Service { return h.chat }

// Gate returns the pause/resume/step coordinator.
func (h *Harness) Gate() *agent.WorldGate { return h.gate }

// Runtime returns the sandbox runtime.
func (h *Harness) Runtime() sandbox.Runtime { return h.rt }

// WorldMeta returns a copy of current world metadata (including WorldGoal).
func (h *Harness) WorldMeta() core.WorldMeta {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.meta
}

// WorldGoal returns the active shared world goal.
func (h *Harness) WorldGoal() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.meta.Goal
}

// WorldGoalUpdatedAt returns when the shared world goal was last set (zero if empty/unset).
func (h *Harness) WorldGoalUpdatedAt() time.Time {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.meta.GoalUpdatedAt
}

// SetWorldGoal updates the shared world goal, persists state, emits an event,
// and immediately wakes all active agents.
func (h *Harness) SetWorldGoal(goal string) {
	h.SetWorldGoalOptions(goal, false)
}

// SetWorldGoalOptions updates the shared world goal, optionally clearing existing per-agent
// personal goals so all agents align cleanly on the new world goal.
func (h *Harness) SetWorldGoalOptions(goal string, clearAgentGoals bool) {
	goal = strings.TrimSpace(goal)
	h.mu.Lock()
	h.meta.Goal = goal
	if goal != "" {
		h.meta.GoalUpdatedAt = time.Now().UTC()
	} else {
		h.meta.GoalUpdatedAt = time.Time{}
	}
	runners := make([]*agent.Runner, 0, len(h.runners))
	for _, r := range h.runners {
		runners = append(runners, r)
	}
	h.mu.Unlock()

	replaced := make([]bool, len(runners))
	if clearAgentGoals {
		for i, r := range runners {
			replaced[i] = r.ClearGoalQuiet()
		}
	}

	summary := goal
	if summary == "" {
		summary = "(cleared)"
	}
	h.bus.Publish(core.Event{
		Type:      core.EventGoalUpdated,
		ActorID:   chat.AdminAgentID,
		ActorName: chat.AdminDisplayName,
		Scope:     core.ScopeGlobal,
		Summary:   "world goal updated: " + summary,
		Data:      map[string]any{"scope": "world", "goal": goal, "clear_agent_goals": clearAgentGoals},
	})
	for i, r := range runners {
		r.NotifyWorldGoal(goal, replaced[i])
	}
	_ = h.SaveState()
}

// SetAgentGoal updates an individual agent's persistent task/goal and wakes it.
func (h *Harness) SetAgentGoal(agentID core.AgentID, goal string) error {
	h.mu.RLock()
	r, ok := h.runners[agentID]
	h.mu.RUnlock()
	if !ok {
		return fmt.Errorf("agent %q not found", agentID)
	}
	r.SetGoal(goal)
	_ = h.SaveState()
	return nil
}

// SendDirective sends a targeted directive (or broadcasts if targetID is empty).
func (h *Harness) SendDirective(targetID core.AgentID, text string) error {
	text = strings.TrimSpace(text)
	if text == "" {
		return fmt.Errorf("directive text is required")
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if targetID != "" {
		r, ok := h.runners[targetID]
		if !ok {
			return fmt.Errorf("agent %q not found", targetID)
		}
		go r.SendDirective(text)
		return nil
	}
	for _, r := range h.runners {
		go r.SendDirective(text)
	}
	return nil
}

// PauseAgent pauses an individual agent (and its container if configured).
func (h *Harness) PauseAgent(agentID core.AgentID) error {
	h.mu.RLock()
	r, ok := h.runners[agentID]
	h.mu.RUnlock()
	if !ok {
		return fmt.Errorf("agent %q not found", agentID)
	}
	h.gate.PauseAgent(agentID)
	r.NotifyPause()
	return nil
}

// RecordAgentSpend updates an agent's cumulative spend and pauses only that agent
// if its individual token budget is exhausted.
func (h *Harness) RecordAgentSpend(agentID core.AgentID, costUSD float64) {
	if costUSD <= 0 {
		return
	}
	h.mu.RLock()
	r, ok := h.runners[agentID]
	h.mu.RUnlock()
	if !ok {
		return
	}
	if r.RecordSpend(costUSD) {
		st := r.State()
		h.bus.Publish(core.Event{
			Type:      core.EventBudgetUpdated,
			ActorID:   agentID,
			ActorName: st.Name,
			Scope:     core.ScopeGlobal,
			Summary:   fmt.Sprintf("%s paused: token budget exhausted ($%.4f / $%.4f)", st.Name, st.SpentUSD, st.BudgetUSD),
			Data:      map[string]any{"agent_id": agentID, "spent_usd": st.SpentUSD, "budget_usd": st.BudgetUSD, "exhausted": true},
		})
		_ = h.PauseAgent(agentID)
	}
	h.syncHubOrg()
}

// SetAgentBudget sets an agent's budget cap (or adds addUSD if > 0), persists state,
// and automatically resumes the agent if it was paused for budget exhaustion.
func (h *Harness) SetAgentBudget(agentID core.AgentID, budgetUSD, addUSD float64) (core.AgentState, error) {
	if math.IsNaN(budgetUSD) || math.IsInf(budgetUSD, 0) || budgetUSD < 0 {
		return core.AgentState{}, fmt.Errorf("budget_usd must be a finite non-negative number")
	}
	if math.IsNaN(addUSD) || math.IsInf(addUSD, 0) || addUSD < 0 {
		return core.AgentState{}, fmt.Errorf("add_usd must be a finite non-negative number")
	}
	h.mu.RLock()
	r, ok := h.runners[agentID]
	h.mu.RUnlock()
	if !ok {
		return core.AgentState{}, fmt.Errorf("agent %q not found", agentID)
	}
	newBudget, wasBudgetPaused, st := r.SetBudget(budgetUSD, addUSD)
	summary := fmt.Sprintf("updated budget for %s: unlimited (spent $%.4f)", st.Name, st.SpentUSD)
	if newBudget > 0 {
		summary = fmt.Sprintf("updated budget for %s: $%.4f / $%.4f", st.Name, st.SpentUSD, newBudget)
	}
	h.bus.Publish(core.Event{
		Type:      core.EventBudgetUpdated,
		ActorID:   chat.AdminAgentID,
		ActorName: chat.AdminDisplayName,
		Scope:     core.ScopeGlobal,
		Summary:   summary,
		Data:      map[string]any{"agent_id": agentID, "spent_usd": st.SpentUSD, "budget_usd": newBudget, "resumed": wasBudgetPaused},
	})
	if wasBudgetPaused {
		h.gate.ResumeAgent(agentID)
	}
	st.Paused = h.gate.IsIndividuallyPaused(agentID)
	_ = h.SaveState()
	h.syncHubOrg()
	return st, nil
}

// ResumeAgent resumes an individually paused agent (and its container if the world is running).
func (h *Harness) ResumeAgent(agentID core.AgentID) error {
	h.mu.RLock()
	_, ok := h.runners[agentID]
	h.mu.RUnlock()
	if !ok {
		return fmt.Errorf("agent %q not found", agentID)
	}
	h.gate.ResumeAgent(agentID)
	return nil
}

func (h *Harness) agentName(id core.AgentID) string {
	h.mu.RLock()
	r, ok := h.runners[id]
	h.mu.RUnlock()
	if !ok {
		return string(id)
	}
	return r.State().Name
}

// Agents returns sorted state snapshots of all active agents.
func (h *Harness) Agents() []core.AgentState {
	h.mu.RLock()
	runners := make([]*agent.Runner, 0, len(h.runners))
	for _, r := range h.runners {
		runners = append(runners, r)
	}
	h.mu.RUnlock()

	out := make([]core.AgentState, 0, len(runners))
	for _, r := range runners {
		st := r.State()
		st.Paused = h.gate.IsIndividuallyPaused(st.ID)
		// Attach current joined channels from chat service.
		for _, ca := range h.chat.ListAgents() {
			if ca.ID == st.ID {
				st.Channels = ca.Channels
				break
			}
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// AgentStats fetches live container stats for agentID.
func (h *Harness) AgentStats(ctx context.Context, agentID core.AgentID) (sandbox.ContainerStats, error) {
	h.mu.RLock()
	cid, ok := h.containerIDs[agentID]
	h.mu.RUnlock()
	if !ok || cid == "" {
		return sandbox.ContainerStats{}, fmt.Errorf("agent %q container not found", agentID)
	}
	return h.rt.Stats(ctx, cid)
}

// AdminExec runs a diagnostic command inside agentID's container.
func (h *Harness) AdminExec(ctx context.Context, agentID core.AgentID, cmd string, timeout time.Duration) (sandbox.ExecResult, error) {
	h.mu.RLock()
	cid, ok := h.containerIDs[agentID]
	h.mu.RUnlock()
	if !ok || cid == "" {
		return sandbox.ExecResult{}, fmt.Errorf("agent %q container not found", agentID)
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return h.rt.Exec(ctx, cid, sandbox.ExecRequest{
		Command:   cmd,
		User:      "1000:1000",
		Timeout:   timeout,
		MaxOutput: h.cfg.Async.MaxExecOutputBytes,
	})
}

// HubDataDir returns the host directory bind-mounted into the Hub container at /data.
func (h *Harness) HubDataDir() string {
	return h.hubDir
}

// DialInternal opens a TCP connection to an allowlisted internal target (hub or active agent)
// by tunneling over stdin/stdout through podman exec inside the internal network.
func (h *Harness) DialInternal(ctx context.Context, host string, port int) (net.Conn, error) {
	if port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid port %d", port)
	}
	target := strings.TrimSpace(host)
	if target == "" {
		return nil, fmt.Errorf("host is required")
	}

	h.mu.RLock()
	hubID := h.hubID
	hubHost := h.cfg.Hub.Hostname
	hubEnabled := h.cfg.Hub.Enabled
	allowed := false
	resolvedHost := target
	fallbackCID := ""

	if hubEnabled && strings.EqualFold(target, hubHost) {
		allowed = true
		resolvedHost = hubHost
	}
	for id, r := range h.runners {
		st := r.State()
		if fallbackCID == "" {
			fallbackCID = h.containerIDs[id]
		}
		if strings.EqualFold(target, st.Hostname) ||
			strings.EqualFold(target, st.Slot) ||
			strings.EqualFold(target, string(st.ID)) ||
			(st.IP != "" && target == st.IP) {
			allowed = true
			if st.Hostname != "" {
				resolvedHost = st.Hostname
			} else if st.IP != "" {
				resolvedHost = st.IP
			}
		}
	}
	h.mu.RUnlock()

	if !allowed {
		return nil, fmt.Errorf("target host %q is not in this world's allowlist", host)
	}

	addr := net.JoinHostPort(resolvedHost, strconv.Itoa(port))
	var tunnelCID string
	var spec sandbox.BridgeSpec
	switch {
	case hubID != "":
		tunnelCID = hubID
		spec = sandbox.BridgeSpec{
			User:    "1000:1000",
			Command: []string{"/usr/local/bin/hub", "-dial", addr},
		}
	case fallbackCID != "":
		tunnelCID = fallbackCID
		spec = sandbox.BridgeSpec{
			User:    "1000:1000",
			Command: []string{"socat", "-", "TCP:" + addr},
		}
	default:
		return nil, fmt.Errorf("no running container available to dial %s", addr)
	}

	bc, err := h.rt.StartBridge(ctx, tunnelCID, spec)
	if err != nil {
		return nil, fmt.Errorf("start tunnel to %s: %w", addr, err)
	}
	conn := &bridgeNetConn{
		bc:         bc,
		addr:       addr,
		stderrDone: make(chan struct{}),
	}
	go func() {
		defer close(conn.stderrDone)
		data, _ := io.ReadAll(io.LimitReader(bc.Stderr(), 512))
		conn.stderrMu.Lock()
		conn.stderrText = strings.TrimSpace(string(data))
		conn.stderrMu.Unlock()
	}()
	return conn, nil
}

type bridgeNetConn struct {
	bc         sandbox.BridgeConn
	addr       string
	readAny    bool
	stderrMu   sync.Mutex
	stderrText string
	stderrDone chan struct{}
}

func (c *bridgeNetConn) Read(p []byte) (int, error) {
	n, err := c.bc.Stdout().Read(p)
	if n > 0 {
		c.readAny = true
	}
	if err == io.EOF && !c.readAny {
		select {
		case <-c.stderrDone:
		case <-time.After(200 * time.Millisecond):
		}
		c.stderrMu.Lock()
		msg := c.stderrText
		c.stderrMu.Unlock()
		if msg != "" {
			return n, fmt.Errorf("tunnel closed: %s", msg)
		}
	}
	return n, err
}
func (c *bridgeNetConn) Write(p []byte) (int, error)      { return c.bc.Stdin().Write(p) }
func (c *bridgeNetConn) Close() error                     { return c.bc.Close() }
func (c *bridgeNetConn) LocalAddr() net.Addr              { return dummyAddr("host") }
func (c *bridgeNetConn) RemoteAddr() net.Addr             { return dummyAddr(c.addr) }
func (c *bridgeNetConn) SetDeadline(time.Time) error      { return nil }
func (c *bridgeNetConn) SetReadDeadline(time.Time) error  { return nil }
func (c *bridgeNetConn) SetWriteDeadline(time.Time) error { return nil }

type dummyAddr string

func (d dummyAddr) Network() string { return "bridge-exec" }
func (d dummyAddr) String() string  { return string(d) }

// HubSnapshot returns the latest state read from data/hub/state.json.
func (h *Harness) HubSnapshot() core.HubSnapshot {
	if !h.cfg.Hub.Enabled {
		return core.HubSnapshot{}
	}
	return ReadHubSnapshot(h.hubDir)
}

// ChronicleDir returns the resolved output directory for chronicles.
func (h *Harness) ChronicleDir() string {
	return h.cfg.ResolvePath(h.cfg.ChronicleDir)
}

// GenerateChronicle runs chronicle generation immediately if configured.
func (h *Harness) GenerateChronicle(ctx context.Context) (string, string, error) {
	if h.chron == nil {
		return "", "", fmt.Errorf("chronicle_model is not configured")
	}
	h.mu.Lock()
	h.meta.ChroniclePeriod++
	period := h.meta.ChroniclePeriod
	worldGoal := h.meta.Goal
	h.lastChronTime = time.Now().UTC()
	h.lastChronCyc = h.totalCyclesLocked()
	h.mu.Unlock()

	p, md, err := h.chron.Generate(ctx, period, chronicle.StateSummary{
		WorldGoal: worldGoal,
		Agents:    h.Agents(),
		Souls:     h.soulTexts(),
		Hub:       h.HubSnapshot(),
		Org:       h.OrgState(),
		Forge:     h.ForgeState(),
	})
	if err != nil {
		h.mu.Lock()
		h.meta.ChroniclePeriod--
		h.mu.Unlock()
		return "", "", err
	}
	if p != "" {
		h.bus.Publish(core.Event{
			Type:    core.EventChronicle,
			Scope:   core.ScopeGlobal,
			Summary: fmt.Sprintf("generated chronicle period %d (%s)", period, filepath.Base(p)),
			Data:    map[string]any{"period": period, "path": p},
		})
		_ = h.SaveState()
	}
	return p, md, nil
}

// Start initializes network, hub, containers, bridges, and async agent goroutines.
func (h *Harness) Start(ctx context.Context) error {
	h.mu.Lock()
	if h.started {
		h.mu.Unlock()
		return fmt.Errorf("harness already started")
	}
	h.started = true
	h.mu.Unlock()

	var savedOrg *core.OrgState
	var savedForge *core.ForgeState
	if h.opts.Reset {
		h.resetPrevious(ctx)
	} else if h.statePath != "" {
		if snap, err := store.LoadState(h.statePath); err != nil {
			return fmt.Errorf("load state: %w", err)
		} else if snap != nil {
			h.bus.SetSeq(snap.EventSeq)
			if snap.World.WorldID != "" {
				h.meta = snap.World
			}
			savedOrg = snap.Org
			savedForge = snap.Forge
			h.chat.Restore(snap.Chat)
			configured := make(map[core.AgentID]struct{}, len(h.cfg.Agents))
			for _, ac := range h.cfg.Agents {
				configured[core.AgentID(ac.Slot)] = struct{}{}
			}
			for _, sa := range snap.Agents {
				if _, ok := configured[sa.State.ID]; ok {
					h.savedRunners[sa.State.ID] = sa
				}
			}
		}
	}

	if err := h.rt.EnsureNetwork(ctx, sandbox.NetworkSpec{
		Name:   h.cfg.Runtime.NetworkName,
		Labels: map[string]string{"ai-agent-world.world": h.meta.WorldID},
	}); err != nil {
		return fmt.Errorf("ensure network: %w", err)
	}

	h.runCtx, h.runCancel = context.WithCancel(ctx)
	if err := h.initForge(savedForge); err != nil {
		return fmt.Errorf("init forge: %w", err)
	}

	if h.cfg.Hub.Enabled {
		if err := os.MkdirAll(filepath.Join(h.hubDir, "git"), 0o755); err != nil {
			return fmt.Errorf("create hub dir: %w", err)
		}
		hubName := h.cfg.Runtime.NetworkName + "-hub"
		info, err := h.rt.EnsureContainer(ctx, sandbox.ContainerSpec{
			Name:                  hubName,
			Image:                 h.cfg.Runtime.HubImage,
			Network:               h.cfg.Runtime.NetworkName,
			Hostname:              h.cfg.Hub.Hostname,
			Aliases:               []string{h.cfg.Hub.Hostname},
			KeepID:                true,
			RecreateOnImageChange: true,
			UID:                   1000,
			GID:                   1000,
			Sysctls:               map[string]string{"net.ipv4.ip_unprivileged_port_start": "80"},
			Mounts:                []sandbox.Mount{{HostPath: h.hubDir, ContainerPath: "/data", Relabel: "Z"}},
			Labels:                map[string]string{"ai-agent-world.world": h.meta.WorldID, "ai-agent-world.role": "hub"},
		})
		if err != nil {
			return fmt.Errorf("ensure hub container: %w", err)
		}
		h.mu.Lock()
		h.hubID = info.ID
		h.mu.Unlock()
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			tailHubEvents(h.runCtx, h.hubDir, h.bus)
		}()
		if h.cfg.Forge.Enabled && h.forge != nil {
			h.forgeBridge = sandbox.NewBridgeManager(h.rt, sandbox.BridgeSpec{
				User:    "1000:1000",
				Command: []string{"/usr/local/bin/wmsg-bridge", "-socket", "/tmp/forge.sock"},
			}, h.forge.HandleBridgeRequest)
			if h.opts.LogFn != nil {
				h.forgeBridge.SetLogger(h.opts.LogFn)
			}
			h.forgeBridge.Start(h.runCtx, core.AgentID("_hub_forge"), info.ID)
		}
		if h.cfg.Library.Enabled {
			libSvc, lerr := library.NewService(library.Options{
				Config:  h.cfg.Library,
				DataDir: filepath.Join(h.hubDir, "library"),
				OnEvent: func(_ core.AgentID, actorName, summary string, data map[string]any) {
					if actorName == "" {
						actorName = "hub"
					}
					h.bus.Publish(core.Event{
						Type:      core.EventHubActivity,
						ActorName: actorName,
						Scope:     core.ScopeGlobal,
						Summary:   fmt.Sprintf("[library] %s: %s", actorName, summary),
						Data:      data,
					})
				},
			})
			if lerr != nil {
				return fmt.Errorf("init library: %w", lerr)
			}
			h.mu.Lock()
			h.library = libSvc
			h.mu.Unlock()
			h.libraryBridge = sandbox.NewBridgeManager(h.rt, sandbox.BridgeSpec{
				User:    "1000:1000",
				Command: []string{"/usr/local/bin/wmsg-bridge", "-socket", "/tmp/library.sock"},
			}, libSvc.HandleBridgeRequest)
			if h.opts.LogFn != nil {
				h.libraryBridge.SetLogger(h.opts.LogFn)
			}
			h.libraryBridge.Start(h.runCtx, core.AgentID("_hub_library"), info.ID)
		}
	}

	takenNames := []string{}
	takenHosts := []string{}
	if h.cfg.Hub.Enabled {
		takenHosts = append(takenHosts, h.cfg.Hub.Hostname)
	}
	for _, sa := range h.savedRunners {
		if sa.State.Name != "" {
			takenNames = append(takenNames, sa.State.Name)
		}
		if sa.State.Hostname != "" {
			takenHosts = append(takenHosts, sa.State.Hostname)
		}
	}

	activeIDs := make([]core.AgentID, 0, len(h.cfg.Agents))
	for _, ac := range h.cfg.Agents {
		id := core.AgentID(ac.Slot)
		activeIDs = append(activeIDs, id)
		saved, hasSaved := h.savedRunners[id]
		st := core.AgentState{
			ID:        id,
			Slot:      ac.Slot,
			Name:      strings.TrimSpace(ac.Name),
			Hostname:  strings.TrimSpace(ac.Hostname),
			Persona:   strings.TrimSpace(ac.Persona),
			Bio:       strings.TrimSpace(ac.Bio),
			BudgetUSD: ac.BudgetUSD,
			Model:     ac.Model,
			Status:    core.StatusStarting,
		}
		if hasSaved {
			if saved.State.Name != "" {
				st.Name = saved.State.Name
			}
			if saved.State.Hostname != "" {
				st.Hostname = saved.State.Hostname
			}
			if saved.State.Bio != "" {
				st.Bio = saved.State.Bio
			}
			// Trust persisted goal unconditionally so clearing a goal survives restarts.
			st.Goal = saved.State.Goal
			st.GoalUpdatedAt = saved.State.GoalUpdatedAt
			st.SpentUSD = saved.State.SpentUSD
			if saved.State.BudgetUSD > 0 {
				st.BudgetUSD = saved.State.BudgetUSD
			}
			st.CycleCount = saved.State.CycleCount
		} else if g := strings.TrimSpace(ac.Goal); g != "" {
			st.Goal = g
			st.GoalUpdatedAt = time.Now().UTC()
		}
		if st.Name == "" {
			if h.opts.IdentityGenerator != nil {
				genName, genHost, genBio, err := h.opts.IdentityGenerator(ctx, ac, takenNames, takenHosts)
				if err != nil {
					h.logf("identity generation for %s failed (%v); falling back to slot name", ac.Slot, err)
				} else {
					st.Name = strings.TrimSpace(genName)
					if st.Hostname == "" {
						st.Hostname = strings.TrimSpace(genHost)
					}
					if st.Bio == "" {
						st.Bio = strings.TrimSpace(genBio)
					}
				}
			}
			if st.Name == "" {
				st.Name = ac.Slot
			}
		}
		if st.Hostname == "" {
			base := core.SlugifyHostname(st.Name)
			if base == "" {
				base = core.SlugifyHostname(ac.Slot)
			}
			if base == "" {
				base = strings.ToLower(strings.ReplaceAll(ac.Slot, "_", "-"))
			}
			st.Hostname = uniqueHostname(base, takenHosts)
		}
		takenNames = append(takenNames, st.Name)
		takenHosts = append(takenHosts, st.Hostname)

		noContainer := ac.NoContainer || strings.EqualFold(strings.TrimSpace(ac.Backend), "machine")
		if !noContainer {
			wsDir := filepath.Join(h.cfg.WorkspacesDir(), ac.Slot)
			cName := h.cfg.Runtime.NetworkName + "-" + ac.Slot
			info, err := h.rt.EnsureContainer(ctx, sandbox.ContainerSpec{
				Name:                  cName,
				Image:                 h.cfg.Runtime.AgentImage,
				Network:               h.cfg.Runtime.NetworkName,
				Hostname:              st.Hostname,
				Aliases:               uniqueAliases(st.Hostname, ac.Slot),
				MemoryLimit:           h.cfg.Runtime.MemoryLimit,
				CPULimit:              h.cfg.Runtime.CPULimit,
				PIDsLimit:             h.cfg.Runtime.PIDsLimit,
				KeepID:                true,
				RecreateOnImageChange: true,
				UID:                   1000,
				GID:                   1000,
				Mounts:                []sandbox.Mount{{HostPath: wsDir, ContainerPath: "/home/agent", Relabel: "Z"}},
				Labels: map[string]string{
					"ai-agent-world.world": h.meta.WorldID,
					"ai-agent-world.role":  "agent",
					"ai-agent-world.slot":  ac.Slot,
				},
			})
			if err != nil {
				return fmt.Errorf("ensure container for agent %q: %w", ac.Slot, err)
			}
			st.ContainerID = info.ID
			st.IP = info.IP
		}

		backend, consol, err := h.opts.AgentFactory(st, ac, h.hubURL)
		if err != nil {
			return fmt.Errorf("create backend for agent %q: %w", ac.Slot, err)
		}

		r := agent.NewRunner(agent.Config{
			State:              st,
			HubURL:             h.hubURL,
			MinCycleInterval:   time.Duration(h.cfg.Async.MinCycleIntervalMs) * time.Millisecond,
			MinWakeInterval:    time.Duration(h.cfg.Async.MinWakeIntervalMs) * time.Millisecond,
			MaxChatWakesPerMin: h.cfg.Async.MaxChatWakesPerMin,
			MaxStepsPerCycle:   h.cfg.Async.MaxStepsPerCycle,
			ExecTimeout:        time.Duration(h.cfg.Async.ExecTimeoutSec) * time.Second,
			MaxExecOutput:      h.cfg.Async.MaxExecOutputBytes,
			Memory: agent.MemoryConfig{
				FadeEnabled:          h.cfg.Memory.FadeEnabled,
				JournalFadeAge:       time.Duration(h.cfg.Memory.JournalFadeHours) * time.Hour,
				JournalKeepRecent:    h.cfg.Memory.JournalKeepRecent,
				NoteFadeAge:          time.Duration(h.cfg.Memory.NoteFadeHours) * time.Hour,
				RecallMaxResults:     h.cfg.Memory.RecallMaxResults,
				SoulMaxChars:         h.cfg.Memory.SoulMaxChars,
				SoulNudgeEveryCycles: h.cfg.Memory.SoulNudgeEveryCycles,
			},
			WorldGoalFn:          h.WorldGoal,
			WorldGoalUpdatedAtFn: h.WorldGoalUpdatedAt,
			BeforeCall:           h.opts.BeforeCall,
			OnStateChange:        h.chat.UpdateAgent,
			OnSoulChange:         h.writeSoulFile,
			OrgFn:                h.OrgState,
			OrgExecFn:            h.ExecuteOrgAction,
			ForgeFn:              h.ForgeState,
			Consolidator:         consol,
		}, h.rt, h.chat, h.bus, h.gate, backend)

		if hasSaved {
			r.Restore(saved)
			if info := r.SoulInfo(); info.Text != "" {
				h.writeSoulFile(st, info.Text, info.UpdatedCycle, info.UpdatedAt)
			}
		}
		if st.BudgetUSD > 0 && st.SpentUSD >= st.BudgetUSD {
			h.gate.PauseAgent(id)
		}
		h.chat.RegisterAgent(st)

		h.mu.Lock()
		h.runners[id] = r
		if st.ContainerID != "" {
			h.containerIDs[id] = st.ContainerID
		}
		delete(h.savedRunners, id)
		h.mu.Unlock()

		h.syncHubPeers()
		if st.ContainerID != "" {
			h.bridges.Start(h.runCtx, id, st.ContainerID)
		}
		h.wg.Add(1)
		go func(runner *agent.Runner) {
			defer h.wg.Done()
			runner.Run(h.runCtx)
		}(r)
	}
	h.chat.PruneAgents(activeIDs)
	h.initOrg(savedOrg)
	h.syncHubPeers()
	h.syncHubOrg()

	if h.cfg.SaveEverySeconds > 0 && h.statePath != "" {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			h.autosaveLoop(h.runCtx)
		}()
	}
	if h.chron != nil && (h.cfg.ChronicleIntervalMinutes > 0 || h.cfg.ChronicleEveryCycles > 0) {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			h.chronicleLoop(h.runCtx)
		}()
	}
	return nil
}

// SaveState atomically persists world metadata, agent runners (plus offline agents), and chat.
func (h *Harness) SaveState() error {
	if h.statePath == "" {
		return nil
	}
	h.mu.RLock()
	meta := h.meta
	agents := make([]store.SavedAgent, 0, len(h.runners)+len(h.savedRunners))
	for _, r := range h.runners {
		agents = append(agents, r.Export())
	}
	for _, off := range h.savedRunners {
		agents = append(agents, off)
	}
	h.mu.RUnlock()

	sort.Slice(agents, func(i, j int) bool { return agents[i].State.ID < agents[j].State.ID })
	orgSnap := h.OrgState()
	var forgePtr *core.ForgeState
	if fs := h.ForgeState(); fs.Enabled || len(fs.Checkpoints) > 1 || len(fs.Jobs) > 0 {
		forgePtr = &fs
	}

	return store.SaveState(h.statePath, store.WorldSnapshot{
		EventSeq: h.bus.Seq(),
		World:    meta,
		Org:      &orgSnap,
		Forge:    forgePtr,
		Agents:   agents,
		Chat:     h.chat.Snapshot(),
	})
}

// Stop gracefully stops runners, saves final state, closes bridges, and stops (or removes) containers.
func (h *Harness) Stop() error {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil
	}
	h.stopped = true
	cancel := h.runCancel
	h.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	h.wg.Wait()
	h.bridges.Close()
	if h.forgeBridge != nil {
		h.forgeBridge.Close()
	}
	if h.libraryBridge != nil {
		h.libraryBridge.Close()
	}
	if f := h.Forge(); f != nil {
		f.Stop()
	}

	// Ensure containers are unpaused before stopping/removing.
	h.setContainersPaused(false, true)
	saveErr := h.SaveState()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer stopCancel()

	h.mu.RLock()
	cids := make([]string, 0, len(h.containerIDs)+1)
	for _, cid := range h.containerIDs {
		cids = append(cids, cid)
	}
	if h.hubID != "" {
		cids = append(cids, h.hubID)
	}
	h.mu.RUnlock()

	for _, cid := range cids {
		if h.opts.CleanupOnExit {
			_ = h.rt.Remove(stopCtx, cid)
		} else {
			_ = h.rt.Stop(stopCtx, cid)
		}
	}
	if h.opts.CleanupOnExit {
		_ = h.rt.RemoveNetwork(stopCtx, h.cfg.Runtime.NetworkName)
	}
	if h.evStore != nil {
		_ = h.evStore.Close()
	}
	return saveErr
}

func (h *Harness) resetPrevious(ctx context.Context) {
	for _, ac := range h.cfg.Agents {
		_ = h.rt.Remove(ctx, h.cfg.Runtime.NetworkName+"-"+ac.Slot)
	}
	if h.cfg.Hub.Enabled {
		_ = h.rt.Remove(ctx, h.cfg.Runtime.NetworkName+"-hub")
	}
	_ = h.rt.RemoveNetwork(ctx, h.cfg.Runtime.NetworkName)
	if h.statePath != "" {
		_ = os.Remove(h.statePath)
	}
	_ = os.RemoveAll(h.cfg.SoulsDir())
	_ = os.RemoveAll(h.cfg.ForgeDataDir())
}

// AgentSouls returns current SOUL.md metadata for all active and saved offline agents.
func (h *Harness) AgentSouls() map[core.AgentID]agent.SoulInfo {
	h.mu.RLock()
	out := make(map[core.AgentID]agent.SoulInfo, len(h.runners)+len(h.savedRunners))
	for id, r := range h.runners {
		out[id] = r.SoulInfo()
	}
	for id, off := range h.savedRunners {
		if _, exists := out[id]; exists || off.Memory.Soul == "" {
			continue
		}
		out[id] = agent.SoulInfo{
			Text:         off.Memory.Soul,
			UpdatedCycle: off.Memory.SoulUpdatedCycle,
			UpdatedAt:    off.Memory.SoulUpdatedAt,
			Revisions:    len(off.Memory.SoulHistory),
		}
	}
	h.mu.RUnlock()
	return out
}

func (h *Harness) soulTexts() map[core.AgentID]string {
	souls := h.AgentSouls()
	if len(souls) == 0 {
		return nil
	}
	out := make(map[core.AgentID]string, len(souls))
	for id, info := range souls {
		if strings.TrimSpace(info.Text) != "" {
			out[id] = info.Text
		}
	}
	return out
}

func (h *Harness) writeSoulFile(st core.AgentState, soul string, cycle int64, updatedAt time.Time) {
	dir := h.cfg.SoulsDir()
	if strings.TrimSpace(dir) == "" || strings.TrimSpace(st.Slot) == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		h.logf("create souls dir %q failed: %v", dir, err)
		return
	}
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# %s — SOUL\n\n", st.Name)
	fmt.Fprintf(&b, "_Slot: `%s` | Updated: cycle %d (%s)_\n\n", st.Slot, cycle, updatedAt.UTC().Format(time.RFC3339))
	b.WriteString(strings.TrimSpace(soul))
	b.WriteByte('\n')

	tmp, err := os.CreateTemp(dir, ".soul-*.md.tmp")
	if err != nil {
		h.logf("create temp soul file failed: %v", err)
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(b.String()); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		h.logf("write temp soul file failed: %v", err)
		return
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		h.logf("sync temp soul file failed: %v", err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		h.logf("close temp soul file failed: %v", err)
		return
	}
	target := filepath.Join(dir, st.Slot+".md")
	if err := os.Rename(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		h.logf("rename soul file %q failed: %v", target, err)
	}
}

func (h *Harness) setAgentContainerPaused(id core.AgentID, paused bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h.mu.RLock()
	cid := h.containerIDs[id]
	h.mu.RUnlock()
	if cid == "" {
		return
	}
	if paused {
		_ = h.rt.Pause(ctx, cid)
	} else {
		_ = h.rt.Unpause(ctx, cid)
	}
}

func (h *Harness) setContainersPaused(paused, force bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	type entry struct {
		id  core.AgentID
		cid string
	}
	h.mu.RLock()
	items := make([]entry, 0, len(h.containerIDs))
	for id, cid := range h.containerIDs {
		items = append(items, entry{id: id, cid: cid})
	}
	h.mu.RUnlock()
	for _, it := range items {
		if paused {
			_ = h.rt.Pause(ctx, it.cid)
		} else if force || !h.gate.IsIndividuallyPaused(it.id) {
			_ = h.rt.Unpause(ctx, it.cid)
		}
	}
}

func (h *Harness) autosaveLoop(ctx context.Context) {
	t := time.NewTicker(time.Duration(h.cfg.SaveEverySeconds) * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := h.SaveState(); err != nil {
				h.logf("autosave failed: %v", err)
			}
		}
	}
}

func (h *Harness) chronicleLoop(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if h.gate.IsPaused() || h.chron.BufferedCount() == 0 {
				continue
			}
			h.mu.RLock()
			since := time.Since(h.lastChronTime)
			cyclesDelta := h.totalCyclesLocked() - h.lastChronCyc
			h.mu.RUnlock()
			byTime := h.cfg.ChronicleIntervalMinutes > 0 && since >= time.Duration(h.cfg.ChronicleIntervalMinutes)*time.Minute
			byCycles := h.cfg.ChronicleEveryCycles > 0 && cyclesDelta >= int64(h.cfg.ChronicleEveryCycles)
			if byTime || byCycles {
				if _, _, err := h.GenerateChronicle(ctx); err != nil {
					h.logf("chronicle generation failed: %v", err)
				}
			}
		}
	}
}

func (h *Harness) totalCyclesLocked() int64 {
	var total int64
	for _, r := range h.runners {
		total += r.State().CycleCount
	}
	return total
}

func (h *Harness) logf(format string, args ...any) {
	if h.opts.LogFn != nil {
		h.opts.LogFn(format, args...)
	}
}

func (h *Harness) syncHubPeers() {
	if !h.cfg.Hub.Enabled || h.hubDir == "" {
		return
	}
	if err := os.MkdirAll(h.hubDir, 0o755); err != nil {
		return
	}
	type peerEntry struct {
		ID       string `json:"id"`
		Name     string `json:"name"`
		Hostname string `json:"hostname"`
		Slot     string `json:"slot"`
	}
	h.mu.RLock()
	table := make(map[string]peerEntry, len(h.runners))
	for _, r := range h.runners {
		st := r.State()
		if st.IP == "" {
			continue
		}
		table[st.IP] = peerEntry{
			ID:       string(st.ID),
			Name:     st.Name,
			Hostname: st.Hostname,
			Slot:     st.Slot,
		}
	}
	h.mu.RUnlock()

	data, err := json.MarshalIndent(table, "", "  ")
	if err != nil {
		return
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(h.hubDir, ".peers-*.json.tmp")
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
	_ = os.Rename(tmpPath, filepath.Join(h.hubDir, "peers.json"))
}

func uniqueHostname(base string, taken []string) string {
	isTaken := func(cand string) bool {
		return slices.ContainsFunc(taken, func(t string) bool {
			return strings.EqualFold(t, cand)
		})
	}
	if !isTaken(base) {
		return base
	}
	for i := 2; i < 1000; i++ {
		suffix := fmt.Sprintf("-%d", i)
		prefix := base
		if len(prefix)+len(suffix) > 32 {
			prefix = strings.TrimRight(prefix[:32-len(suffix)], "-")
		}
		cand := prefix + suffix
		if !isTaken(cand) {
			return cand
		}
	}
	return base
}

func uniqueAliases(items ...string) []string {
	var out []string
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if slices.ContainsFunc(out, func(existing string) bool { return strings.EqualFold(existing, item) }) {
			continue
		}
		out = append(out, item)
	}
	return out
}

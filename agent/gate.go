package agent

import (
	"context"
	"sync"

	"ai-agent-world/core"
)

// WorldGate coordinates global and per-agent Pause/Resume and single-cycle Step
// across async agent goroutines.
type WorldGate struct {
	hookMu        sync.Mutex // acquired before mu; serializes pause/resume transitions and hooks
	mu            sync.Mutex
	paused        bool
	agentPaused   map[core.AgentID]bool
	stepAll       int64
	stepOne       map[core.AgentID]int
	resumeCh      chan struct{}
	agentResumeCh map[core.AgentID]chan struct{}
	stepCh        map[core.AgentID]chan struct{}

	onPause       func()
	onResume      func()
	onAgentPause  func(core.AgentID)
	onAgentResume func(core.AgentID)
}

// NewWorldGate creates a WorldGate starting either paused or running.
func NewWorldGate(startPaused bool) *WorldGate {
	return &WorldGate{
		paused:        startPaused,
		agentPaused:   make(map[core.AgentID]bool),
		stepOne:       make(map[core.AgentID]int),
		resumeCh:      make(chan struct{}),
		agentResumeCh: make(map[core.AgentID]chan struct{}),
		stepCh:        make(map[core.AgentID]chan struct{}),
	}
}

// SetHooks registers optional callbacks invoked when global pause/resume transitions occur.
func (g *WorldGate) SetHooks(onPause, onResume func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.onPause = onPause
	g.onResume = onResume
}

// SetAgentHooks registers optional callbacks invoked when an individual agent transitions
// between paused and resumed while the world itself is running.
func (g *WorldGate) SetAgentHooks(onPause, onResume func(core.AgentID)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.onAgentPause = onPause
	g.onAgentResume = onResume
}

// IsPaused reports whether the world is globally paused.
func (g *WorldGate) IsPaused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

// IsIndividuallyPaused reports whether id has a per-agent pause flag set.
func (g *WorldGate) IsIndividuallyPaused(id core.AgentID) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.agentPaused[id]
}

// IsAgentPaused reports whether id is paused (either globally or individually).
func (g *WorldGate) IsAgentPaused(id core.AgentID) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused || g.agentPaused[id]
}

// Pause pauses all agent loops and invokes onPause (if set) on transition.
func (g *WorldGate) Pause() bool {
	g.hookMu.Lock()
	defer g.hookMu.Unlock()

	g.mu.Lock()
	if g.paused {
		g.mu.Unlock()
		return false
	}
	g.paused = true
	g.resumeCh = make(chan struct{})
	cb := g.onPause
	g.mu.Unlock()
	if cb != nil {
		cb()
	}
	return true
}

// Resume unpauses the world (individually paused agents stay paused) and invokes onResume
// before releasing waiting runners so containers are unpaused before exec resumes.
func (g *WorldGate) Resume() bool {
	g.hookMu.Lock()
	defer g.hookMu.Unlock()

	g.mu.Lock()
	if !g.paused {
		g.mu.Unlock()
		return false
	}
	cb := g.onResume
	g.mu.Unlock()

	if cb != nil {
		cb()
	}

	g.mu.Lock()
	if g.paused {
		g.paused = false
		ch := g.resumeCh
		g.resumeCh = make(chan struct{})
		close(ch)
	}
	g.mu.Unlock()
	return true
}

// PauseAgent pauses an individual agent without affecting others.
func (g *WorldGate) PauseAgent(id core.AgentID) bool {
	g.hookMu.Lock()
	defer g.hookMu.Unlock()

	g.mu.Lock()
	if g.agentPaused[id] {
		g.mu.Unlock()
		return false
	}
	g.agentPaused[id] = true
	g.agentResumeCh[id] = make(chan struct{})
	cb := g.onAgentPause
	globalPaused := g.paused
	g.mu.Unlock()
	if !globalPaused && cb != nil {
		cb(id)
	}
	return true
}

// ResumeAgent clears an individual agent's pause flag after running onAgentResume
// so its container is unpaused before the runner resumes executing actions.
func (g *WorldGate) ResumeAgent(id core.AgentID) bool {
	g.hookMu.Lock()
	defer g.hookMu.Unlock()

	g.mu.Lock()
	if !g.agentPaused[id] {
		g.mu.Unlock()
		return false
	}
	cb := g.onAgentResume
	globalPaused := g.paused
	g.mu.Unlock()

	if !globalPaused && cb != nil {
		cb(id)
	}

	g.mu.Lock()
	if g.agentPaused[id] {
		delete(g.agentPaused, id)
		if ch, ok := g.agentResumeCh[id]; ok {
			delete(g.agentResumeCh, id)
			close(ch)
		}
	}
	g.mu.Unlock()
	return true
}

// StepAll grants one execution cycle to every registered agent while paused.
func (g *WorldGate) StepAll() {
	g.mu.Lock()
	g.stepAll++
	for id, ch := range g.stepCh {
		g.stepOne[id]++
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	g.mu.Unlock()
}

// StepAgent grants one execution cycle to agentID while paused.
func (g *WorldGate) StepAgent(id core.AgentID) {
	g.mu.Lock()
	g.stepOne[id]++
	ch := g.ensureStepChLocked(id)
	select {
	case ch <- struct{}{}:
	default:
	}
	g.mu.Unlock()
}

// WaitIfPaused blocks while globally or individually paused unless a step token is available
// for id or ctx expires. Returns (true, nil) on a manual step while still paused.
func (g *WorldGate) WaitIfPaused(ctx context.Context, id core.AgentID) (bool, error) {
	for {
		g.mu.Lock()
		globalPaused := g.paused
		localPaused := g.agentPaused[id]
		if !globalPaused && !localPaused {
			g.mu.Unlock()
			return false, nil
		}
		if g.stepOne[id] > 0 {
			g.stepOne[id]--
			g.mu.Unlock()
			return true, nil
		}
		var globalCh <-chan struct{}
		if globalPaused {
			globalCh = g.resumeCh
		}
		var localCh <-chan struct{}
		if localPaused {
			ch, ok := g.agentResumeCh[id]
			if !ok {
				ch = make(chan struct{})
				g.agentResumeCh[id] = ch
			}
			localCh = ch
		}
		sch := g.ensureStepChLocked(id)
		g.mu.Unlock()

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-globalCh:
		case <-localCh:
		case <-sch:
		}
	}
}

func (g *WorldGate) ensureStepChLocked(id core.AgentID) chan struct{} {
	ch, ok := g.stepCh[id]
	if !ok {
		ch = make(chan struct{}, 1)
		g.stepCh[id] = ch
	}
	return ch
}

// Unregister cleans up per-agent channel state when a runner stops.
func (g *WorldGate) Unregister(id core.AgentID) {
	g.mu.Lock()
	delete(g.stepCh, id)
	delete(g.stepOne, id)
	delete(g.agentPaused, id)
	delete(g.agentResumeCh, id)
	g.mu.Unlock()
}

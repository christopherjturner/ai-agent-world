package bus

import (
	"slices"
	"sync"
	"time"

	"ai-agent-world/core"
)

// Handler receives immutable events published on the bus.
// Handlers must not block for extended periods.
type Handler func(core.Event)

type agentSub struct {
	id      string
	agentID core.AgentID
	handler Handler
}

type globalSub struct {
	id      string
	handler Handler
}

// Bus is a thread-safe pub/sub event router assigning monotonic sequence numbers.
// Subscriber slices are copied under RLock and unlocked before invoking handlers
// so callbacks may safely call Unsubscribe or interact with other subsystems.
type Bus struct {
	mu      sync.RWMutex
	seq     int64
	globals []globalSub
	agents  []agentSub
}

// New returns an empty Bus starting at sequence 0 (first event gets Seq 1).
func New() *Bus {
	return &Bus{}
}

// SetSeq advances the internal sequence counter if seq is greater than the current value.
// Used when resuming from a persisted event log or snapshot.
func (b *Bus) SetSeq(seq int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if seq > b.seq {
		b.seq = seq
	}
}

// Seq returns the last assigned sequence number.
func (b *Bus) Seq() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.seq
}

// SubscribeAll registers a handler that receives every published event.
func (b *Bus) SubscribeAll(id string, h Handler) {
	if h == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.globals {
		if b.globals[i].id == id {
			b.globals[i].handler = h
			return
		}
	}
	b.globals = append(b.globals, globalSub{id: id, handler: h})
}

// SubscribeAgent registers a handler that receives global events plus events
// whose Recipients include agentID.
func (b *Bus) SubscribeAgent(id string, agentID core.AgentID, h Handler) {
	if h == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.agents {
		if b.agents[i].id == id {
			b.agents[i] = agentSub{id: id, agentID: agentID, handler: h}
			return
		}
	}
	b.agents = append(b.agents, agentSub{id: id, agentID: agentID, handler: h})
}

// Unsubscribe removes both global and agent subscriptions matching id.
func (b *Bus) Unsubscribe(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.globals = slices.DeleteFunc(b.globals, func(s globalSub) bool { return s.id == id })
	b.agents = slices.DeleteFunc(b.agents, func(s agentSub) bool { return s.id == id })
}

// Publish assigns a monotonic Seq (and Time if zero) and dispatches the event
// to all matching subscribers without holding b.mu.
func (b *Bus) Publish(ev core.Event) core.Event {
	b.mu.Lock()
	b.seq++
	ev.Seq = b.seq
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	if ev.Scope == "" {
		ev.Scope = core.ScopeGlobal
	}
	globals := make([]Handler, len(b.globals))
	for i, s := range b.globals {
		globals[i] = s.handler
	}
	var targeted []Handler
	for _, s := range b.agents {
		if ev.Scope == core.ScopeGlobal || slices.Contains(ev.Recipients, s.agentID) {
			targeted = append(targeted, s.handler)
		}
	}
	b.mu.Unlock()

	for _, h := range globals {
		h(ev)
	}
	for _, h := range targeted {
		h(ev)
	}
	return ev
}

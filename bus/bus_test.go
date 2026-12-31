package bus

import (
	"sync"
	"sync/atomic"
	"testing"

	"ai-agent-world/core"
)

func TestPublishOrderingAndScoping(t *testing.T) {
	b := New()
	var all, alice, bob []core.Event
	b.SubscribeAll("all", func(ev core.Event) { all = append(all, ev) })
	b.SubscribeAgent("alice", "alice", func(ev core.Event) { alice = append(alice, ev) })
	b.SubscribeAgent("bob", "bob", func(ev core.Event) { bob = append(bob, ev) })

	b.Publish(core.Event{Type: core.EventWorldPaused, Scope: core.ScopeGlobal, Summary: "paused"})
	b.Publish(core.Event{Type: core.EventThought, Scope: core.ScopePrivate, Recipients: []core.AgentID{"alice"}, Summary: "hmm"})
	b.Publish(core.Event{Type: core.EventChatMessage, Scope: core.ScopeChannel, Recipients: []core.AgentID{"alice", "bob"}, Summary: "hi"})

	if len(all) != 3 {
		t.Fatalf("expected 3 global events, got %d", len(all))
	}
	if all[0].Seq != 1 || all[1].Seq != 2 || all[2].Seq != 3 {
		t.Fatalf("unexpected seqs: %d %d %d", all[0].Seq, all[1].Seq, all[2].Seq)
	}
	if len(alice) != 3 {
		t.Fatalf("expected alice to receive 3 events, got %d", len(alice))
	}
	if len(bob) != 2 {
		t.Fatalf("expected bob to receive 2 events, got %d", len(bob))
	}
}

func TestReentrantUnsubscribeAndRace(t *testing.T) {
	b := New()
	var called atomic.Int64
	b.SubscribeAll("oneshot", func(core.Event) {
		called.Add(1)
		b.Unsubscribe("oneshot")
	})
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				b.Publish(core.Event{Type: core.EventAgentWake, Summary: "wake"})
			}
		}()
	}
	wg.Wait()
	if called.Load() < 1 {
		t.Fatal("expected oneshot handler to run at least once")
	}
}

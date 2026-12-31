package agent

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ai-agent-world/bus"
	"ai-agent-world/chat"
	"ai-agent-world/core"
	"ai-agent-world/sandbox"
)

type funcBackend struct {
	fn func(ctx context.Context, tc TurnContext) (Decision, error)
}

func (f funcBackend) Decide(ctx context.Context, tc TurnContext) (Decision, error) {
	return f.fn(ctx, tc)
}

func TestRunnerExecChatGoalAndWake(t *testing.T) {
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b})
	rt := sandbox.NewFakeRuntime()
	gate := NewWorldGate(false)

	aliceInfo, _ := rt.EnsureContainer(context.Background(), sandbox.ContainerSpec{Name: "aw-alice"})
	aliceState := core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice", ContainerID: aliceInfo.ID, IP: aliceInfo.IP}
	bobState := core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob"}
	chatSvc.RegisterAgent(aliceState)
	chatSvc.RegisterAgent(bobState)

	var seenGoals sync.Mutex
	var goals []string
	var callCount atomic.Int32
	done := make(chan struct{})

	var worldGoal atomic.Value
	worldGoal.Store("Initial world goal")

	r := NewRunner(Config{
		State:            aliceState,
		MinCycleInterval: 5 * time.Second,
		MinWakeInterval:  50 * time.Millisecond,
		MaxStepsPerCycle: 4,
		WorldGoalFn:      func() string { return worldGoal.Load().(string) },
		Memory:           MemoryConfig{RecallMaxResults: 5},
	}, rt, chatSvc, b, gate, funcBackend{fn: func(_ context.Context, tc TurnContext) (Decision, error) {
		n := callCount.Add(1)
		seenGoals.Lock()
		goals = append(goals, tc.WorldGoal+"|"+tc.AgentGoal)
		seenGoals.Unlock()
		switch n {
		case 1:
			return Decision{Thought: "running probe", Action: Action{Kind: ActionExec, Command: "echo hi"}}, nil
		case 2:
			return Decision{Action: Action{Kind: ActionSendMessage, To: "#general", Body: "hello"}}, nil
		case 3:
			return Decision{Action: Action{Kind: ActionMemory, SubAction: "remember", Text: "booted sandbox successfully"}}, nil
		case 4:
			return Decision{Action: Action{Kind: ActionWait, Seconds: 300, WakeOn: "dm"}}, nil
		case 5:
			// Woken by SetGoal!
			close(done)
			return Decision{Action: Action{Kind: ActionWait, Seconds: 300, WakeOn: "dm"}}, nil
		default:
			return Decision{Action: Action{Kind: ActionWait, Seconds: 300}}, nil
		}
	}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(ctx)

	// Wait until alice enters sleep after cycle 1.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if r.State().Status == core.StatusSleeping {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r.State().Status != core.StatusSleeping {
		t.Fatalf("expected alice to sleep, status=%s", r.State().Status)
	}

	// Updating her goal must wake her immediately even though she sleeps for 300s on dm.
	r.SetGoal("Write a Python echo server")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SetGoal wakeup")
	}

	cancel()
	seenGoals.Lock()
	last := goals[len(goals)-1]
	seenGoals.Unlock()
	if !strings.Contains(last, "Write a Python echo server") {
		t.Fatalf("expected updated agent goal in turn context, got %q", last)
	}
	if len(rt.ExecLog) != 1 || rt.ExecLog[0].Request.Command != "echo hi" {
		t.Fatalf("unexpected exec log: %+v", rt.ExecLog)
	}
	bobMsgs := chatSvc.DrainUnread("bob")
	if len(bobMsgs) != 1 || bobMsgs[0].Body != "hello" {
		t.Fatalf("unexpected bob inbox: %+v", bobMsgs)
	}
}

func TestWorldGatePauseAndStep(t *testing.T) {
	gate := NewWorldGate(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var passed atomic.Int32
	go func() {
		manual, err := gate.WaitIfPaused(ctx, "alice")
		if err == nil && manual {
			passed.Add(1)
		}
	}()
	time.Sleep(30 * time.Millisecond)
	if passed.Load() != 0 {
		t.Fatal("gate should block while paused")
	}
	gate.StepAgent("alice")
	time.Sleep(30 * time.Millisecond)
	if passed.Load() != 1 {
		t.Fatal("StepAgent should release one manual step")
	}
}

func TestMemoryFuzzyRecall(t *testing.T) {
	m := newMemoryState()
	m.addJournal(1, "Started Flask status server on port 8080", time.Now())
	m.addJournal(2, "Discovered Bob running sqlite cache", time.Now())
	hits := m.recall("flask server", 3)
	if len(hits) == 0 || !strings.Contains(hits[0].Text, "Flask") {
		t.Fatalf("unexpected recall hits: %+v", hits)
	}
}

func TestRunnerChatWakeRateLimitAndUrgentDirectiveBypass(t *testing.T) {
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b, DuplicateWindow: -1})
	rt := sandbox.NewFakeRuntime()
	gate := NewWorldGate(false)

	aliceInfo, _ := rt.EnsureContainer(context.Background(), sandbox.ContainerSpec{Name: "aw-alice"})
	aliceState := core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice", ContainerID: aliceInfo.ID, IP: aliceInfo.IP}
	bobState := core.AgentState{ID: "bob", Slot: "bob", Name: "Bob", Hostname: "bob"}
	chatSvc.RegisterAgent(aliceState)
	chatSvc.RegisterAgent(bobState)

	var calls atomic.Int32
	r := NewRunner(Config{
		State:              aliceState,
		MinCycleInterval:   5 * time.Second,
		MinWakeInterval:    10 * time.Millisecond,
		MaxChatWakesPerMin: 1,
		MaxStepsPerCycle:   2,
	}, rt, chatSvc, b, gate, funcBackend{fn: func(_ context.Context, _ TurnContext) (Decision, error) {
		calls.Add(1)
		return Decision{Action: Action{Kind: ActionWait, Seconds: 300, WakeOn: "any"}}, nil
	}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(ctx)

	waitForSleep := func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if r.State().Status == core.StatusSleeping {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("timed out waiting for sleep")
	}

	waitForSleep()
	if calls.Load() != 1 {
		t.Fatalf("expected 1 initial call, got %d", calls.Load())
	}

	// 1st chat message wakes Alice (uses her 1/min budget).
	if _, err := chatSvc.Send("bob", "#general", "msg 1", core.SourceTool); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && calls.Load() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 1st chat wake to run cycle 2, got calls=%d", calls.Load())
	}
	waitForSleep()

	// 2nd chat message within the same minute must be deferred by MaxChatWakesPerMin.
	if _, err := chatSvc.Send("bob", "#general", "msg 2", core.SourceTool); err != nil {
		t.Fatalf("send 2: %v", err)
	}
	time.Sleep(120 * time.Millisecond)
	if calls.Load() != 2 {
		t.Fatalf("expected 2nd chat wake to be throttled, got calls=%d", calls.Load())
	}

	// Admin directive still bypasses the chat wake throttle immediately!
	r.SendDirective("wake now")
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && calls.Load() < 3 {
		time.Sleep(10 * time.Millisecond)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected directive to bypass wake throttle, got calls=%d", calls.Load())
	}
}

func TestWorldGatePerAgentPauseResumeAndStep(t *testing.T) {
	gate := NewWorldGate(false)
	var pausedEvents, resumedEvents []core.AgentID
	gate.SetAgentHooks(
		func(id core.AgentID) { pausedEvents = append(pausedEvents, id) },
		func(id core.AgentID) { resumedEvents = append(resumedEvents, id) },
	)

	if !gate.PauseAgent("alice") {
		t.Fatal("expected PauseAgent(alice) to transition")
	}
	if !gate.IsAgentPaused("alice") || !gate.IsIndividuallyPaused("alice") {
		t.Fatal("expected alice to be paused")
	}
	if gate.IsAgentPaused("bob") {
		t.Fatal("bob should not be paused")
	}

	// Global pause + resume must keep alice paused.
	gate.Pause()
	gate.Resume()
	if !gate.IsAgentPaused("alice") {
		t.Fatal("alice should remain paused after global resume")
	}

	// StepAgent releases one cycle while alice stays individually paused.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan bool, 1)
	go func() {
		manual, err := gate.WaitIfPaused(ctx, "alice")
		done <- (err == nil && manual)
	}()
	gate.StepAgent("alice")
	if !<-done {
		t.Fatal("expected StepAgent(alice) to yield one manual step")
	}
	if !gate.IsAgentPaused("alice") {
		t.Fatal("alice should stay paused after manual step")
	}

	if !gate.ResumeAgent("alice") {
		t.Fatal("expected ResumeAgent(alice) to transition")
	}
	if gate.IsAgentPaused("alice") || len(pausedEvents) != 1 || len(resumedEvents) != 1 {
		t.Fatalf("unexpected gate state: paused=%v resumed=%v", pausedEvents, resumedEvents)
	}
}

func TestRunnerBudgetWarningsExhaustionAndTopUp(t *testing.T) {
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b})
	rt := sandbox.NewFakeRuntime()
	gate := NewWorldGate(false)

	r := NewRunner(Config{
		State: core.AgentState{
			ID:        "alice",
			Slot:      "alice",
			Name:      "Alice",
			Hostname:  "alice",
			BudgetUSD: 0.10,
		},
	}, rt, chatSvc, b, gate, funcBackend{fn: func(_ context.Context, _ TurnContext) (Decision, error) {
		return Decision{Action: Action{Kind: ActionWait, Seconds: 60}}, nil
	}})

	if ex := r.RecordSpend(0.081); ex {
		t.Fatal("should not exhaust at 81%")
	}
	tc := r.buildTurnContext(1, nil)
	if !strings.Contains(tc.BudgetWarning, "LOW BUDGET") {
		t.Fatalf("expected LOW BUDGET warning at 81%%, got %q", tc.BudgetWarning)
	}

	if ex := r.RecordSpend(0.02); !ex {
		t.Fatal("expected exhaustion at $0.101 / $0.10")
	}

	newBudget, wasPaused, st := r.SetBudget(0, 0.10)
	if !wasPaused || newBudget < 0.20 || st.LastError != "" {
		t.Fatalf("expected top-up to clear budget pause: newBudget=%.4f wasPaused=%v err=%q", newBudget, wasPaused, st.LastError)
	}
}

func TestRunnerPreservesFinalStepFeedbackAcrossCycles(t *testing.T) {
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b})
	rt := sandbox.NewFakeRuntime()
	rt.ExecFunc = func(_ context.Context, _ string, req sandbox.ExecRequest) (sandbox.ExecResult, error) {
		return sandbox.ExecResult{Stdout: "out:" + req.Command + "\n", ExitCode: 0}, nil
	}
	gate := NewWorldGate(false)

	aliceInfo, _ := rt.EnsureContainer(context.Background(), sandbox.ContainerSpec{Name: "aw-alice"})
	aliceState := core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice", ContainerID: aliceInfo.ID, IP: aliceInfo.IP}
	chatSvc.RegisterAgent(aliceState)

	var seenFB string
	var call atomic.Int32
	done := make(chan struct{})

	r := NewRunner(Config{
		State:            aliceState,
		MinCycleInterval: 5 * time.Millisecond,
		MaxStepsPerCycle: 2,
	}, rt, chatSvc, b, gate, funcBackend{fn: func(_ context.Context, tc TurnContext) (Decision, error) {
		n := call.Add(1)
		switch n {
		case 1:
			return Decision{Action: Action{Kind: ActionExec, Command: "cmd1"}}, nil
		case 2:
			return Decision{Action: Action{Kind: ActionExec, Command: "cmd2"}}, nil
		case 3:
			if tc.LastFeedback != nil {
				seenFB = tc.LastFeedback.Output
			}
			close(done)
			return Decision{Action: Action{Kind: ActionWait, Seconds: 60}}, nil
		default:
			return Decision{Action: Action{Kind: ActionWait, Seconds: 60}}, nil
		}
	}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(ctx)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cycle 2 step 1")
	}
	if !strings.Contains(seenFB, "out:cmd2") {
		t.Fatalf("expected cycle 2 step 1 to receive step 2 exec feedback, got %q", seenFB)
	}
}

func TestRunnerPauseMidDecideWaitsForResumeHookBeforeExec(t *testing.T) {
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b})
	rt := sandbox.NewFakeRuntime()
	gate := NewWorldGate(false)

	var resumed atomic.Bool
	var execSawResumed atomic.Bool
	var execRan atomic.Bool
	done := make(chan struct{})
	inDecide := make(chan struct{})
	releaseDecide := make(chan struct{})

	gate.SetHooks(nil, func() {
		time.Sleep(20 * time.Millisecond)
		resumed.Store(true)
	})
	rt.ExecFunc = func(_ context.Context, _ string, _ sandbox.ExecRequest) (sandbox.ExecResult, error) {
		execSawResumed.Store(resumed.Load())
		execRan.Store(true)
		close(done)
		return sandbox.ExecResult{Stdout: "ok\n", ExitCode: 0}, nil
	}

	aliceInfo, _ := rt.EnsureContainer(context.Background(), sandbox.ContainerSpec{Name: "aw-alice"})
	aliceState := core.AgentState{ID: "alice", Slot: "alice", Name: "Alice", Hostname: "alice", ContainerID: aliceInfo.ID, IP: aliceInfo.IP}
	chatSvc.RegisterAgent(aliceState)

	var call atomic.Int32
	r := NewRunner(Config{
		State:            aliceState,
		MinCycleInterval: 10 * time.Millisecond,
		MaxStepsPerCycle: 2,
	}, rt, chatSvc, b, gate, funcBackend{fn: func(_ context.Context, _ TurnContext) (Decision, error) {
		if call.Add(1) == 1 {
			close(inDecide)
			<-releaseDecide
			return Decision{Action: Action{Kind: ActionExec, Command: "echo after-resume"}}, nil
		}
		return Decision{Action: Action{Kind: ActionWait, Seconds: 60}}, nil
	}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(ctx)

	<-inDecide
	gate.Pause()
	close(releaseDecide)

	time.Sleep(50 * time.Millisecond)
	if execRan.Load() {
		t.Fatal("exec must not run while world is paused")
	}

	gate.Resume()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for exec after resume")
	}
	if !execSawResumed.Load() {
		t.Fatal("expected onResume hook to complete before exec ran")
	}
}

func TestMemorySoulValidationHistoryRecallAndFadeImmunity(t *testing.T) {
	m := newMemoryState()
	now := time.Now().UTC().Truncate(time.Second)

	if _, _, err := m.setSoul(1, "   ", now, 50); err == nil {
		t.Fatal("expected empty soul to error")
	}
	if _, _, err := m.setSoul(1, strings.Repeat("a", 51), now, 50); err == nil {
		t.Fatal("expected over-limit soul to error")
	}

	n, maxC, err := m.setSoul(2, "Mood: curious about pigeons.", now, 100)
	if err != nil || n == 0 || maxC != 100 {
		t.Fatalf("unexpected setSoul result: n=%d max=%d err=%v", n, maxC, err)
	}
	if len(m.SoulHistory) != 0 {
		t.Fatalf("first write should not create history, got %d", len(m.SoulHistory))
	}

	// Same content does not push duplicate history.
	if _, _, err := m.setSoul(3, "Mood: curious about pigeons.", now.Add(time.Minute), 100); err != nil {
		t.Fatalf("setSoul same text: %v", err)
	}
	if len(m.SoulHistory) != 0 {
		t.Fatalf("identical rewrite should not push history, got %d", len(m.SoulHistory))
	}

	// Rewriting pushes prior snapshot and caps history at maxSoulHistory.
	for i := range maxSoulHistory + 5 {
		ts := now.Add(time.Duration(i+2) * time.Minute)
		if _, _, err := m.setSoul(int64(i+4), "Mood iteration "+string(rune('A'+i)), ts, 100); err != nil {
			t.Fatalf("setSoul %d: %v", i, err)
		}
	}
	if len(m.SoulHistory) != maxSoulHistory {
		t.Fatalf("expected history capped at %d, got %d", maxSoulHistory, len(m.SoulHistory))
	}

	// Snapshot/restore preserves all soul fields defensively.
	snap := m.snapshot()
	m2 := newMemoryState()
	m2.restore(snap)
	if m2.Soul != m.Soul || m2.SoulUpdatedCycle != m.SoulUpdatedCycle || len(m2.SoulHistory) != len(m.SoulHistory) {
		t.Fatalf("restore mismatch: got cycle=%d hist=%d", m2.SoulUpdatedCycle, len(m2.SoulHistory))
	}

	// Fading never touches soul.
	oldTime := now.Add(-100 * time.Hour)
	m2.SoulUpdatedAt = oldTime
	m2.addJournal(1, "old fact", oldTime)
	m2.addJournal(2, "recent fact", now)
	fj, fn := m2.collectFading(MemoryConfig{
		FadeEnabled:       true,
		JournalFadeAge:    time.Hour,
		JournalKeepRecent: 1,
		NoteFadeAge:       time.Hour,
	}, now)
	m2.markArchived(fj, fn, now)
	if m2.Soul == "" || !m2.SoulUpdatedAt.Equal(oldTime) {
		t.Fatalf("fading modified soul unexpectedly: %q @ %v", m2.Soul, m2.SoulUpdatedAt)
	}

	// Recall searches soul content with kind "soul".
	m2.Soul = "I admire stillwater's calm minimalism."
	hits := m2.recall("stillwater calm", 5)
	foundSoul := false
	for _, h := range hits {
		if h.Kind == "soul" && strings.Contains(h.Text, "stillwater") {
			foundSoul = true
		}
	}
	if !foundSoul {
		t.Fatalf("expected recall to return soul hit, got %+v", hits)
	}
}

func TestRunnerExecSoulCallbackEventAndTurnContext(t *testing.T) {
	b := bus.New()
	chatSvc := chat.NewService(chat.Options{Bus: b})
	rt := sandbox.NewFakeRuntime()
	gate := NewWorldGate(false)

	var gotEvents []core.Event
	var evMu sync.Mutex
	b.SubscribeAll("test-soul", func(ev core.Event) {
		if ev.Type == core.EventSoulUpdated {
			evMu.Lock()
			gotEvents = append(gotEvents, ev)
			evMu.Unlock()
		}
	})

	var cbText string
	var cbCycle int64
	r := NewRunner(Config{
		State: core.AgentState{
			ID:         "alice",
			Slot:       "alice",
			Name:       "Alice",
			Hostname:   "alice",
			CycleCount: 7,
		},
		Memory: MemoryConfig{
			SoulMaxChars:         200,
			SoulNudgeEveryCycles: 15,
		},
		OnSoulChange: func(_ core.AgentState, soul string, cycle int64, _ time.Time) {
			cbText = soul
			cbCycle = cycle
		},
	}, rt, chatSvc, b, gate, funcBackend{})

	fb := r.execAction(context.Background(), r.State(), Action{Kind: ActionSoul, Text: "Feeling bold after shipping the wiki."})
	if fb.IsError || !strings.Contains(fb.Output, "cycle 7") {
		t.Fatalf("unexpected soul action feedback: %+v", fb)
	}
	info := r.SoulInfo()
	if info.Text != "Feeling bold after shipping the wiki." || info.UpdatedCycle != 7 || info.Revisions != 0 {
		t.Fatalf("unexpected SoulInfo: %+v", info)
	}
	if cbText != info.Text || cbCycle != 7 {
		t.Fatalf("OnSoulChange mismatch: text=%q cycle=%d", cbText, cbCycle)
	}
	tc := r.buildTurnContext(1, nil)
	if tc.Soul != info.Text || tc.SoulUpdatedCycle != 7 || tc.SoulNudgeEveryCycles != 15 {
		t.Fatalf("TurnContext missing soul fields: %+v", tc)
	}

	evMu.Lock()
	evCount := len(gotEvents)
	var evSum string
	if evCount > 0 {
		evSum = gotEvents[0].Summary
	}
	evMu.Unlock()
	if evCount != 1 || !strings.Contains(evSum, "SOUL.md") {
		t.Fatalf("expected 1 soul_updated event, got %d (%q)", evCount, evSum)
	}
}

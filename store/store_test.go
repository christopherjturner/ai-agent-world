package store

import (
	"path/filepath"
	"testing"
	"time"

	"ai-agent-world/core"
)

func TestFileStoreAppendAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "events.jsonl")

	fs, err := NewFileStore(path, 3)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	for i := int64(1); i <= 5; i++ {
		if err := fs.Append(core.Event{
			Seq:     i,
			Time:    time.Now().UTC(),
			Type:    core.EventChatMessage,
			Scope:   core.ScopeGlobal,
			Summary: "msg",
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fs2, err := NewFileStore(path, 3)
	if err != nil {
		t.Fatalf("reopen NewFileStore: %v", err)
	}
	defer fs2.Close()

	if fs2.MaxSeq() != 5 {
		t.Fatalf("MaxSeq = %d, want 5", fs2.MaxSeq())
	}
	recent, err := fs2.Recent(10)
	if err != nil {
		t.Fatalf("Recent: %v", err)
	}
	if len(recent) != 3 || recent[0].Seq != 3 || recent[2].Seq != 5 {
		t.Fatalf("unexpected recent events: %+v", recent)
	}
}

func TestSaveAndLoadStateAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "world.json")

	loaded, err := LoadState(path)
	if err != nil || loaded != nil {
		t.Fatalf("expected (nil, nil) for missing file, got (%v, %v)", loaded, err)
	}

	orig := WorldSnapshot{
		EventSeq: 42,
		World: core.WorldMeta{
			WorldID:         "w1",
			Goal:            "Build a shared wiki on hub.",
			StartedAt:       time.Now().UTC().Truncate(time.Second),
			ChroniclePeriod: 2,
		},
		Agents: []SavedAgent{
			{
				State: core.AgentState{
					ID:       "alice",
					Slot:     "alice",
					Name:     "Alice",
					Hostname: "alice",
					Goal:     "Monitor peers.",
					Status:   core.StatusSleeping,
				},
				Memory: MemorySnapshot{
					LongTermMemory:   "Met Bob.",
					Notes:            map[string]NoteEntry{"todo": {Key: "todo", Value: "check hub"}},
					NextJournalID:    2,
					Soul:             "Mood: curious.",
					SoulUpdatedAt:    time.Now().UTC().Truncate(time.Second),
					SoulUpdatedCycle: 12,
					SoulHistory: []SoulRevision{
						{Cycle: 3, Time: time.Now().UTC().Truncate(time.Second).Add(-time.Hour), Text: "Mood: shy."},
					},
				},
			},
		},
		Chat: ChatSnapshot{
			NextMessageID: 4,
			Channels:      []core.Channel{{Name: "general", Members: []core.AgentID{"alice"}}},
			Messages:      []core.Message{{ID: 3, Channel: "general", FromID: "alice", FromName: "Alice", Body: "hello", Source: core.SourceTool}},
			Cursors:       map[core.AgentID]int64{"alice": 3},
		},
	}

	if err := SaveState(path, orig); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	got, err := LoadState(path)
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if got.Version != SnapshotVersion || got.EventSeq != 42 {
		t.Fatalf("unexpected header: version=%d seq=%d", got.Version, got.EventSeq)
	}
	if got.World.Goal != orig.World.Goal {
		t.Fatalf("world goal mismatch: %q", got.World.Goal)
	}
	if len(got.Agents) != 1 || got.Agents[0].State.Goal != "Monitor peers." {
		t.Fatalf("agent mismatch: %+v", got.Agents)
	}
	mem := got.Agents[0].Memory
	if mem.Soul != "Mood: curious." || mem.SoulUpdatedCycle != 12 || len(mem.SoulHistory) != 1 || mem.SoulHistory[0].Text != "Mood: shy." {
		t.Fatalf("soul memory round-trip mismatch: %+v", mem)
	}
	if got.Chat.NextMessageID != 4 || len(got.Chat.Messages) != 1 {
		t.Fatalf("chat mismatch: %+v", got.Chat)
	}
}

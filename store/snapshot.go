package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"ai-agent-world/core"
)

// SnapshotVersion is the current persisted world.json format version.
const SnapshotVersion = 1

// JournalEntry stores a private agent memory entry.
type JournalEntry struct {
	ID         int64     `json:"id"`
	Time       time.Time `json:"time"`
	Cycle      int64     `json:"cycle"`
	Text       string    `json:"text"`
	Archived   bool      `json:"archived,omitempty"`
	ArchivedAt time.Time `json:"archived_at,omitempty"`
}

// NoteEntry stores a private key-value note for an agent.
type NoteEntry struct {
	Key        string    `json:"key"`
	Value      string    `json:"value"`
	UpdatedAt  time.Time `json:"updated_at"`
	Archived   bool      `json:"archived,omitempty"`
	ArchivedAt time.Time `json:"archived_at,omitempty"`
}

// SoulRevision records a prior snapshot of an agent's SOUL.md before a rewrite.
type SoulRevision struct {
	Cycle int64     `json:"cycle"`
	Time  time.Time `json:"time"`
	Text  string    `json:"text"`
}

// MemorySnapshot captures an agent's persisted cognitive memory.
type MemorySnapshot struct {
	LongTermMemory   string               `json:"long_term_memory,omitempty"`
	Notes            map[string]NoteEntry `json:"notes,omitempty"`
	Journal          []JournalEntry       `json:"journal,omitempty"`
	Thoughts         []string             `json:"thoughts,omitempty"`
	NextJournalID    int64                `json:"next_journal_id,omitempty"`
	Soul             string               `json:"soul,omitempty"`
	SoulUpdatedAt    time.Time            `json:"soul_updated_at,omitempty"`
	SoulUpdatedCycle int64                `json:"soul_updated_cycle,omitempty"`
	SoulHistory      []SoulRevision       `json:"soul_history,omitempty"`
}

// SavedAgent captures persistent identity, task/goal, container ID, and memory for an agent.
type SavedAgent struct {
	State             core.AgentState `json:"state"`
	Memory            MemorySnapshot  `json:"memory"`
	PendingDirectives []string        `json:"pending_directives,omitempty"`
	WakeOn            string          `json:"wake_on,omitempty"`
}

// ChatSnapshot captures persistent chat channels, messages, and per-agent unread cursors.
type ChatSnapshot struct {
	NextMessageID int64                  `json:"next_message_id"`
	Channels      []core.Channel         `json:"channels,omitempty"`
	Messages      []core.Message         `json:"messages,omitempty"`
	Cursors       map[core.AgentID]int64 `json:"cursors,omitempty"`
}

// WorldSnapshot is the top-level atomic persistence record written to data/world.json.
type WorldSnapshot struct {
	Version  int              `json:"version"`
	SavedAt  time.Time        `json:"saved_at"`
	EventSeq int64            `json:"event_seq"`
	World    core.WorldMeta   `json:"world"`
	Org      *core.OrgState   `json:"org,omitempty"`
	Forge    *core.ForgeState `json:"forge,omitempty"`
	Agents   []SavedAgent     `json:"agents,omitempty"`
	Chat     ChatSnapshot     `json:"chat"`
}

// SaveState writes snap atomically using write-sync-rename in the target directory.
func SaveState(path string, snap WorldSnapshot) error {
	if path == "" {
		return fmt.Errorf("state path is empty")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create state dir %q: %w", dir, err)
	}
	snap.Version = SnapshotVersion
	if snap.SavedAt.IsZero() {
		snap.SavedAt = time.Now().UTC()
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state snapshot: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".world-*.json.tmp")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("write temp state file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync temp state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp state file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename temp state file: %w", err)
	}
	return nil
}

// LoadState reads and validates a persisted WorldSnapshot.
// Returns (nil, nil) if path does not exist.
func LoadState(path string) (*WorldSnapshot, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read state %q: %w", path, err)
	}
	var snap WorldSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode state %q: %w", path, err)
	}
	if snap.Version != 0 && snap.Version != SnapshotVersion {
		return nil, fmt.Errorf("unsupported snapshot version %d (expected %d)", snap.Version, SnapshotVersion)
	}
	return &snap, nil
}

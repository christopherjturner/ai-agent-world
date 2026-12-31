package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"ai-agent-world/core"
)

// EventStore persists immutable diagnostic events.
type EventStore interface {
	Append(ev core.Event) error
	Recent(limit int) ([]core.Event, error)
	Close() error
}

// MemoryStore is an in-memory EventStore for tests.
type MemoryStore struct {
	mu     sync.Mutex
	events []core.Event
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

func (m *MemoryStore) Append(ev core.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, ev)
	return nil
}

func (m *MemoryStore) Recent(limit int) ([]core.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return tailEvents(m.events, limit), nil
}

func (m *MemoryStore) Close() error { return nil }

// FileStore appends events as JSON lines to disk and keeps a bounded recent cache.
type FileStore struct {
	mu     sync.Mutex
	path   string
	file   *os.File
	maxMem int
	recent []core.Event
}

// NewFileStore opens or creates an append-only JSONL event log.
func NewFileStore(path string, maxRecent int) (*FileStore, error) {
	if maxRecent <= 0 {
		maxRecent = 500
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create event log dir: %w", err)
	}
	recent, err := loadRecentJSONL(path, maxRecent)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read existing event log: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open event log %q: %w", path, err)
	}
	return &FileStore{
		path:   path,
		file:   f,
		maxMem: maxRecent,
		recent: recent,
	}, nil
}

func (s *FileStore) Append(ev core.Event) error {
	line, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	line = append(line, '\n')

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return fmt.Errorf("event store closed")
	}
	if _, err := s.file.Write(line); err != nil {
		return fmt.Errorf("write event log: %w", err)
	}
	s.recent = append(s.recent, ev)
	if len(s.recent) > s.maxMem {
		drop := len(s.recent) - s.maxMem
		s.recent = append([]core.Event(nil), s.recent[drop:]...)
	}
	return nil
}

func (s *FileStore) Recent(limit int) ([]core.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return tailEvents(s.recent, limit), nil
}

// MaxSeq returns the highest event sequence observed in the loaded tail.
func (s *FileStore) MaxSeq() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var maxSeq int64
	for _, ev := range s.recent {
		if ev.Seq > maxSeq {
			maxSeq = ev.Seq
		}
	}
	return maxSeq
}

func (s *FileStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

func loadRecentJSONL(path string, maxRecent int) ([]core.Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var events []core.Event
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var ev core.Event
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		events = append(events, ev)
		if len(events) > maxRecent*2 {
			events = append([]core.Event(nil), events[len(events)-maxRecent:]...)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return tailEvents(events, maxRecent), nil
}

func tailEvents(events []core.Event, limit int) []core.Event {
	if limit <= 0 || limit > len(events) {
		limit = len(events)
	}
	out := make([]core.Event, limit)
	copy(out, events[len(events)-limit:])
	return out
}

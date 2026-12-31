package agent

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"ai-agent-world/store"
)

const (
	maxStoredThoughts   = 200
	defaultSoulMaxChars = 2500
	maxSoulHistory      = 20
)

// ConsolidationInput carries fading journal/note entries to summarize into LongTermMemory.
type ConsolidationInput struct {
	AgentName      string
	CurrentMemory  string
	FadingJournals []store.JournalEntry
	FadingNotes    []store.NoteEntry
}

// Consolidator summarizes faded agent memories into a compact LongTermMemory string.
type Consolidator interface {
	Consolidate(ctx context.Context, in ConsolidationInput) (string, error)
}

// MemoryConfig configures fading thresholds, recall limits, and SOUL.md constraints.
type MemoryConfig struct {
	FadeEnabled          bool
	JournalFadeAge       time.Duration
	JournalKeepRecent    int
	NoteFadeAge          time.Duration
	RecallMaxResults     int
	SoulMaxChars         int
	SoulNudgeEveryCycles int
}

// RecallResult represents a single fuzzy-matched memory entry.
type RecallResult struct {
	Kind     string    `json:"kind"` // journal, note, thought, ltm, soul
	Score    float64   `json:"score"`
	Time     time.Time `json:"time,omitempty"`
	Text     string    `json:"text"`
	Archived bool      `json:"archived,omitempty"`
}

// MemoryState owns an agent's private notes, journal, thoughts, long-term summary, and living SOUL.md.
// Callers must hold the Runner's stateMu when accessing fields.
type MemoryState struct {
	LongTermMemory   string
	Notes            map[string]store.NoteEntry
	Journal          []store.JournalEntry
	Thoughts         []string
	NextJournalID    int64
	Soul             string
	SoulUpdatedAt    time.Time
	SoulUpdatedCycle int64
	SoulHistory      []store.SoulRevision
}

func newMemoryState() MemoryState {
	return MemoryState{
		Notes:         make(map[string]store.NoteEntry),
		NextJournalID: 1,
	}
}

func (m *MemoryState) restore(snap store.MemorySnapshot) {
	m.LongTermMemory = snap.LongTermMemory
	if snap.Notes != nil {
		m.Notes = make(map[string]store.NoteEntry, len(snap.Notes))
		for k, v := range snap.Notes {
			m.Notes[k] = v
		}
	} else {
		m.Notes = make(map[string]store.NoteEntry)
	}
	m.Journal = append([]store.JournalEntry(nil), snap.Journal...)
	m.Thoughts = append([]string(nil), snap.Thoughts...)
	m.NextJournalID = snap.NextJournalID
	m.Soul = snap.Soul
	m.SoulUpdatedAt = snap.SoulUpdatedAt
	m.SoulUpdatedCycle = snap.SoulUpdatedCycle
	m.SoulHistory = append([]store.SoulRevision(nil), snap.SoulHistory...)
	if m.NextJournalID <= 0 {
		m.NextJournalID = 1
		for _, j := range m.Journal {
			if j.ID >= m.NextJournalID {
				m.NextJournalID = j.ID + 1
			}
		}
	}
}

func (m *MemoryState) snapshot() store.MemorySnapshot {
	notes := make(map[string]store.NoteEntry, len(m.Notes))
	for k, v := range m.Notes {
		notes[k] = v
	}
	return store.MemorySnapshot{
		LongTermMemory:   m.LongTermMemory,
		Notes:            notes,
		Journal:          append([]store.JournalEntry(nil), m.Journal...),
		Thoughts:         append([]string(nil), m.Thoughts...),
		NextJournalID:    m.NextJournalID,
		Soul:             m.Soul,
		SoulUpdatedAt:    m.SoulUpdatedAt,
		SoulUpdatedCycle: m.SoulUpdatedCycle,
		SoulHistory:      append([]store.SoulRevision(nil), m.SoulHistory...),
	}
}

func (m *MemoryState) setSoul(cycle int64, text string, now time.Time, maxChars int) (int, int, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0, 0, fmt.Errorf("soul content is required")
	}
	if maxChars <= 0 {
		maxChars = defaultSoulMaxChars
	}
	n := utf8.RuneCountInString(text)
	if n > maxChars {
		return 0, maxChars, fmt.Errorf("soul content is too long (%d chars, max %d) — revise and distill rather than appending", n, maxChars)
	}
	if m.Soul != "" && m.Soul != text {
		m.SoulHistory = append(m.SoulHistory, store.SoulRevision{
			Cycle: m.SoulUpdatedCycle,
			Time:  m.SoulUpdatedAt,
			Text:  m.Soul,
		})
		if len(m.SoulHistory) > maxSoulHistory {
			m.SoulHistory = append([]store.SoulRevision(nil), m.SoulHistory[len(m.SoulHistory)-maxSoulHistory:]...)
		}
	}
	m.Soul = text
	m.SoulUpdatedAt = now
	m.SoulUpdatedCycle = cycle
	return n, maxChars, nil
}

func (m *MemoryState) addThought(thought string) {
	thought = strings.TrimSpace(thought)
	if thought == "" {
		return
	}
	m.Thoughts = append(m.Thoughts, thought)
	if len(m.Thoughts) > maxStoredThoughts {
		m.Thoughts = append([]string(nil), m.Thoughts[len(m.Thoughts)-maxStoredThoughts:]...)
	}
}

func (m *MemoryState) addJournal(cycle int64, text string, now time.Time) store.JournalEntry {
	entry := store.JournalEntry{
		ID:    m.NextJournalID,
		Time:  now,
		Cycle: cycle,
		Text:  strings.TrimSpace(text),
	}
	m.NextJournalID++
	m.Journal = append(m.Journal, entry)
	return entry
}

func (m *MemoryState) activeNotes() map[string]string {
	out := make(map[string]string)
	for k, n := range m.Notes {
		if !n.Archived {
			out[k] = n.Value
		}
	}
	return out
}

func (m *MemoryState) activeJournal(limit int) []store.JournalEntry {
	var out []store.JournalEntry
	for _, j := range m.Journal {
		if !j.Archived {
			out = append(out, j)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out
}

func (m *MemoryState) collectFading(cfg MemoryConfig, now time.Time) ([]store.JournalEntry, []store.NoteEntry) {
	if !cfg.FadeEnabled {
		return nil, nil
	}
	var activeIdx []int
	for i, j := range m.Journal {
		if !j.Archived {
			activeIdx = append(activeIdx, i)
		}
	}
	var fadingJ []store.JournalEntry
	if cfg.JournalFadeAge > 0 && len(activeIdx) > cfg.JournalKeepRecent {
		cutoff := now.Add(-cfg.JournalFadeAge)
		eligible := len(activeIdx) - cfg.JournalKeepRecent
		for k := range eligible {
			j := m.Journal[activeIdx[k]]
			if !j.Time.After(cutoff) {
				fadingJ = append(fadingJ, j)
			}
		}
	}
	var fadingN []store.NoteEntry
	if cfg.NoteFadeAge > 0 {
		cutoff := now.Add(-cfg.NoteFadeAge)
		for _, n := range m.Notes {
			if !n.Archived && !n.UpdatedAt.After(cutoff) {
				fadingN = append(fadingN, n)
			}
		}
	}
	return fadingJ, fadingN
}

func (m *MemoryState) markArchived(fadingJ []store.JournalEntry, fadingN []store.NoteEntry, now time.Time) {
	jIDs := make(map[int64]struct{}, len(fadingJ))
	for _, j := range fadingJ {
		jIDs[j.ID] = struct{}{}
	}
	for i := range m.Journal {
		if _, ok := jIDs[m.Journal[i].ID]; ok {
			m.Journal[i].Archived = true
			m.Journal[i].ArchivedAt = now
		}
	}
	for _, n := range fadingN {
		if cur, ok := m.Notes[n.Key]; ok && cur.UpdatedAt.Equal(n.UpdatedAt) {
			cur.Archived = true
			cur.ArchivedAt = now
			m.Notes[n.Key] = cur
		}
	}
}

// recall searches active and archived memories using token overlap + bigram Dice similarity.
func (m *MemoryState) recall(query string, limit int) []RecallResult {
	if limit <= 0 {
		limit = 5
	}
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return nil
	}
	var candidates []RecallResult
	scoreAdd := func(kind, text string, ts time.Time, archived bool) {
		if strings.TrimSpace(text) == "" {
			return
		}
		sc := fuzzyScore(q, strings.ToLower(text))
		if sc >= 0.12 {
			candidates = append(candidates, RecallResult{
				Kind:     kind,
				Score:    sc,
				Time:     ts,
				Text:     text,
				Archived: archived,
			})
		}
	}
	if m.Soul != "" {
		scoreAdd("soul", m.Soul, m.SoulUpdatedAt, false)
	}
	if m.LongTermMemory != "" {
		scoreAdd("ltm", m.LongTermMemory, time.Time{}, false)
	}
	for _, j := range m.Journal {
		scoreAdd("journal", j.Text, j.Time, j.Archived)
	}
	for _, n := range m.Notes {
		scoreAdd("note", n.Key+": "+n.Value, n.UpdatedAt, n.Archived)
	}
	for _, th := range m.Thoughts {
		scoreAdd("thought", th, time.Time{}, false)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if math.Abs(candidates[i].Score-candidates[j].Score) < 1e-6 {
			return candidates[i].Time.After(candidates[j].Time)
		}
		return candidates[i].Score > candidates[j].Score
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	return candidates
}

func fuzzyScore(query, doc string) float64 {
	if strings.Contains(doc, query) {
		return 1.0
	}
	qTokens := strings.Fields(query)
	if len(qTokens) == 0 {
		return 0
	}
	hits := 0
	for _, tok := range qTokens {
		if strings.Contains(doc, tok) {
			hits++
		}
	}
	tokScore := float64(hits) / float64(len(qTokens))
	dice := bigramDice(query, doc)
	if tokScore > dice {
		return tokScore*0.7 + dice*0.3
	}
	return dice*0.7 + tokScore*0.3
}

func bigramDice(a, b string) float64 {
	ra := []rune(a)
	rb := []rune(b)
	if len(ra) < 2 || len(rb) < 2 {
		return 0
	}
	setA := make(map[string]struct{}, len(ra))
	for i := 0; i < len(ra)-1; i++ {
		setA[string(ra[i:i+2])] = struct{}{}
	}
	setB := make(map[string]struct{}, len(rb))
	for i := 0; i < len(rb)-1; i++ {
		setB[string(rb[i:i+2])] = struct{}{}
	}
	overlap := 0
	for bg := range setA {
		if _, ok := setB[bg]; ok {
			overlap++
		}
	}
	return (2.0 * float64(overlap)) / float64(len(setA)+len(setB))
}

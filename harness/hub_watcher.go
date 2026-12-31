package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"ai-agent-world/bus"
	"ai-agent-world/core"
)

type hubEventRecord struct {
	Time    time.Time      `json:"time"`
	Type    string         `json:"type"`
	Actor   string         `json:"actor"`
	Summary string         `json:"summary"`
	Data    map[string]any `json:"data"`
}

// ReadHubSnapshot reads data/hub/state.json written by the Hub container.
func ReadHubSnapshot(hubDir string) core.HubSnapshot {
	if hubDir == "" {
		return core.HubSnapshot{}
	}
	raw, err := os.ReadFile(filepath.Join(hubDir, "state.json"))
	if err != nil {
		return core.HubSnapshot{}
	}
	var snap core.HubSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return core.HubSnapshot{}
	}
	return snap
}

// tailHubEvents polls data/hub/hub_events.jsonl for new entries and publishes them on b.
func tailHubEvents(ctx context.Context, hubDir string, b *bus.Bus) {
	evPath := filepath.Join(hubDir, "hub_events.jsonl")
	var offset int64

	// Start at EOF if the log already exists from a prior session.
	if info, err := os.Stat(evPath); err == nil {
		offset = info.Size()
	}

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			f, err := os.Open(evPath)
			if err != nil {
				continue
			}
			info, err := f.Stat()
			if err != nil {
				_ = f.Close()
				continue
			}
			if info.Size() < offset {
				offset = 0
			}
			if info.Size() == offset {
				_ = f.Close()
				continue
			}
			if _, err := f.Seek(offset, io.SeekStart); err != nil {
				_ = f.Close()
				continue
			}
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 0, 16*1024), 512*1024)
			for sc.Scan() {
				line := sc.Bytes()
				if len(line) == 0 {
					continue
				}
				var rec hubEventRecord
				if err := json.Unmarshal(line, &rec); err != nil {
					continue
				}
				ts := rec.Time
				if ts.IsZero() {
					ts = time.Now().UTC()
				}
				actor := rec.Actor
				if actor == "" {
					actor = "hub"
				}
				b.Publish(core.Event{
					Time:      ts,
					Type:      core.EventHubActivity,
					ActorName: actor,
					Scope:     core.ScopeGlobal,
					Summary:   fmt.Sprintf("[hub] %s: %s", actor, rec.Summary),
					Data:      rec.Data,
				})
			}
			newOff, err := f.Seek(0, io.SeekCurrent)
			if err == nil {
				offset = newOff
			}
			_ = f.Close()
		}
	}
}

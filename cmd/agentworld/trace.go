package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/OpenRouterTeam/go-sdk/models/components"

	"ai-agent-world/llm"
)

type tracingClient struct {
	inner llm.ChatClient
	dir   string
	kind  string
	seq   atomic.Int64
}

func newTracingClient(inner llm.ChatClient, baseDir, slot, kind string) llm.ChatClient {
	if baseDir == "" {
		return inner
	}
	dir := filepath.Join(baseDir, slot)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return inner
	}
	tc := &tracingClient{inner: inner, dir: dir, kind: kind}
	suffix := "-" + kind + ".json"
	if entries, err := os.ReadDir(dir); err == nil {
		var maxSeq int64
		for _, ent := range entries {
			if ent.IsDir() {
				continue
			}
			name := ent.Name()
			if !strings.HasSuffix(name, suffix) {
				continue
			}
			numStr := strings.TrimSuffix(name, suffix)
			if n, perr := strconv.ParseInt(numStr, 10, 64); perr == nil && n > maxSeq {
				maxSeq = n
			}
		}
		if maxSeq > 0 {
			tc.seq.Store(maxSeq)
		}
	}
	return tc
}

func (c *tracingClient) Send(ctx context.Context, req components.ChatRequest) (*components.ChatResult, error) {
	n := c.seq.Add(1)
	start := time.Now().UTC()
	res, err := c.inner.Send(ctx, req)
	rec := map[string]any{
		"seq":         n,
		"kind":        c.kind,
		"time":        start,
		"duration_ms": time.Since(start).Milliseconds(),
		"request":     req,
		"response":    res,
	}
	if err != nil {
		rec["error"] = err.Error()
	}
	if data, merr := json.MarshalIndent(rec, "", "  "); merr == nil {
		path := filepath.Join(c.dir, fmt.Sprintf("%04d-%s.json", n, c.kind))
		_ = os.WriteFile(path, data, 0o644)
	}
	return res, err
}

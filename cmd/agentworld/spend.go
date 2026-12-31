package main

import (
	"fmt"
	"sync"

	"ai-agent-world/control"
	"ai-agent-world/core"
)

type spendLimiter struct {
	limit float64

	mu       sync.Mutex
	total    float64
	byAgent  map[core.AgentID]control.AgentUsageDTO
	exceeded bool
}

func newSpendLimiter(limit float64) *spendLimiter {
	return &spendLimiter{
		limit:   limit,
		byAgent: make(map[core.AgentID]control.AgentUsageDTO),
	}
}

func (s *spendLimiter) add(id core.AgentID, promptTok, compTok, cachedTok, totalTok int64, cost float64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	u := s.byAgent[id]
	u.Calls++
	u.PromptTokens += promptTok
	u.CompletionTokens += compTok
	u.CachedTokens += cachedTok
	u.TotalTokens += totalTok
	u.TotalCostUSD += cost
	s.byAgent[id] = u
	s.total += cost
	if s.limit > 0 && s.total >= s.limit {
		s.exceeded = true
		return true
	}
	return false
}

func (s *spendLimiter) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.limit > 0 && s.total >= s.limit {
		return fmt.Errorf("spend limit reached ($%.4f / $%.4f)", s.total, s.limit)
	}
	return nil
}

func (s *spendLimiter) snapshot() (control.SpendDTO, map[core.AgentID]control.AgentUsageDTO) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[core.AgentID]control.AgentUsageDTO, len(s.byAgent))
	for k, v := range s.byAgent {
		out[k] = v
	}
	return control.SpendDTO{
		TotalCostUSD: s.total,
		MaxSpendUSD:  s.limit,
	}, out
}

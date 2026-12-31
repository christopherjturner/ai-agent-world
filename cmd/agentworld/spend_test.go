package main

import "testing"

func TestSpendLimiter(t *testing.T) {
	sl := newSpendLimiter(0.05)
	if err := sl.check(); err != nil {
		t.Fatalf("unexpected error before cap: %v", err)
	}
	if hit := sl.add("alice", 10, 5, 0, 15, 0.03); hit {
		t.Fatal("should not exceed cap at 0.03")
	}
	if hit := sl.add("bob", 10, 5, 0, 15, 0.03); !hit {
		t.Fatal("should exceed cap at 0.06")
	}
	if err := sl.check(); err == nil {
		t.Fatal("expected check() error after cap exceeded")
	}
	sp, by := sl.snapshot()
	if sp.TotalCostUSD < 0.059 || by["alice"].Calls != 1 || by["bob"].Calls != 1 {
		t.Fatalf("unexpected snapshot: spend=%+v by=%+v", sp, by)
	}
}

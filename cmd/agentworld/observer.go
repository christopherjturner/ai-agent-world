package main

import (
	"fmt"
	"io"
	"sync"

	"ai-agent-world/core"
)

type headlessObserver struct {
	w       io.Writer
	noColor bool
	mu      sync.Mutex
}

func newHeadlessObserver(w io.Writer, noColor bool) *headlessObserver {
	return &headlessObserver{w: w, noColor: noColor}
}

func (o *headlessObserver) Handle(ev core.Event) {
	if ev.Type == core.EventLLMUsage {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ts := ev.Time.Format("15:04:05")
	if o.noColor {
		fmt.Fprintf(o.w, "[%s] %-16s %s\n", ts, ev.Type, ev.Summary)
		return
	}
	color := "\033[36m"
	switch ev.Type {
	case core.EventChatMessage:
		color = "\033[32m"
	case core.EventThought:
		color = "\033[90m"
	case core.EventSoulUpdated:
		color = "\033[95m"
	case core.EventExecStarted, core.EventExecFinished:
		color = "\033[33m"
	case core.EventGoalUpdated, core.EventDirective:
		color = "\033[35m"
	case core.EventHubActivity:
		color = "\033[34m"
	case core.EventWorldPaused, core.EventWorldResumed:
		color = "\033[31m"
	}
	fmt.Fprintf(o.w, "\033[90m[%s]\033[0m %s%-16s\033[0m %s\n", ts, color, ev.Type, ev.Summary)
}

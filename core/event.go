package core

import "time"

// EventScope controls visibility of an Event on the bus.
type EventScope string

const (
	ScopeGlobal  EventScope = "global"
	ScopeChannel EventScope = "channel"
	ScopePrivate EventScope = "private"
)

// EventType enumerates all domain events emitted in ai-agent-world.
type EventType string

const (
	EventAgentStarted    EventType = "agent_started"
	EventIdentitySet     EventType = "identity_set"
	EventThought         EventType = "thought"
	EventSoulUpdated     EventType = "soul_updated"
	EventExecStarted     EventType = "exec_started"
	EventExecFinished    EventType = "exec_finished"
	EventChatMessage     EventType = "chat_message"
	EventChannelChange   EventType = "channel_change"
	EventAgentSleep      EventType = "agent_sleep"
	EventAgentWake       EventType = "agent_wake"
	EventDirective       EventType = "directive"
	EventGoalUpdated     EventType = "goal_updated"
	EventBudgetUpdated   EventType = "budget_updated"
	EventOrgUpdated      EventType = "org_updated"
	EventForge           EventType = "forge"
	EventHubActivity     EventType = "hub_activity"
	EventLLMUsage        EventType = "llm_usage"
	EventContainerStatus EventType = "container_status"
	EventWorldPaused     EventType = "world_paused"
	EventWorldResumed    EventType = "world_resumed"
	EventChronicle       EventType = "chronicle"
)

// Event is an immutable record published through bus.Bus and logged to events.jsonl.
type Event struct {
	Seq        int64          `json:"seq"`
	Time       time.Time      `json:"time"`
	Type       EventType      `json:"type"`
	ActorID    AgentID        `json:"actor_id,omitempty"`
	ActorName  string         `json:"actor_name,omitempty"`
	Scope      EventScope     `json:"scope"`
	Recipients []AgentID      `json:"recipients,omitempty"`
	Summary    string         `json:"summary"`
	Data       map[string]any `json:"data,omitempty"`
}

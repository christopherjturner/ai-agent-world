package llm

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/google/jsonschema-go/jsonschema"

	"ai-agent-world/agent"
)

// ToolRegistry holds OpenRouter function tool definitions and compiled JSON Schema validators.
type ToolRegistry struct {
	Tools      []components.ChatFunctionTool
	Validators map[string]*jsonschema.Resolved
}

type toolSpec struct {
	Name        string
	Description string
	Schema      *jsonschema.Schema
}

func strictObjectSchema(props map[string]*jsonschema.Schema, required ...string) *jsonschema.Schema {
	return &jsonschema.Schema{
		Type:                 "object",
		Properties:           props,
		Required:             required,
		AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}},
	}
}

func defaultToolSpecs() []toolSpec {
	return []toolSpec{
		{
			Name:        string(agent.ActionExec),
			Description: "Execute a bash command inside your own isolated Linux container (persistent /home/agent, Python 3, Go, git, curl, sqlite3, wmsg).",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"command":     {Type: "string", Description: "Bash command to run"},
				"timeout_sec": {Type: "integer", Description: "Optional timeout in seconds (default 60, max 300)"},
				"workdir":     {Type: "string", Description: "Optional working directory inside container (default /home/agent)"},
			}, "command"),
		},
		{
			Name:        string(agent.ActionSendMessage),
			Description: "Send a message to a shared #channel (e.g. #general) or a direct message to @peer.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"to":   {Type: "string", Description: "Target #channel or @agent/@hostname"},
				"body": {Type: "string", Description: "Message text"},
			}, "to", "body"),
		},
		{
			Name:        string(agent.ActionReadMessages),
			Description: "Read recent messages from a #channel, DM conversation with @peer, or all visible messages.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"target":   {Type: "string", Description: "Optional filter: #channel or @agent"},
				"since_id": {Type: "integer", Description: "Optional message ID to read after"},
				"limit":    {Type: "integer", Description: "Maximum messages to return (default 30, max 100)"},
			}),
		},
		{
			Name:        string(agent.ActionChannels),
			Description: "Manage shared chat channels: list, create, join, or leave.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"action": {Type: "string", Enum: []any{"list", "create", "join", "leave"}, Description: "Channel operation"},
				"name":   {Type: "string", Description: "Channel name (required for create/join/leave)"},
				"topic":  {Type: "string", Description: "Optional channel topic when creating"},
			}, "action"),
		},
		{
			Name:        string(agent.ActionWho),
			Description: "List peers in this world along with their hostname, internal IP, status, and bio.",
			Schema:      strictObjectSchema(map[string]*jsonschema.Schema{}),
		},
		{
			Name:        string(agent.ActionNotes),
			Description: "Read or write your private persistent key-value notes.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"action": {Type: "string", Enum: []any{"list", "get", "set", "delete"}, Description: "Note operation"},
				"key":    {Type: "string", Description: "Note key (required for get/set/delete)"},
				"value":  {Type: "string", Description: "Note value (for set)"},
			}, "action"),
		},
		{
			Name:        string(agent.ActionMemory),
			Description: "Save a durable journal memory ('remember') or fuzzy-search past memories and thoughts ('recall').",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"action": {Type: "string", Enum: []any{"remember", "recall"}, Description: "Memory operation"},
				"text":   {Type: "string", Description: "Memory entry to save or search query to recall"},
			}, "action", "text"),
		},
		{
			Name:        string(agent.ActionSoul),
			Description: "Rewrite your private living SOUL.md — capture your current mood, impressions of specific peers, evolving tastes/principles, running jokes, and personal ambitions. Replaces the whole document (revise and distill rather than appending; max ~2500 chars). Survives memory fading, compaction, and restarts.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"content": {Type: "string", Description: "Full revised Markdown content for your SOUL.md"},
			}, "content"),
		},
		{
			Name:        string(agent.ActionOrg),
			Description: "Inspect or manage the company org chart and treasury. Everyone can run 'status' or 'vote_no_confidence' (non-bosses). Only the Boss can run 'allocate_budget', 'set_role', 'pause_agent', 'resume_agent', and 'transfer_boss'.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"action":     {Type: "string", Enum: []any{"status", "allocate_budget", "set_role", "pause_agent", "resume_agent", "transfer_boss", "vote_no_confidence"}, Description: "Org operation"},
				"target":     {Type: "string", Description: "Target agent name, @hostname, or slot ID"},
				"amount_usd": {Type: "number", Description: "USD amount to allocate from treasury (for allocate_budget)"},
				"title":      {Type: "string", Description: "New job title (for set_role)"},
				"level":      {Type: "string", Enum: []any{"intern", "ic", "senior", "lead", "exec"}, Description: "New org level (for set_role)"},
				"goal":       {Type: "string", Description: "Optional new persistent goal for target (for set_role)"},
				"reason":     {Type: "string", Description: "Optional rationale recorded on the ledger"},
			}, "action"),
		},
		{
			Name:        string(agent.ActionWait),
			Description: "End your current cycle and sleep until a timer expires, a matching chat message arrives, or an admin directive/goal update wakes you.",
			Schema: strictObjectSchema(map[string]*jsonschema.Schema{
				"seconds": {Type: "integer", Description: "Sleep duration in seconds (max 600)"},
				"wake_on": {Type: "string", Enum: []any{"any", "dm", "mention", "directive", "none"}, Description: "Chat condition that wakes you early (default 'any')"},
			}, "seconds"),
		},
	}
}

// BuildDefaultToolRegistry compiles the default tool schema registry for agents.
func BuildDefaultToolRegistry() (*ToolRegistry, error) {
	return BuildToolRegistry(nil)
}

// BuildToolRegistry compiles a tool registry restricted to allowlist (all default tools when empty).
func BuildToolRegistry(allowlist []string) (*ToolRegistry, error) {
	specs := defaultToolSpecs()
	if len(allowlist) > 0 {
		allowed := make(map[string]bool, len(allowlist))
		for _, raw := range allowlist {
			name := strings.ToLower(strings.TrimSpace(raw))
			if name != "" {
				allowed[name] = true
			}
		}
		known := make(map[string]bool, len(specs))
		filtered := make([]toolSpec, 0, len(allowed))
		for _, spec := range specs {
			known[spec.Name] = true
			if allowed[spec.Name] {
				filtered = append(filtered, spec)
			}
		}
		for name := range allowed {
			if !known[name] {
				return nil, fmt.Errorf("unknown tool %q in allowlist", name)
			}
		}
		specs = filtered
	}
	reg := &ToolRegistry{
		Tools:      make([]components.ChatFunctionTool, 0, len(specs)),
		Validators: make(map[string]*jsonschema.Resolved, len(specs)),
	}
	for _, spec := range specs {
		resolved, err := spec.Schema.Resolve(nil)
		if err != nil {
			return nil, fmt.Errorf("resolve schema for tool %q: %w", spec.Name, err)
		}
		raw, err := json.Marshal(spec.Schema)
		if err != nil {
			return nil, fmt.Errorf("marshal schema for tool %q: %w", spec.Name, err)
		}
		var params map[string]any
		if err := json.Unmarshal(raw, &params); err != nil {
			return nil, fmt.Errorf("decode schema map for tool %q: %w", spec.Name, err)
		}
		reg.Validators[spec.Name] = resolved
		reg.Tools = append(reg.Tools, components.CreateChatFunctionToolChatFunctionToolFunction(
			components.ChatFunctionToolFunction{
				Type: components.ChatFunctionToolTypeFunction,
				Function: components.ChatFunctionToolFunctionFunction{
					Name:        spec.Name,
					Description: openrouter.Pointer(spec.Description),
					Parameters:  params,
				},
			},
		))
	}
	return reg, nil
}

// WithCacheControl returns tools with an ephemeral cache breakpoint on the final tool.
func (r *ToolRegistry) WithCacheControl(enabled bool) []components.ChatFunctionTool {
	if !enabled || len(r.Tools) == 0 {
		return r.Tools
	}
	out := make([]components.ChatFunctionTool, len(r.Tools))
	copy(out, r.Tools)
	last := len(out) - 1
	if fn := out[last].ChatFunctionToolFunction; fn != nil {
		cp := *fn
		cp.CacheControl = &components.ChatContentCacheControl{
			Type: components.ChatContentCacheControlTypeEphemeral,
		}
		out[last].ChatFunctionToolFunction = &cp
	}
	return out
}

// ParseAction validates tool JSON arguments and converts them into an agent.Action.
func (r *ToolRegistry) ParseAction(name, rawArgs string) (agent.Action, error) {
	validator, ok := r.Validators[name]
	if !ok {
		return agent.Action{}, fmt.Errorf("unknown tool %q", name)
	}
	if strings.TrimSpace(rawArgs) == "" {
		rawArgs = "{}"
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return agent.Action{}, fmt.Errorf("invalid JSON arguments: %w", err)
	}
	if err := validator.Validate(args); err != nil {
		return agent.Action{}, fmt.Errorf("schema validation failed: %w", err)
	}

	switch agent.ActionKind(name) {
	case agent.ActionExec:
		return agent.Action{
			Kind:       agent.ActionExec,
			Command:    strArg(args, "command"),
			TimeoutSec: intArg(args, "timeout_sec"),
			WorkDir:    strArg(args, "workdir"),
		}, nil
	case agent.ActionSendMessage:
		return agent.Action{
			Kind: agent.ActionSendMessage,
			To:   strArg(args, "to"),
			Body: strArg(args, "body"),
		}, nil
	case agent.ActionReadMessages:
		return agent.Action{
			Kind:    agent.ActionReadMessages,
			Target:  strArg(args, "target"),
			SinceID: int64(intArg(args, "since_id")),
			Limit:   intArg(args, "limit"),
		}, nil
	case agent.ActionChannels:
		return agent.Action{
			Kind:      agent.ActionChannels,
			SubAction: strArg(args, "action"),
			Name:      strArg(args, "name"),
			Topic:     strArg(args, "topic"),
		}, nil
	case agent.ActionWho:
		return agent.Action{Kind: agent.ActionWho}, nil
	case agent.ActionNotes:
		return agent.Action{
			Kind:      agent.ActionNotes,
			SubAction: strArg(args, "action"),
			Key:       strArg(args, "key"),
			Value:     strArg(args, "value"),
		}, nil
	case agent.ActionMemory:
		return agent.Action{
			Kind:      agent.ActionMemory,
			SubAction: strArg(args, "action"),
			Text:      strArg(args, "text"),
		}, nil
	case agent.ActionSoul:
		return agent.Action{
			Kind: agent.ActionSoul,
			Text: strArg(args, "content"),
		}, nil
	case agent.ActionOrg:
		return agent.Action{
			Kind:      agent.ActionOrg,
			SubAction: strArg(args, "action"),
			Target:    strArg(args, "target"),
			AmountUSD: floatArg(args, "amount_usd"),
			Title:     strArg(args, "title"),
			Level:     strArg(args, "level"),
			Goal:      strArg(args, "goal"),
			Reason:    strArg(args, "reason"),
		}, nil
	case agent.ActionWait:
		return agent.Action{
			Kind:    agent.ActionWait,
			Seconds: intArg(args, "seconds"),
			WakeOn:  strArg(args, "wake_on"),
		}, nil
	default:
		return agent.Action{}, fmt.Errorf("unsupported tool %q", name)
	}
}

func strArg(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

func intArg(m map[string]any, key string) int {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case string:
		i, _ := strconv.Atoi(n)
		return i
	default:
		return 0
	}
}

func floatArg(m map[string]any, key string) float64 {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	case string:
		f, _ := strconv.ParseFloat(n, 64)
		return f
	default:
		return 0
	}
}

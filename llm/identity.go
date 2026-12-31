package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"
	"github.com/google/jsonschema-go/jsonschema"

	"ai-agent-world/core"
)

// Identity is the generated name, DNS hostname slug, and short bio for a new agent.
type Identity struct {
	Name     string `json:"name"`
	Hostname string `json:"hostname"`
	Bio      string `json:"bio"`
}

// IdentityConfig configures GenerateIdentity.
type IdentityConfig struct {
	Client              ChatClient
	Model               string
	Persona             string
	TakenNames          []string
	TakenHostnames      []string
	MaxCompletionTokens *int64
	Temperature         *float64
	ReasoningEffort     string
	OnUsage             func(UsageRecord)
}

// GenerateIdentity performs a one-off LLM call before creating an agent's container
// so its chosen name becomes its Linux hostname and DNS alias from the start.
func GenerateIdentity(ctx context.Context, cfg IdentityConfig) (Identity, error) {
	if cfg.Client == nil {
		return Identity{}, fmt.Errorf("IdentityConfig.Client is required")
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return Identity{}, fmt.Errorf("IdentityConfig.Model is required")
	}
	maxTok := int64(2048)
	if cfg.MaxCompletionTokens != nil && *cfg.MaxCompletionTokens > 0 {
		maxTok = *cfg.MaxCompletionTokens
	}
	effort, err := parseReasoningEffort(cfg.ReasoningEffort)
	if err != nil {
		return Identity{}, err
	}

	schema := strictObjectSchema(map[string]*jsonschema.Schema{
		"name": {Type: "string", Description: "Short unique display name (prefer a single word or short hyphenated name, letters/digits, max 32 chars) so its lowercase form matches your DNS hostname directly"},
		"bio":  {Type: "string", Description: "Brief 1-sentence bio (max 200 chars)"},
	}, "name", "bio")
	resolved, err := schema.Resolve(nil)
	if err != nil {
		return Identity{}, err
	}
	rawSchema, _ := json.Marshal(schema)
	var params map[string]any
	_ = json.Unmarshal(rawSchema, &params)

	tool := components.CreateChatFunctionToolChatFunctionToolFunction(components.ChatFunctionToolFunction{
		Type: components.ChatFunctionToolTypeFunction,
		Function: components.ChatFunctionToolFunctionFunction{
			Name:        "choose_identity",
			Description: openrouter.Pointer("Choose your display name and short bio before entering the container world."),
			Parameters:  params,
		},
	})

	sysPrompt := "You are choosing an identity for an autonomous agent receiving its own Linux container in a private networked world. Call choose_identity with a unique short name (prefer 1 word; its lowercase form becomes your DNS hostname directly) and a concise 1-sentence bio."
	if p := strings.TrimSpace(cfg.Persona); p != "" {
		sysPrompt += "\nPersona hint: " + p
	}
	userPrompt := "Pick a fresh, memorable name and 1-sentence bio."
	if len(cfg.TakenNames) > 0 {
		userPrompt += " Avoid these taken names: " + strings.Join(cfg.TakenNames, ", ") + "."
	}

	req := components.ChatRequest{
		Model: openrouter.Pointer(model),
		Messages: []components.ChatMessages{
			components.CreateChatMessagesSystem(components.ChatSystemMessage{
				Role:    components.ChatSystemMessageRoleSystem,
				Content: components.CreateChatSystemMessageContentStr(sysPrompt),
			}),
			components.CreateChatMessagesUser(components.ChatUserMessage{
				Role:    components.ChatUserMessageRoleUser,
				Content: components.CreateChatUserMessageContentStr(userPrompt),
			}),
		},
		Tools:               []components.ChatFunctionTool{tool},
		ToolChoice:          openrouter.Pointer(components.CreateChatToolChoiceChatToolChoiceRequired(components.ChatToolChoiceRequiredRequired)),
		ParallelToolCalls:   optionalnullable.From(openrouter.Pointer(false)),
		MaxCompletionTokens: optionalnullable.From(openrouter.Pointer(maxTok)),
	}
	if cfg.Temperature != nil {
		req.Temperature = optionalnullable.From(cfg.Temperature)
	}
	if effort != nil {
		req.ReasoningEffort = optionalnullable.From(effort)
	}

	res, err := cfg.Client.Send(ctx, req)
	if res != nil && res.Usage != nil && cfg.OnUsage != nil {
		cfg.OnUsage(extractUsageRecord(0, model, res))
	}
	if err != nil {
		return Identity{}, err
	}
	if res == nil || len(res.Choices) == 0 || len(res.Choices[0].Message.ToolCalls) == 0 {
		return Identity{}, fmt.Errorf("identity generation returned no tool call")
	}

	rawArgs := res.Choices[0].Message.ToolCalls[0].Function.Arguments
	var args map[string]any
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return Identity{}, fmt.Errorf("decode identity args: %w", err)
	}
	if err := resolved.Validate(args); err != nil {
		return Identity{}, fmt.Errorf("invalid identity args: %w", err)
	}

	name := strings.TrimSpace(strArg(args, "name"))
	bio := strings.TrimSpace(strArg(args, "bio"))
	if name == "" || utf8.RuneCountInString(name) > 32 {
		return Identity{}, fmt.Errorf("invalid generated name %q", name)
	}
	if utf8.RuneCountInString(bio) > 200 {
		bio = string([]rune(bio)[:200])
	}
	host := SlugifyHostname(name)
	if host == "" {
		return Identity{}, fmt.Errorf("cannot derive hostname from %q", name)
	}
	for _, taken := range cfg.TakenHostnames {
		if strings.EqualFold(taken, host) {
			return Identity{}, fmt.Errorf("generated hostname %q collides with existing host", host)
		}
	}
	return Identity{Name: name, Hostname: host, Bio: bio}, nil
}

// SlugifyHostname converts a display name into a valid lowercase DNS hostname label.
func SlugifyHostname(name string) string {
	return core.SlugifyHostname(name)
}

package llm

import (
	"fmt"
	"strings"

	"github.com/OpenRouterTeam/go-sdk/models/components"

	"ai-agent-world/agent"
)

const maxDigestBullets = 16

func (b *OpenRouterBackend) compactIfNeeded(tc agent.TurnContext) {
	chars := historyChars(b.history)
	charTrigger := max(b.maxChars, b.lastCompactChars+b.maxChars/3)
	if len(b.history) <= b.highWater && chars <= charTrigger {
		return
	}
	minKeep := min(4, b.lowWater)
	if len(b.history) <= minKeep {
		return
	}

	targetChars := b.maxChars / 2
	cut := max(0, len(b.history)-b.lowWater)
	for len(b.history)-cut > minKeep && historyChars(b.history[cut:]) > targetChars {
		cut++
	}
	// Never start kept history on an orphaned tool response message.
	for cut < len(b.history) && b.history[cut].Type == components.ChatMessagesTypeTool {
		cut++
	}
	if cut >= len(b.history) {
		for i := len(b.history) - 1; i >= 0; i-- {
			if b.history[i].Type != components.ChatMessagesTypeTool {
				cut = i
				break
			}
		}
	}
	if cut <= 0 {
		return
	}

	dropped := b.history[:cut]
	kept := make([]components.ChatMessages, len(b.history)-cut)
	copy(kept, b.history[cut:])

	for _, msg := range dropped {
		if bullet := distillMessage(msg); bullet != "" {
			if len(b.digestBullets) == 0 || b.digestBullets[len(b.digestBullets)-1] != bullet {
				b.digestBullets = append(b.digestBullets, bullet)
			}
		}
	}
	if len(b.digestBullets) > maxDigestBullets {
		b.digestBullets = append([]string(nil), b.digestBullets[len(b.digestBullets)-maxDigestBullets:]...)
	}

	// Re-pin [State] (including current WorldGoal + AgentGoal) and digest onto a leading user message.
	var prefix strings.Builder
	prefix.WriteString("[Context compacted]\n")
	if len(b.digestBullets) > 0 {
		prefix.WriteString("[Memory Digest]\n")
		for _, bul := range b.digestBullets {
			fmt.Fprintf(&prefix, "- %s\n", bul)
		}
	}
	if sb := FormatStateBlock(tc); sb != "" {
		prefix.WriteString("\n[State]\n")
		prefix.WriteString(sb)
		prefix.WriteByte('\n')
	}
	prefix.WriteString("\n(Context was just compacted — if your mood, opinions of peers, or tastes shifted in the compacted turns, update your SOUL.md with 'soul'.)\n")
	header := components.CreateChatMessagesUser(components.ChatUserMessage{
		Role:    components.ChatUserMessageRoleUser,
		Content: components.CreateChatUserMessageContentStr(strings.TrimSpace(prefix.String())),
	})
	b.history = append([]components.ChatMessages{header}, kept...)
	b.lastCompactChars = historyChars(b.history)
	b.lastStateHash = computeStateHash(tc)
}

func historyChars(msgs []components.ChatMessages) int {
	total := 0
	for _, m := range msgs {
		total += len(extractMessageText(m))
		if m.ChatAssistantMessage != nil {
			for _, tc := range m.ChatAssistantMessage.ToolCalls {
				total += len(tc.Function.Name) + len(tc.Function.Arguments)
			}
		}
	}
	return total
}

func extractMessageText(m components.ChatMessages) string {
	switch m.Type {
	case components.ChatMessagesTypeUser:
		if m.ChatUserMessage != nil && m.ChatUserMessage.Content.Str != nil {
			return *m.ChatUserMessage.Content.Str
		}
	case components.ChatMessagesTypeTool:
		if m.ChatToolMessage != nil && m.ChatToolMessage.Content.Str != nil {
			return *m.ChatToolMessage.Content.Str
		}
	case components.ChatMessagesTypeAssistant:
		if m.ChatAssistantMessage != nil {
			if c, ok := m.ChatAssistantMessage.Content.Get(); ok && c != nil && c.Str != nil {
				return *c.Str
			}
		}
	}
	return ""
}

func distillMessage(m components.ChatMessages) string {
	switch m.Type {
	case components.ChatMessagesTypeAssistant:
		if m.ChatAssistantMessage != nil && len(m.ChatAssistantMessage.ToolCalls) > 0 {
			tc := m.ChatAssistantMessage.ToolCalls[0]
			args := tc.Function.Arguments
			if len(args) > 100 {
				args = args[:100] + "…"
			}
			return fmt.Sprintf("called %s(%s)", tc.Function.Name, args)
		}
	case components.ChatMessagesTypeTool:
		txt := strings.TrimSpace(extractMessageText(m))
		if txt == "" {
			return ""
		}
		if strings.HasPrefix(txt, "exit_code=") {
			header, rest, _ := strings.Cut(txt, "\n")
			status := strings.Replace(header, "exit_code=", "exit=", 1)
			if idx := strings.Index(status, " duration="); idx >= 0 {
				durRest := status[idx:]
				if strings.Contains(durRest, "(timed out)") {
					status = status[:idx] + " (timed out)"
				} else {
					status = status[:idx]
				}
			}
			snippet := ""
			for _, line := range strings.Split(rest, "\n") {
				ln := strings.TrimSpace(line)
				if ln == "" || ln == "stdout:" || ln == "stderr:" || ln == "[output truncated]" {
					continue
				}
				snippet = ln
				break
			}
			if snippet == "" {
				return "result: " + status
			}
			if len(snippet) > 120 {
				snippet = snippet[:120] + "…"
			}
			return "result: " + status + " | " + snippet
		}
		for _, line := range strings.Split(txt, "\n") {
			firstLine := strings.TrimSpace(line)
			if firstLine == "" {
				continue
			}
			if len(firstLine) > 120 {
				firstLine = firstLine[:120] + "…"
			}
			return "result: " + firstLine
		}
	}
	return ""
}

package forge

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"ai-agent-world/core"
)

const (
	maxEvalCases        = 64
	maxStoredEvalOutput = 1000
)

// ParseEvalSuite parses an eval suite from JSON object {"suite":"...","cases":[...]},
// JSON array [...], or JSONL (one case object per non-empty line).
func ParseEvalSuite(raw []byte, maxCases int) (string, []core.ForgeEvalCase, error) {
	if maxCases <= 0 {
		maxCases = maxEvalCases
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", nil, fmt.Errorf("eval suite is empty")
	}
	if len(trimmed) > maxDatasetBytes {
		return "", nil, fmt.Errorf("eval suite exceeds 5 MiB limit")
	}

	if trimmed[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return "", nil, fmt.Errorf("invalid eval suite JSON array: %w", err)
		}
		cases, err := ParseInlineEvalCases(items, maxCases)
		return "", cases, err
	}

	if trimmed[0] == '{' {
		var obj struct {
			Suite string            `json:"suite"`
			Cases []json.RawMessage `json:"cases"`
		}
		if err := json.Unmarshal(trimmed, &obj); err == nil && obj.Cases != nil {
			cases, err := ParseInlineEvalCases(obj.Cases, maxCases)
			return strings.TrimSpace(obj.Suite), cases, err
		}
	}

	// Fallback: JSONL.
	sc := bufio.NewScanner(bytes.NewReader(trimmed))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var cases []core.ForgeEvalCase
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		c, err := parseEvalCase(line, len(cases)+1)
		if err != nil {
			return "", nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		cases = append(cases, c)
		if len(cases) > maxCases {
			return "", nil, fmt.Errorf("eval suite exceeds max cases (%d)", maxCases)
		}
	}
	if err := sc.Err(); err != nil {
		return "", nil, fmt.Errorf("read eval suite: %w", err)
	}
	if len(cases) == 0 {
		return "", nil, fmt.Errorf("eval suite must contain at least 1 case")
	}
	return "", cases, nil
}

// ParseInlineEvalCases parses and normalizes inline JSON eval cases.
func ParseInlineEvalCases(items []json.RawMessage, maxCases int) ([]core.ForgeEvalCase, error) {
	if maxCases <= 0 {
		maxCases = maxEvalCases
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("eval suite must contain at least 1 case")
	}
	if len(items) > maxCases {
		return nil, fmt.Errorf("eval suite exceeds max cases (%d)", maxCases)
	}
	out := make([]core.ForgeEvalCase, 0, len(items))
	for i, raw := range items {
		c, err := parseEvalCase(raw, i+1)
		if err != nil {
			return nil, fmt.Errorf("case %d: %w", i+1, err)
		}
		out = append(out, c)
	}
	return out, nil
}

func parseEvalCase(raw []byte, index int) (core.ForgeEvalCase, error) {
	var rec struct {
		core.ForgeEvalCase
		Expected string `json:"expected"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return core.ForgeEvalCase{}, fmt.Errorf("invalid JSON: %w", err)
	}
	c := rec.ForgeEvalCase
	c.ID = strings.TrimSpace(c.ID)
	if c.ID == "" {
		c.ID = fmt.Sprintf("c%d", index)
	}
	c.Name = strings.TrimSpace(c.Name)
	c.Mode = strings.ToLower(strings.TrimSpace(c.Mode))
	if c.Mode == "" {
		c.Mode = "chat"
	}
	if c.Mode != "chat" && c.Mode != "complete" {
		return core.ForgeEvalCase{}, fmt.Errorf("invalid mode %q (expected chat or complete)", c.Mode)
	}
	if exp := strings.TrimSpace(rec.Expected); exp != "" {
		c.ExpectedContains = append(c.ExpectedContains, exp)
	}
	if c.Mode == "chat" {
		if len(c.Messages) == 0 && strings.TrimSpace(c.Prompt) != "" {
			c.Messages = []core.ForgeChatMessage{{Role: "user", Content: strings.TrimSpace(c.Prompt)}}
		}
		if len(c.Messages) == 0 {
			return core.ForgeEvalCase{}, fmt.Errorf("chat case requires 'messages' or 'prompt'")
		}
		norm := make([]core.ForgeChatMessage, 0, len(c.Messages))
		for _, m := range c.Messages {
			role := strings.ToLower(strings.TrimSpace(m.Role))
			if role != "system" && role != "user" && role != "assistant" {
				return core.ForgeEvalCase{}, fmt.Errorf("invalid message role %q (expected system, user, or assistant)", m.Role)
			}
			content := strings.TrimSpace(m.Content)
			if content == "" {
				return core.ForgeEvalCase{}, fmt.Errorf("message content must not be empty")
			}
			norm = append(norm, core.ForgeChatMessage{Role: role, Content: content})
		}
		c.Messages = norm
	} else if strings.TrimSpace(c.Prompt) == "" {
		return core.ForgeEvalCase{}, fmt.Errorf("complete case requires 'prompt'")
	}
	if c.ExpectedRegex != "" {
		if _, err := regexp.Compile(c.ExpectedRegex); err != nil {
			return core.ForgeEvalCase{}, fmt.Errorf("invalid expected_regex %q: %w", c.ExpectedRegex, err)
		}
	}
	return c, nil
}

// GradeEvalCase checks model output against a case's graders.
// Returns (nil, "") when no grader fields are defined on the case.
func GradeEvalCase(c core.ForgeEvalCase, output string) (*bool, string) {
	exact := strings.TrimSpace(c.ExpectedExact)
	if exact == "" && len(c.ExpectedContains) == 0 && len(c.Forbidden) == 0 && c.ExpectedRegex == "" {
		return nil, ""
	}
	pass := true
	var reasons []string
	trimmedOut := strings.TrimSpace(output)
	lowerOut := strings.ToLower(output)

	if exact != "" && trimmedOut != exact {
		pass = false
		reasons = append(reasons, fmt.Sprintf("expected exact %q", exact))
	}
	for _, sub := range c.ExpectedContains {
		s := strings.TrimSpace(sub)
		if s == "" {
			continue
		}
		if !strings.Contains(lowerOut, strings.ToLower(s)) {
			pass = false
			reasons = append(reasons, fmt.Sprintf("missing %q", s))
		}
	}
	for _, bad := range c.Forbidden {
		s := strings.TrimSpace(bad)
		if s == "" {
			continue
		}
		if strings.Contains(lowerOut, strings.ToLower(s)) {
			pass = false
			reasons = append(reasons, fmt.Sprintf("contained forbidden %q", s))
		}
	}
	if c.ExpectedRegex != "" {
		re, err := regexp.Compile(c.ExpectedRegex)
		if err != nil {
			pass = false
			reasons = append(reasons, fmt.Sprintf("invalid regex: %v", err))
		} else if !re.MatchString(output) {
			pass = false
			reasons = append(reasons, fmt.Sprintf("did not match /%s/", c.ExpectedRegex))
		}
	}
	return &pass, strings.Join(reasons, "; ")
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	return string(r[:maxRunes]) + "..."
}

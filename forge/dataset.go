package forge

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"

	"ai-agent-world/core"
)

const (
	minDatasetExamples = 4
	maxDatasetBytes    = 5 << 20 // 5 MiB
	maxDatasetPathLen  = 180
	maxDatasetSegments = 6
)

var safePathSegRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// TrainingExample is a normalized training record sent to a Forge worker.
type TrainingExample struct {
	Messages []core.ForgeChatMessage `json:"messages,omitempty"`
	Text     string                  `json:"text,omitempty"`
}

// ValidDatasetPath validates a relative Hub fileshare path for a dataset file.
func ValidDatasetPath(raw string) (string, bool) {
	p := strings.TrimSpace(raw)
	if p == "" || len(p) > maxDatasetPathLen {
		return "", false
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "\\") || strings.Contains(p, "..") {
		return "", false
	}
	parts := strings.Split(p, "/")
	if len(parts) == 0 || len(parts) > maxDatasetSegments {
		return "", false
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || !safePathSegRe.MatchString(seg) {
			return "", false
		}
	}
	return strings.Join(parts, "/"), true
}

// ParseJSONL validates and normalizes JSONL training records.
// Supports chat {"messages":[...]}, prompt/completion {"prompt":"...","completion":"..."},
// and raw text {"text":"..."}.
func ParseJSONL(raw []byte, maxExamples int) ([]TrainingExample, error) {
	return parseJSONLWithMin(raw, maxExamples, minDatasetExamples)
}

// ParseValJSONL validates and normalizes JSONL validation records (minimum 1 example).
func ParseValJSONL(raw []byte, maxExamples int) ([]TrainingExample, error) {
	return parseJSONLWithMin(raw, maxExamples, 1)
}

func parseJSONLWithMin(raw []byte, maxExamples, minExamples int) ([]TrainingExample, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("dataset is empty")
	}
	if len(raw) > maxDatasetBytes {
		return nil, fmt.Errorf("dataset exceeds 5 MiB limit")
	}
	if maxExamples <= 0 {
		maxExamples = 5000
	}

	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var examples []TrainingExample
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		ex, err := parseExampleLine(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		examples = append(examples, ex)
		if len(examples) > maxExamples {
			return nil, fmt.Errorf("dataset exceeds max_examples (%d)", maxExamples)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read dataset: %w", err)
	}
	if len(examples) < minExamples {
		return nil, fmt.Errorf("dataset must contain at least %d examples (got %d)", minExamples, len(examples))
	}
	return examples, nil
}

// SplitTrainVal deterministically splits examples into train and validation slices.
// Returns (examples, nil) when valSplit <= 0 or len(examples) < 6.
func SplitTrainVal(examples []TrainingExample, valSplit float64) (train, val []TrainingExample) {
	if valSplit <= 0 || len(examples) < 6 {
		return examples, nil
	}
	if valSplit > 0.5 {
		valSplit = 0.5
	}
	valCount := max(1, int(math.Round(float64(len(examples))*valSplit)))
	maxVal := len(examples) - minDatasetExamples
	if maxVal < 1 {
		return examples, nil
	}
	if valCount > maxVal {
		valCount = maxVal
	}

	isVal := make([]bool, len(examples))
	step := float64(len(examples)) / float64(valCount)
	picked := 0
	for i := range valCount {
		idx := int(math.Floor(float64(i)*step + step/2.0))
		if idx >= len(examples) {
			idx = len(examples) - 1
		}
		for idx < len(examples) && isVal[idx] {
			idx++
		}
		if idx >= len(examples) {
			for j := len(examples) - 1; j >= 0; j-- {
				if !isVal[j] {
					idx = j
					break
				}
			}
		}
		if !isVal[idx] {
			isVal[idx] = true
			picked++
		}
	}
	if picked == 0 {
		return examples, nil
	}

	train = make([]TrainingExample, 0, len(examples)-picked)
	val = make([]TrainingExample, 0, picked)
	for i, ex := range examples {
		if isVal[i] {
			val = append(val, ex)
		} else {
			train = append(train, ex)
		}
	}
	return train, val
}

// ParseInlineExamples validates and normalizes inline JSON training objects.
func ParseInlineExamples(items []json.RawMessage, maxExamples int) ([]TrainingExample, error) {
	if maxExamples <= 0 {
		maxExamples = 5000
	}
	if len(items) < minDatasetExamples {
		return nil, fmt.Errorf("dataset must contain at least %d examples (got %d)", minDatasetExamples, len(items))
	}
	if len(items) > maxExamples {
		return nil, fmt.Errorf("dataset exceeds max_examples (%d)", maxExamples)
	}
	out := make([]TrainingExample, 0, len(items))
	for i, raw := range items {
		ex, err := parseExampleLine(raw)
		if err != nil {
			return nil, fmt.Errorf("example %d: %w", i+1, err)
		}
		out = append(out, ex)
	}
	return out, nil
}

func parseExampleLine(line []byte) (TrainingExample, error) {
	var rec struct {
		Messages   []core.ForgeChatMessage `json:"messages"`
		Prompt     *string                 `json:"prompt"`
		Completion *string                 `json:"completion"`
		Text       *string                 `json:"text"`
	}
	if err := json.Unmarshal(line, &rec); err != nil {
		return TrainingExample{}, fmt.Errorf("invalid JSON: %w", err)
	}

	switch {
	case len(rec.Messages) > 0:
		msgs := make([]core.ForgeChatMessage, 0, len(rec.Messages))
		for _, m := range rec.Messages {
			role := strings.ToLower(strings.TrimSpace(m.Role))
			if role != "system" && role != "user" && role != "assistant" {
				return TrainingExample{}, fmt.Errorf("invalid message role %q (expected system, user, or assistant)", m.Role)
			}
			content := strings.TrimSpace(m.Content)
			if content == "" {
				return TrainingExample{}, fmt.Errorf("message content must not be empty")
			}
			msgs = append(msgs, core.ForgeChatMessage{Role: role, Content: content})
		}
		return TrainingExample{Messages: msgs}, nil

	case rec.Prompt != nil || rec.Completion != nil:
		if rec.Prompt == nil || rec.Completion == nil {
			return TrainingExample{}, fmt.Errorf("both 'prompt' and 'completion' are required")
		}
		p := strings.TrimSpace(*rec.Prompt)
		c := strings.TrimSpace(*rec.Completion)
		if p == "" || c == "" {
			return TrainingExample{}, fmt.Errorf("'prompt' and 'completion' must not be empty")
		}
		return TrainingExample{
			Messages: []core.ForgeChatMessage{
				{Role: "user", Content: p},
				{Role: "assistant", Content: c},
			},
		}, nil

	case rec.Text != nil:
		t := strings.TrimSpace(*rec.Text)
		if t == "" {
			return TrainingExample{}, fmt.Errorf("'text' must not be empty")
		}
		return TrainingExample{Text: t}, nil

	default:
		return TrainingExample{}, fmt.Errorf(`expected {"messages":[...]}, {"prompt":"...","completion":"..."}, or {"text":"..."}`)
	}
}

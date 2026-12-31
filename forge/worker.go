package forge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"ai-agent-world/core"
)

// HealthInfo reports worker connectivity and active base model metadata.
type HealthInfo struct {
	OK        bool   `json:"ok"`
	BaseModel string `json:"base_model,omitempty"`
	Info      string `json:"info,omitempty"`
}

// TrainRequest is sent from Forge Service to a GPU or mock Worker.
type TrainRequest struct {
	CheckpointID string            `json:"checkpoint_id"`
	Parent       string            `json:"parent"`
	Examples     []TrainingExample `json:"examples"`
	ValExamples  []TrainingExample `json:"val_examples,omitempty"`
	Epochs       int               `json:"epochs"`
	LearningRate float64           `json:"learning_rate"`
	LoraR        int               `json:"lora_r"`
	MaxSeqLen    int               `json:"max_seq_len,omitempty"`
	MaskPrompt   *bool             `json:"mask_prompt,omitempty"`
}

// TrainResult is returned by a Worker after completing fine-tuning.
type TrainResult struct {
	CheckpointID    string    `json:"checkpoint_id"`
	FinalLoss       float64   `json:"final_loss"`
	LossHistory     []float64 `json:"loss_history"`
	EvalLoss        float64   `json:"eval_loss,omitempty"`
	EvalLossHistory []float64 `json:"eval_loss_history,omitempty"`
	DurationSec     float64   `json:"duration_sec"`
	GGUFBase64      string    `json:"gguf_base64,omitempty"`
}

// BatchItem describes one chat or completion item in a batch inference request.
type BatchItem struct {
	Mode        string                  `json:"mode"`
	Messages    []core.ForgeChatMessage `json:"messages,omitempty"`
	Prompt      string                  `json:"prompt,omitempty"`
	Temperature *float64                `json:"temperature,omitempty"`
	MaxTokens   int                     `json:"max_tokens,omitempty"`
}

// BatchResultItem is one generated output returned by Worker.Batch.
type BatchResultItem struct {
	Output           string `json:"output"`
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
	FinishReason     string `json:"finish_reason,omitempty"`
}

// Worker abstracts the RunPod/Colab FastAPI training & inference server.
type Worker interface {
	Health(ctx context.Context) (HealthInfo, error)
	Train(ctx context.Context, req TrainRequest) (TrainResult, error)
	Chat(ctx context.Context, checkpoint string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error)
	Complete(ctx context.Context, checkpoint, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error)
	Batch(ctx context.Context, checkpoint string, items []BatchItem) ([]BatchResultItem, error)
}

type httpStatusError struct {
	status  int
	method  string
	path    string
	message string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("forge worker %s %s returned %d: %s", e.method, e.path, e.status, e.message)
}

// RemoteWorker calls the standalone forge-worker FastAPI service over HTTP.
type RemoteWorker struct {
	baseURL string
	apiKey  string
	client  *http.Client
}

// NewRemoteWorker creates a RemoteWorker targeting baseURL with optional Bearer auth.
func NewRemoteWorker(baseURL, apiKey string, timeout time.Duration) *RemoteWorker {
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	return &RemoteWorker{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		apiKey:  strings.TrimSpace(apiKey),
		client:  &http.Client{Timeout: timeout},
	}
}

func (w *RemoteWorker) doJSON(ctx context.Context, method, path string, reqBody, out any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, w.baseURL+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if w.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+w.apiKey)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(respBody))
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return &httpStatusError{
			status:  resp.StatusCode,
			method:  method,
			path:    path,
			message: msg,
		}
	}
	if out != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("decode worker response: %w", err)
		}
	}
	return nil
}

func (w *RemoteWorker) Health(ctx context.Context) (HealthInfo, error) {
	var resp struct {
		OK        bool   `json:"ok"`
		Status    string `json:"status"`
		BaseModel string `json:"base_model"`
		Device    string `json:"device"`
		Busy      bool   `json:"busy"`
	}
	if err := w.doJSON(ctx, http.MethodGet, "/health", nil, &resp); err != nil {
		return HealthInfo{OK: false, Info: err.Error()}, err
	}
	ok := resp.OK || strings.EqualFold(strings.TrimSpace(resp.Status), "ok")
	info := resp.Device
	if info == "" && strings.EqualFold(strings.TrimSpace(resp.Status), "ok") {
		info = "llama-server"
	}
	if resp.Busy {
		if info != "" {
			info += " (busy)"
		} else {
			info = "busy"
		}
	}
	return HealthInfo{OK: ok, BaseModel: resp.BaseModel, Info: info}, nil
}

func (w *RemoteWorker) Train(ctx context.Context, req TrainRequest) (TrainResult, error) {
	var res TrainResult
	if err := w.doJSON(ctx, http.MethodPost, "/train", req, &res); err != nil {
		return TrainResult{}, err
	}
	return res, nil
}

func (w *RemoteWorker) Chat(ctx context.Context, checkpoint string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error) {
	if maxTokens <= 0 {
		maxTokens = 256
	}
	payload := map[string]any{
		"model":      checkpoint,
		"messages":   messages,
		"max_tokens": maxTokens,
	}
	if temp != nil {
		payload["temperature"] = *temp
	}
	var resp struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := w.doJSON(ctx, http.MethodPost, "/v1/chat/completions", payload, &resp); err != nil {
		return core.ForgeChatResponse{}, err
	}
	if len(resp.Choices) == 0 {
		return core.ForgeChatResponse{}, fmt.Errorf("forge worker returned no choices")
	}
	return core.ForgeChatResponse{
		Checkpoint:       checkpoint,
		Content:          strings.TrimSpace(resp.Choices[0].Message.Content),
		PromptTokens:     resp.Usage.PromptTokens,
		CompletionTokens: resp.Usage.CompletionTokens,
		FinishReason:     resp.Choices[0].FinishReason,
	}, nil
}

func (w *RemoteWorker) Complete(ctx context.Context, checkpoint, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	if maxTokens <= 0 {
		maxTokens = 128
	}
	payload := map[string]any{
		"model":      checkpoint,
		"prompt":     prompt,
		"max_tokens": maxTokens,
	}
	if temp != nil {
		payload["temperature"] = *temp
	}
	var resp struct {
		Choices []struct {
			Text         string `json:"text"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := w.doJSON(ctx, http.MethodPost, "/v1/completions", payload, &resp); err != nil {
		return core.ForgeCompleteResponse{}, err
	}
	if len(resp.Choices) == 0 {
		return core.ForgeCompleteResponse{}, fmt.Errorf("forge worker returned no choices")
	}
	return core.ForgeCompleteResponse{
		Checkpoint:       checkpoint,
		Text:             resp.Choices[0].Text,
		PromptTokens:     resp.Usage.PromptTokens,
		CompletionTokens: resp.Usage.CompletionTokens,
		FinishReason:     resp.Choices[0].FinishReason,
	}, nil
}

func (w *RemoteWorker) Batch(ctx context.Context, checkpoint string, items []BatchItem) ([]BatchResultItem, error) {
	if len(items) == 0 {
		return nil, nil
	}
	payload := map[string]any{
		"model": checkpoint,
		"items": items,
	}
	var resp struct {
		Results []BatchResultItem `json:"results"`
	}
	err := w.doJSON(ctx, http.MethodPost, "/v1/batch", payload, &resp)
	if err == nil {
		if len(resp.Results) != len(items) {
			return nil, fmt.Errorf("forge worker /v1/batch returned %d results for %d items", len(resp.Results), len(items))
		}
		return resp.Results, nil
	}
	if se, ok := err.(*httpStatusError); !ok || se.status != http.StatusNotFound {
		return nil, err
	}
	return runSequentialBatch(ctx, w, checkpoint, items)
}

func runSequentialBatch(ctx context.Context, w Worker, checkpoint string, items []BatchItem) ([]BatchResultItem, error) {
	out := make([]BatchResultItem, 0, len(items))
	for _, it := range items {
		if strings.EqualFold(it.Mode, "complete") {
			res, err := w.Complete(ctx, checkpoint, it.Prompt, it.Temperature, it.MaxTokens)
			if err != nil {
				return nil, err
			}
			out = append(out, BatchResultItem{
				Output:           res.Text,
				PromptTokens:     res.PromptTokens,
				CompletionTokens: res.CompletionTokens,
				FinishReason:     res.FinishReason,
			})
		} else {
			res, err := w.Chat(ctx, checkpoint, it.Messages, it.Temperature, it.MaxTokens)
			if err != nil {
				return nil, err
			}
			out = append(out, BatchResultItem{
				Output:           res.Content,
				PromptTokens:     res.PromptTokens,
				CompletionTokens: res.CompletionTokens,
				FinishReason:     res.FinishReason,
			})
		}
	}
	return out, nil
}

// MockWorker is an in-memory Worker for local development and tests without a GPU.
type MockWorker struct {
	BaseModel string
	FailTrain error

	mu          sync.Mutex
	samplesByID map[string]string
}

// NewMockWorker constructs a deterministic in-memory Forge worker.
func NewMockWorker(baseModel string) *MockWorker {
	if strings.TrimSpace(baseModel) == "" {
		baseModel = "Qwen/Qwen2.5-1.5B"
	}
	return &MockWorker{
		BaseModel:   baseModel,
		samplesByID: make(map[string]string),
	}
}

func (m *MockWorker) Health(_ context.Context) (HealthInfo, error) {
	return HealthInfo{OK: true, BaseModel: m.BaseModel, Info: "mock worker (in-memory)"}, nil
}

func (m *MockWorker) Train(_ context.Context, req TrainRequest) (TrainResult, error) {
	start := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailTrain != nil {
		return TrainResult{}, m.FailTrain
	}
	steps := max(4, min(16, req.Epochs*4))
	history := make([]float64, steps)
	startLoss := 2.4
	for i := range steps {
		frac := float64(i) / float64(max(1, steps-1))
		loss := startLoss*math.Exp(-1.6*frac) + 0.15
		history[i] = math.Round(loss*1000) / 1000
	}
	snippet := ""
	if len(req.Examples) > 0 {
		ex := req.Examples[0]
		if ex.Text != "" {
			snippet = ex.Text
		} else if len(ex.Messages) > 0 {
			snippet = ex.Messages[len(ex.Messages)-1].Content
		}
		if len(snippet) > 80 {
			snippet = snippet[:80]
		}
	}
	m.samplesByID[req.CheckpointID] = snippet
	var evalHist []float64
	var evalLoss float64
	if len(req.ValExamples) > 0 {
		ep := max(1, req.Epochs)
		evalHist = make([]float64, ep)
		for i := range ep {
			frac := float64(i+1) / float64(ep)
			el := (startLoss*math.Exp(-1.35*frac) + 0.25)
			evalHist[i] = math.Round(el*1000) / 1000
		}
		evalLoss = evalHist[len(evalHist)-1]
	}
	return TrainResult{
		CheckpointID:    req.CheckpointID,
		FinalLoss:       history[len(history)-1],
		LossHistory:     history,
		EvalLoss:        evalLoss,
		EvalLossHistory: evalHist,
		DurationSec:     time.Since(start).Seconds(),
	}, nil
}

func (m *MockWorker) Chat(_ context.Context, checkpoint string, messages []core.ForgeChatMessage, _ *float64, _ int) (core.ForgeChatResponse, error) {
	m.mu.Lock()
	snippet := m.samplesByID[checkpoint]
	m.mu.Unlock()
	lastUser := ""
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "user" {
			lastUser = messages[i].Content
			break
		}
	}
	var reply string
	switch {
	case checkpoint == "" || checkpoint == "base":
		reply = fmt.Sprintf("[base raw] %s ... static hum ... not yet fine-tuned", truncateStr(lastUser, 40))
	case snippet != "":
		reply = fmt.Sprintf("[%s] %s (heard: %s)", checkpoint, snippet, truncateStr(lastUser, 40))
	default:
		reply = fmt.Sprintf("[%s] acknowledged: %s", checkpoint, truncateStr(lastUser, 60))
	}
	return core.ForgeChatResponse{
		Checkpoint:       checkpoint,
		Content:          reply,
		PromptTokens:     int64(len(lastUser)/4 + 8),
		CompletionTokens: int64(len(reply)/4 + 4),
		FinishReason:     "stop",
	}, nil
}

func (m *MockWorker) Complete(_ context.Context, checkpoint, prompt string, _ *float64, _ int) (core.ForgeCompleteResponse, error) {
	m.mu.Lock()
	snippet := m.samplesByID[checkpoint]
	m.mu.Unlock()
	text := fmt.Sprintf(" ... [%s completion] %s", checkpoint, snippet)
	return core.ForgeCompleteResponse{
		Checkpoint:       checkpoint,
		Text:             text,
		PromptTokens:     int64(len(prompt)/4 + 4),
		CompletionTokens: int64(len(text)/4 + 4),
		FinishReason:     "stop",
	}, nil
}

func (m *MockWorker) Batch(ctx context.Context, checkpoint string, items []BatchItem) ([]BatchResultItem, error) {
	return runSequentialBatch(ctx, m, checkpoint, items)
}

func truncateStr(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

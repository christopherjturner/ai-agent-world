package forge

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"ai-agent-world/core"
)

// RunPodConfig configures a RunPod Serverless endpoint client.
type RunPodConfig struct {
	EndpointID   string
	APIKey       string
	BaseModel    string
	PollInterval time.Duration
	TrainTimeout time.Duration
	ChatTimeout  time.Duration
}

// RunPodWorker calls a RunPod Serverless endpoint running forge-worker/rp_handler.py.
type RunPodWorker struct {
	baseURL      string
	apiKey       string
	baseModel    string
	pollInterval time.Duration
	trainTimeout time.Duration
	chatTimeout  time.Duration
	client       *http.Client
}

// NewRunPodWorker creates a Worker targeting a RunPod Serverless endpoint ID or full base URL.
func NewRunPodWorker(cfg RunPodConfig) *RunPodWorker {
	target := strings.TrimRight(strings.TrimSpace(cfg.EndpointID), "/")
	if target != "" && !strings.HasPrefix(target, "http://") && !strings.HasPrefix(target, "https://") {
		target = "https://api.runpod.ai/v2/" + target
	}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = 2 * time.Second
	}
	trainTO := cfg.TrainTimeout
	if trainTO <= 0 {
		trainTO = 15 * time.Minute
	}
	chatTO := cfg.ChatTimeout
	if chatTO <= 0 {
		chatTO = 120 * time.Second
	}
	return &RunPodWorker{
		baseURL:      target,
		apiKey:       strings.TrimSpace(cfg.APIKey),
		baseModel:    strings.TrimSpace(cfg.BaseModel),
		pollInterval: poll,
		trainTimeout: trainTO,
		chatTimeout:  chatTO,
		client:       &http.Client{Timeout: 120 * time.Second},
	}
}

type runPodJobResponse struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Error  string          `json:"error,omitempty"`
	Output json.RawMessage `json:"output,omitempty"`
}

func (w *RunPodWorker) doJSON(ctx context.Context, method, path string, reqBody, out any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal runpod request: %w", err)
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
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 24<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(respBody))
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return fmt.Errorf("runpod %s %s returned %d: %s", method, path, resp.StatusCode, msg)
	}
	if out != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("decode runpod response: %w", err)
		}
	}
	return nil
}

func (w *RunPodWorker) cancelBestEffort(jobID string) {
	if strings.TrimSpace(jobID) == "" {
		return
	}
	cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = w.doJSON(cctx, http.MethodPost, "/cancel/"+jobID, nil, nil)
}

func (w *RunPodWorker) pollJob(ctx context.Context, jobID string, timeout time.Duration) (json.RawMessage, error) {
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	for {
		var jr runPodJobResponse
		if err := w.doJSON(pctx, http.MethodGet, "/status/"+jobID, nil, &jr); err != nil {
			if ctx.Err() != nil {
				w.cancelBestEffort(jobID)
			}
			return nil, err
		}
		switch strings.ToUpper(strings.TrimSpace(jr.Status)) {
		case "COMPLETED":
			return jr.Output, nil
		case "FAILED", "CANCELLED", "TIMED_OUT":
			msg := strings.TrimSpace(jr.Error)
			if msg == "" {
				msg = "status=" + jr.Status
			}
			return nil, fmt.Errorf("runpod job %s %s: %s", jobID, jr.Status, msg)
		case "IN_QUEUE", "IN_PROGRESS", "":
			select {
			case <-pctx.Done():
				w.cancelBestEffort(jobID)
				return nil, pctx.Err()
			case <-ticker.C:
			}
		default:
			select {
			case <-pctx.Done():
				w.cancelBestEffort(jobID)
				return nil, pctx.Err()
			case <-ticker.C:
			}
		}
	}
}

func (w *RunPodWorker) runSync(ctx context.Context, input map[string]any, timeout time.Duration) (json.RawMessage, error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var jr runPodJobResponse
	if err := w.doJSON(rctx, http.MethodPost, "/runsync", map[string]any{"input": input}, &jr); err != nil {
		return nil, err
	}
	switch strings.ToUpper(strings.TrimSpace(jr.Status)) {
	case "COMPLETED":
		return jr.Output, nil
	case "IN_QUEUE", "IN_PROGRESS":
		return w.pollJob(rctx, jr.ID, timeout)
	case "FAILED", "CANCELLED", "TIMED_OUT":
		msg := strings.TrimSpace(jr.Error)
		if msg == "" {
			msg = "status=" + jr.Status
		}
		return nil, fmt.Errorf("runpod job %s %s: %s", jr.ID, jr.Status, msg)
	default:
		if jr.ID != "" {
			return w.pollJob(rctx, jr.ID, timeout)
		}
		return nil, fmt.Errorf("unexpected runpod status %q", jr.Status)
	}
}

func (w *RunPodWorker) runAsync(ctx context.Context, input map[string]any, timeout time.Duration) (json.RawMessage, error) {
	var jr runPodJobResponse
	if err := w.doJSON(ctx, http.MethodPost, "/run", map[string]any{"input": input}, &jr); err != nil {
		return nil, err
	}
	if strings.ToUpper(strings.TrimSpace(jr.Status)) == "COMPLETED" {
		return jr.Output, nil
	}
	if jr.ID == "" {
		return nil, fmt.Errorf("runpod /run did not return job id (status=%q)", jr.Status)
	}
	return w.pollJob(ctx, jr.ID, timeout)
}

func (w *RunPodWorker) Health(ctx context.Context) (HealthInfo, error) {
	out, err := w.runSync(ctx, map[string]any{"op": "health"}, 30*time.Second)
	if err != nil {
		return HealthInfo{OK: false, BaseModel: w.baseModel, Info: err.Error()}, err
	}
	var resp struct {
		OK        bool   `json:"ok"`
		BaseModel string `json:"base_model"`
		Device    string `json:"device"`
		Busy      bool   `json:"busy"`
		Error     string `json:"error"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		return HealthInfo{OK: false, BaseModel: w.baseModel, Info: err.Error()}, err
	}
	if resp.Error != "" {
		return HealthInfo{OK: false, BaseModel: resp.BaseModel, Info: resp.Error}, fmt.Errorf("%s", resp.Error)
	}
	info := resp.Device
	if info == "" {
		info = "runpod serverless"
	} else {
		info = "runpod (" + info + ")"
	}
	if resp.Busy {
		info += " [busy]"
	}
	return HealthInfo{OK: resp.OK, BaseModel: resp.BaseModel, Info: info}, nil
}

func (w *RunPodWorker) Train(ctx context.Context, req TrainRequest) (TrainResult, error) {
	input := map[string]any{
		"op":            "train",
		"checkpoint_id": req.CheckpointID,
		"parent":        req.Parent,
		"examples":      req.Examples,
		"epochs":        req.Epochs,
		"learning_rate": req.LearningRate,
		"lora_r":        req.LoraR,
	}
	if req.MaxSeqLen > 0 {
		input["max_seq_len"] = req.MaxSeqLen
	}
	if len(req.ValExamples) > 0 {
		input["val_examples"] = req.ValExamples
	}
	if req.MaskPrompt != nil {
		input["mask_prompt"] = *req.MaskPrompt
	}
	out, err := w.runAsync(ctx, input, w.trainTimeout)
	if err != nil {
		return TrainResult{}, err
	}
	var res struct {
		TrainResult
		Error string `json:"error"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		return TrainResult{}, fmt.Errorf("decode runpod train output: %w", err)
	}
	if res.Error != "" {
		return TrainResult{}, fmt.Errorf("runpod train error: %s", res.Error)
	}
	return res.TrainResult, nil
}

func (w *RunPodWorker) Chat(ctx context.Context, checkpoint string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error) {
	if maxTokens <= 0 {
		maxTokens = 256
	}
	input := map[string]any{
		"op":         "chat",
		"model":      checkpoint,
		"messages":   messages,
		"max_tokens": maxTokens,
	}
	if temp != nil {
		input["temperature"] = *temp
	}
	out, err := w.runSync(ctx, input, w.chatTimeout)
	if err != nil {
		return core.ForgeChatResponse{}, err
	}
	var resp struct {
		Error   string `json:"error"`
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
	if err := json.Unmarshal(out, &resp); err != nil {
		return core.ForgeChatResponse{}, fmt.Errorf("decode runpod chat output: %w", err)
	}
	if resp.Error != "" {
		return core.ForgeChatResponse{}, fmt.Errorf("runpod chat error: %s", resp.Error)
	}
	if len(resp.Choices) == 0 {
		return core.ForgeChatResponse{}, fmt.Errorf("runpod chat returned no choices")
	}
	return core.ForgeChatResponse{
		Checkpoint:       checkpoint,
		Content:          strings.TrimSpace(resp.Choices[0].Message.Content),
		PromptTokens:     resp.Usage.PromptTokens,
		CompletionTokens: resp.Usage.CompletionTokens,
		FinishReason:     resp.Choices[0].FinishReason,
	}, nil
}

func (w *RunPodWorker) Complete(ctx context.Context, checkpoint, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	if maxTokens <= 0 {
		maxTokens = 128
	}
	input := map[string]any{
		"op":         "complete",
		"model":      checkpoint,
		"prompt":     prompt,
		"max_tokens": maxTokens,
	}
	if temp != nil {
		input["temperature"] = *temp
	}
	out, err := w.runSync(ctx, input, w.chatTimeout)
	if err != nil {
		return core.ForgeCompleteResponse{}, err
	}
	var resp struct {
		Error   string `json:"error"`
		Choices []struct {
			Text         string `json:"text"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		return core.ForgeCompleteResponse{}, fmt.Errorf("decode runpod complete output: %w", err)
	}
	if resp.Error != "" {
		return core.ForgeCompleteResponse{}, fmt.Errorf("runpod complete error: %s", resp.Error)
	}
	if len(resp.Choices) == 0 {
		return core.ForgeCompleteResponse{}, fmt.Errorf("runpod complete returned no choices")
	}
	return core.ForgeCompleteResponse{
		Checkpoint:       checkpoint,
		Text:             resp.Choices[0].Text,
		PromptTokens:     resp.Usage.PromptTokens,
		CompletionTokens: resp.Usage.CompletionTokens,
		FinishReason:     resp.Choices[0].FinishReason,
	}, nil
}

func (w *RunPodWorker) Batch(ctx context.Context, checkpoint string, items []BatchItem) ([]BatchResultItem, error) {
	if len(items) == 0 {
		return nil, nil
	}
	input := map[string]any{
		"op":    "batch",
		"model": checkpoint,
		"items": items,
	}
	out, err := w.runAsync(ctx, input, w.trainTimeout)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Error   string            `json:"error"`
		Results []BatchResultItem `json:"results"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		return nil, fmt.Errorf("decode runpod batch output: %w", err)
	}
	if resp.Error != "" {
		return nil, fmt.Errorf("runpod batch error: %s", resp.Error)
	}
	if len(resp.Results) != len(items) {
		return nil, fmt.Errorf("runpod batch returned %d results for %d items", len(resp.Results), len(items))
	}
	return resp.Results, nil
}

// HybridWorker pairs a remote training Worker (e.g. RunPod Serverless) with a
// separate inference Worker (e.g. local llama-server on CPU/iGPU).
type HybridWorker struct {
	trainer     Worker
	inferer     Worker
	adaptersDir string
}

// NewHybridWorker routes Train to trainer and Health/Chat/Complete to inferer.
func NewHybridWorker(trainer, inferer Worker, adaptersDir string) *HybridWorker {
	return &HybridWorker{
		trainer:     trainer,
		inferer:     inferer,
		adaptersDir: adaptersDir,
	}
}

func (h *HybridWorker) Health(ctx context.Context) (HealthInfo, error) {
	hi, err := h.inferer.Health(ctx)
	info := hi.Info
	if info == "" {
		info = "inference"
	}
	hi.Info = fmt.Sprintf("inference: %s | trainer: runpod", info)
	return hi, err
}

func (h *HybridWorker) Train(ctx context.Context, req TrainRequest) (TrainResult, error) {
	res, err := h.trainer.Train(ctx, req)
	if err != nil {
		return TrainResult{}, err
	}
	if strings.TrimSpace(res.GGUFBase64) != "" && h.adaptersDir != "" {
		data, derr := base64.StdEncoding.DecodeString(res.GGUFBase64)
		if derr != nil {
			return TrainResult{}, fmt.Errorf("decode returned GGUF adapter: %w", derr)
		}
		if err := os.MkdirAll(h.adaptersDir, 0o755); err != nil {
			return TrainResult{}, fmt.Errorf("mkdir adapters dir: %w", err)
		}
		dest := filepath.Join(h.adaptersDir, req.CheckpointID+".gguf")
		tmp, err := os.CreateTemp(h.adaptersDir, ".adapter-*.gguf.tmp")
		if err != nil {
			return TrainResult{}, fmt.Errorf("create temp adapter file: %w", err)
		}
		tmpPath := tmp.Name()
		if _, err := tmp.Write(data); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return TrainResult{}, fmt.Errorf("write adapter file: %w", err)
		}
		_ = tmp.Sync()
		_ = tmp.Close()
		if err := os.Rename(tmpPath, dest); err != nil {
			_ = os.Remove(tmpPath)
			return TrainResult{}, fmt.Errorf("commit adapter file: %w", err)
		}
	}
	return res, nil
}

func (h *HybridWorker) Chat(ctx context.Context, checkpoint string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error) {
	return h.inferer.Chat(ctx, checkpoint, messages, temp, maxTokens)
}

func (h *HybridWorker) Complete(ctx context.Context, checkpoint, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	return h.inferer.Complete(ctx, checkpoint, prompt, temp, maxTokens)
}

func (h *HybridWorker) Batch(ctx context.Context, checkpoint string, items []BatchItem) ([]BatchResultItem, error) {
	return h.inferer.Batch(ctx, checkpoint, items)
}

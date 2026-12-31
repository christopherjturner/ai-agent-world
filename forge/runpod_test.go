package forge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ai-agent-world/core"
)

func TestRunPodWorkerSyncColdStartAsyncAndCancel(t *testing.T) {
	var authHeader string
	var statusPolls atomic.Int32
	var canceled atomic.Bool

	mux := http.NewServeMux()
	mux.HandleFunc("POST /runsync", func(w http.ResponseWriter, r *http.Request) {
		authHeader = r.Header.Get("Authorization")
		var body struct {
			Input map[string]any `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		op, _ := body.Input["op"].(string)
		switch op {
		case "health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "h1",
				"status": "COMPLETED",
				"output": map[string]any{"ok": true, "base_model": "Qwen/Qwen2.5-1.5B", "device": "RTX 4090"},
			})
		case "chat":
			// Simulate cold-start falling through to async polling.
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "c1", "status": "IN_QUEUE"})
		case "complete":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "p1",
				"status": "COMPLETED",
				"output": map[string]any{
					"choices": []map[string]any{{"text": " world", "finish_reason": "stop"}},
					"usage":   map[string]any{"prompt_tokens": 2, "completion_tokens": 1},
				},
			})
		}
	})
	mux.HandleFunc("POST /run", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input map[string]any `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Input["checkpoint_id"] == "failme" {
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "t-fail", "status": "IN_QUEUE"})
			return
		}
		if body.Input["checkpoint_id"] == "cancelme" {
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "t-cancel", "status": "IN_QUEUE"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "t1", "status": "IN_QUEUE"})
	})
	mux.HandleFunc("GET /status/{id}", func(w http.ResponseWriter, r *http.Request) {
		switch r.PathValue("id") {
		case "c1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "c1",
				"status": "COMPLETED",
				"output": map[string]any{
					"choices": []map[string]any{{"message": map[string]any{"content": "hello from pod"}, "finish_reason": "stop"}},
					"usage":   map[string]any{"prompt_tokens": 5, "completion_tokens": 3},
				},
			})
		case "t1":
			n := statusPolls.Add(1)
			if n == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "t1", "status": "IN_PROGRESS"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "t1",
				"status": "COMPLETED",
				"output": map[string]any{
					"checkpoint_id": "v1",
					"final_loss":    0.42,
					"loss_history":  []float64{1.5, 0.8, 0.42},
					"duration_sec":  12.3,
					"gguf_base64":   base64.StdEncoding.EncodeToString([]byte("FAKEGGUF")),
				},
			})
		case "t-fail":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "t-fail", "status": "FAILED", "error": "cuda oom"})
		case "t-cancel":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "t-cancel", "status": "IN_PROGRESS"})
		}
	})
	mux.HandleFunc("POST /cancel/{id}", func(w http.ResponseWriter, _ *http.Request) {
		canceled.Store(true)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "CANCELLED"})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	rw := NewRunPodWorker(RunPodConfig{
		EndpointID:   ts.URL,
		APIKey:       "rp_secret",
		BaseModel:    "Qwen/Qwen2.5-1.5B",
		PollInterval: 10 * time.Millisecond,
		TrainTimeout: 2 * time.Second,
		ChatTimeout:  2 * time.Second,
	})

	ctx := context.Background()
	hi, err := rw.Health(ctx)
	if err != nil || !hi.OK || !strings.Contains(hi.Info, "RTX 4090") || authHeader != "Bearer rp_secret" {
		t.Fatalf("unexpected health: hi=%+v err=%v auth=%q", hi, err, authHeader)
	}

	// Cold-start /runsync falls through to /status polling.
	chatRes, err := rw.Chat(ctx, "v1", []core.ForgeChatMessage{{Role: "user", Content: "hi"}}, nil, 64)
	if err != nil || chatRes.Content != "hello from pod" {
		t.Fatalf("unexpected chat: res=%+v err=%v", chatRes, err)
	}

	compRes, err := rw.Complete(ctx, "base", "hello", nil, 32)
	if err != nil || compRes.Text != " world" {
		t.Fatalf("unexpected complete: res=%+v err=%v", compRes, err)
	}

	// Async train polling.
	trainRes, err := rw.Train(ctx, TrainRequest{CheckpointID: "v1", Parent: "base", Epochs: 2})
	if err != nil || trainRes.FinalLoss != 0.42 || statusPolls.Load() < 2 {
		t.Fatalf("unexpected train result: res=%+v err=%v polls=%d", trainRes, err, statusPolls.Load())
	}

	// Failed job returns error.
	if _, err := rw.Train(ctx, TrainRequest{CheckpointID: "failme", Parent: "base"}); err == nil || !strings.Contains(err.Error(), "cuda oom") {
		t.Fatalf("expected cuda oom error, got %v", err)
	}

	// Cancelled context triggers /cancel.
	cctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	if _, err := rw.Train(cctx, TrainRequest{CheckpointID: "cancelme", Parent: "base"}); err == nil {
		t.Fatal("expected cancel error")
	}
	if !canceled.Load() {
		t.Fatal("expected /cancel endpoint to be called on context cancellation")
	}
}

func TestHybridWorkerWithLlamaServerHealthAndGGUF(t *testing.T) {
	// Fake llama-server returning {"status":"ok"} on /health.
	llamaMux := http.NewServeMux()
	llamaMux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
	})
	llamaMux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": "from llama-server"}, "finish_reason": "stop"}},
		})
	})
	llamaTS := httptest.NewServer(llamaMux)
	defer llamaTS.Close()

	// Fake RunPod trainer returning a base64 GGUF LoRA.
	rpMux := http.NewServeMux()
	rpMux.HandleFunc("POST /run", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "t-gguf",
			"status": "COMPLETED",
			"output": map[string]any{
				"checkpoint_id": "v1",
				"final_loss":    0.35,
				"loss_history":  []float64{1.2, 0.35},
				"gguf_base64":   base64.StdEncoding.EncodeToString([]byte("GGUFDATA")),
			},
		})
	})
	rpTS := httptest.NewServer(rpMux)
	defer rpTS.Close()

	adaptersDir := t.TempDir()
	hw := NewHybridWorker(
		NewRunPodWorker(RunPodConfig{EndpointID: rpTS.URL, PollInterval: 5 * time.Millisecond}),
		NewRemoteWorker(llamaTS.URL, "", 5*time.Second),
		adaptersDir,
	)

	hi, err := hw.Health(context.Background())
	if err != nil || !hi.OK || !strings.Contains(hi.Info, "llama-server") {
		t.Fatalf("unexpected hybrid health: hi=%+v err=%v", hi, err)
	}
	if _, err := hw.Train(context.Background(), TrainRequest{CheckpointID: "v1"}); err != nil {
		t.Fatalf("hybrid train failed: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(adaptersDir, "v1.gguf"))
	if err != nil || string(raw) != "GGUFDATA" {
		t.Fatalf("expected persisted v1.gguf adapter, err=%v raw=%q", err, string(raw))
	}
	chatRes, err := hw.Chat(context.Background(), "v1", []core.ForgeChatMessage{{Role: "user", Content: "hi"}}, nil, 32)
	if err != nil || chatRes.Content != "from llama-server" {
		t.Fatalf("unexpected hybrid chat: res=%+v err=%v", chatRes, err)
	}
}

func TestRunPodBatchAndTrainOptionsAndRemoteBatchFallback(t *testing.T) {
	var sawMaskPrompt bool
	var sawValExamples bool
	var sawBatchOp bool

	rpMux := http.NewServeMux()
	rpMux.HandleFunc("POST /run", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Input map[string]any `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body.Input["op"] {
		case "train":
			if mp, ok := body.Input["mask_prompt"].(bool); ok && mp {
				sawMaskPrompt = true
			}
			if ve, ok := body.Input["val_examples"].([]any); ok && len(ve) == 1 {
				sawValExamples = true
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "tr-1",
				"status": "COMPLETED",
				"output": map[string]any{
					"checkpoint_id":     "v1",
					"final_loss":        0.5,
					"loss_history":      []float64{1.2, 0.5},
					"eval_loss":         0.6,
					"eval_loss_history": []float64{0.9, 0.6},
				},
			})
		case "batch":
			sawBatchOp = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "ba-1",
				"status": "COMPLETED",
				"output": map[string]any{
					"results": []map[string]any{
						{"output": "chat out", "prompt_tokens": 3, "completion_tokens": 2, "finish_reason": "stop"},
						{"output": "comp out", "prompt_tokens": 2, "completion_tokens": 2, "finish_reason": "stop"},
					},
				},
			})
		}
	})
	rpTS := httptest.NewServer(rpMux)
	defer rpTS.Close()

	rw := NewRunPodWorker(RunPodConfig{EndpointID: rpTS.URL, PollInterval: 5 * time.Millisecond})
	mask := true
	trRes, err := rw.Train(context.Background(), TrainRequest{
		CheckpointID: "v1",
		Parent:       "base",
		Examples:     []TrainingExample{{Text: "a"}},
		ValExamples:  []TrainingExample{{Text: "val"}},
		MaskPrompt:   &mask,
		Epochs:       2,
	})
	if err != nil || !sawMaskPrompt || !sawValExamples || trRes.EvalLoss != 0.6 || len(trRes.EvalLossHistory) != 2 {
		t.Fatalf("unexpected runpod train with eval/mask: res=%+v err=%v mask=%v val=%v", trRes, err, sawMaskPrompt, sawValExamples)
	}

	items := []BatchItem{
		{Mode: "chat", Messages: []core.ForgeChatMessage{{Role: "user", Content: "hi"}}},
		{Mode: "complete", Prompt: "hello"},
	}
	bRes, err := rw.Batch(context.Background(), "v1", items)
	if err != nil || !sawBatchOp || len(bRes) != 2 || bRes[0].Output != "chat out" || bRes[1].Output != "comp out" {
		t.Fatalf("unexpected runpod batch: res=%+v err=%v saw=%v", bRes, err, sawBatchOp)
	}

	// RemoteWorker falls back cleanly to sequential chat/complete when /v1/batch returns 404.
	llamaMux := http.NewServeMux()
	llamaMux.HandleFunc("POST /v1/batch", func(w http.ResponseWriter, _ *http.Request) {
		http.NotFound(w, nil)
	})
	llamaMux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": "seq chat"}, "finish_reason": "stop"}},
		})
	})
	llamaMux.HandleFunc("POST /v1/completions", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"text": "seq comp", "finish_reason": "stop"}},
		})
	})
	llamaTS := httptest.NewServer(llamaMux)
	defer llamaTS.Close()

	hw := NewHybridWorker(rw, NewRemoteWorker(llamaTS.URL, "", 5*time.Second), t.TempDir())
	fbRes, err := hw.Batch(context.Background(), "v1", items)
	if err != nil || len(fbRes) != 2 || fbRes[0].Output != "seq chat" || fbRes[1].Output != "seq comp" {
		t.Fatalf("unexpected hybrid fallback batch: res=%+v err=%v", fbRes, err)
	}
}

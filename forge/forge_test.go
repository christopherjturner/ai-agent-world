package forge

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/proto"
)

func TestParseJSONLFormatsAndErrors(t *testing.T) {
	raw := strings.Join([]string{
		`{"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"}]}`,
		`{"prompt":"2+2?","completion":"4"}`,
		`{"text":"Raw town lore entry."}`,
		`{"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"yo"},{"role":"assistant","content":"yo"}]}`,
	}, "\n")
	exs, err := ParseJSONL([]byte(raw), 100)
	if err != nil {
		t.Fatalf("ParseJSONL failed: %v", err)
	}
	if len(exs) != 4 {
		t.Fatalf("expected 4 examples, got %d", len(exs))
	}
	if exs[1].Messages[0].Role != "user" || exs[1].Messages[1].Content != "4" {
		t.Fatalf("unexpected prompt/completion normalization: %+v", exs[1])
	}

	if _, err := ParseJSONL([]byte(`{"text":"only one"}`), 100); err == nil {
		t.Fatal("expected min examples error")
	}
	badLine := strings.Repeat(`{"text":"ok"}`+"\n", 3) + `{"bad":true}`
	if _, err := ParseJSONL([]byte(badLine), 100); err == nil || !strings.Contains(err.Error(), "line 4") {
		t.Fatalf("expected line 4 error, got %v", err)
	}
}

func TestForgeTrainLineageTreasuryPromoteAndBridge(t *testing.T) {
	dir := t.TempDir()
	filesDir := filepath.Join(dir, "files")
	if err := os.MkdirAll(filepath.Join(filesDir, "datasets"), 0o755); err != nil {
		t.Fatalf("mkdir datasets: %v", err)
	}
	dataset := strings.Join([]string{
		`{"prompt":"Who are you?","completion":"I am Spark from Forge Labs."}`,
		`{"prompt":"Favorite tool?","completion":"grep and curl."}`,
		`{"prompt":"Status?","completion":"Training smoothly."}`,
		`{"text":"We build small careful models."}`,
	}, "\n")
	if err := os.WriteFile(filepath.Join(filesDir, "datasets", "v1.jsonl"), []byte(dataset), 0o644); err != nil {
		t.Fatalf("write dataset: %v", err)
	}

	var mu sync.Mutex
	treasury := 0.05
	var promotedTo string

	mw := NewMockWorker("Qwen/Qwen2.5-1.5B")
	svc, err := NewService(Options{
		Config: config.ForgeConfig{
			Enabled:         true,
			Provider:        "mock",
			BaseModel:       "Qwen/Qwen2.5-1.5B",
			TrainCostUSD:    0.02,
			MaxExamples:     100,
			MaxEpochs:       5,
			PromoteMinLevel: "lead",
		},
		DataDir:     filepath.Join(dir, "forge"),
		HubFilesDir: filesDir,
		Worker:      mw,
		ChargeTreasury: func(_ core.AgentID, _ string, amt float64, _ string) error {
			mu.Lock()
			defer mu.Unlock()
			if amt > treasury+1e-9 {
				return errors.New("insufficient treasury")
			}
			treasury -= amt
			return nil
		},
		RefundTreasury: func(_ core.AgentID, _ string, amt float64, _ string) {
			mu.Lock()
			treasury += amt
			mu.Unlock()
		},
		CanPromote: func(actorID core.AgentID) (bool, string) {
			if actorID == "alice" || actorID == "lead" {
				return true, ""
			}
			return false, "requires lead or Boss"
		},
		OnPromoted: func(ckpt, _, _ string) {
			mu.Lock()
			promotedTo = ckpt
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.Start(ctx)
	defer svc.Stop()

	// Submit job v1.
	job, err := svc.SubmitTrain("bob", "Bob", SubmitTrainRequest{
		DatasetFile: "datasets/v1.jsonl",
		Parent:      "base",
		Epochs:      2,
	})
	if err != nil {
		t.Fatalf("SubmitTrain: %v", err)
	}
	if job.CheckpointID != "v1" {
		t.Fatalf("expected auto-named v1, got %q", job.CheckpointID)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := svc.State()
		if len(st.Checkpoints) == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(svc.State().Checkpoints) != 2 {
		t.Fatalf("expected v1 checkpoint to complete, got %+v", svc.State())
	}

	// Verify plot SVG written.
	svg, err := svc.PlotSVG("v1-loss.svg")
	if err != nil || !strings.Contains(string(svg), "v1 training loss") {
		t.Fatalf("expected loss SVG plot, err=%v svg=%q", err, string(svg))
	}

	// IC cannot promote; lead can promote.
	if _, err := svc.Promote("bob", "Bob", false, "v1", ""); err == nil {
		t.Fatal("expected IC promote to be rejected")
	}
	if _, err := svc.Promote("lead", "Lead", false, "v1", "passed eval"); err != nil {
		t.Fatalf("expected lead promote to succeed: %v", err)
	}
	mu.Lock()
	gotPromoted := promotedTo
	mu.Unlock()
	if gotPromoted != "v1" {
		t.Fatalf("expected OnPromoted=v1, got %q", gotPromoted)
	}

	// Chat against "active" uses v1.
	chatRes, err := svc.Chat(ctx, "active", []core.ForgeChatMessage{{Role: "user", Content: "Who are you?"}}, nil, 64)
	if err != nil || chatRes.Checkpoint != "v1" || !strings.Contains(chatRes.Content, "[v1]") {
		t.Fatalf("unexpected active chat response: res=%+v err=%v", chatRes, err)
	}

	// Failing job refunds treasury.
	mw.FailTrain = errors.New("oom")
	mu.Lock()
	beforeBal := treasury
	mu.Unlock()
	if _, err := svc.SubmitTrain("bob", "Bob", SubmitTrainRequest{DatasetFile: "datasets/v1.jsonl", Name: "v2", Parent: "v1"}); err != nil {
		t.Fatalf("SubmitTrain v2: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		bal := treasury
		mu.Unlock()
		if bal >= beforeBal-1e-6 && len(svc.State().Jobs) == 2 && svc.State().Jobs[1].Status == "failed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	afterBal := treasury
	mu.Unlock()
	if afterBal < beforeBal-1e-6 {
		t.Fatalf("expected refund on failed job: before=%.4f after=%.4f", beforeBal, afterBal)
	}

	// Bridge request returns raw SVG when X-Raw-Body=1.
	var gotFrame proto.Frame
	svc.HandleBridgeRequest(ctx, "", proto.Frame{
		ID:      7,
		Kind:    proto.FrameRequest,
		Method:  "GET",
		Path:    "/api/forge/plots/v1-loss.svg",
		Headers: map[string]string{"X-Agent-ID": "bob", "X-Agent-Name": "Bob"},
	}, func(f proto.Frame) error {
		gotFrame = f
		return nil
	})
	if gotFrame.Status != 200 || gotFrame.Headers["X-Raw-Body"] != "1" {
		t.Fatalf("unexpected plot bridge frame: %+v", gotFrame)
	}
	var svgStr string
	if err := json.Unmarshal(gotFrame.Body, &svgStr); err != nil || !strings.Contains(svgStr, "<svg") {
		t.Fatalf("expected quoted SVG body, err=%v raw=%s", err, string(gotFrame.Body))
	}
}

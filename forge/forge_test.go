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

func TestForgeLRAliasValEvalCallbacksAndPersistence(t *testing.T) {
	dir := t.TempDir()
	filesDir := filepath.Join(dir, "files")
	if err := os.MkdirAll(filepath.Join(filesDir, "datasets"), 0o755); err != nil {
		t.Fatalf("mkdir datasets: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(filesDir, "evals"), 0o755); err != nil {
		t.Fatalf("mkdir evals: %v", err)
	}

	trainData := strings.Join([]string{
		`{"prompt":"Who are you?","completion":"I am Spark from Forge Labs."}`,
		`{"prompt":"City?","completion":"Containerland."}`,
		`{"prompt":"Color?","completion":"Cobalt."}`,
		`{"prompt":"Role?","completion":"Helper."}`,
		`{"prompt":"Tool?","completion":"curl."}`,
		`{"prompt":"Lang?","completion":"Go."}`,
	}, "\n")
	if err := os.WriteFile(filepath.Join(filesDir, "datasets", "train.jsonl"), []byte(trainData), 0o644); err != nil {
		t.Fatalf("write train.jsonl: %v", err)
	}
	valData := `{"prompt":"Greeting?","completion":"Hello!"}` + "\n"
	if err := os.WriteFile(filepath.Join(filesDir, "datasets", "val.jsonl"), []byte(valData), 0o644); err != nil {
		t.Fatalf("write val.jsonl: %v", err)
	}
	suiteJSON := `{"suite":"smoke","cases":[
		{"id":"s1","name":"identity","prompt":"Who are you?","expected_contains":["spark"],"forbidden":["error"]},
		{"id":"s2","name":"miss","mode":"complete","prompt":"Hello","expected_exact":"never-matches"},
		{"id":"s3","name":"regex","prompt":"regex test","expected_regex":"\\[v1\\]"},
		{"id":"s4","name":"freeform","prompt":"just chat"}
	]}`
	if err := os.WriteFile(filepath.Join(filesDir, "evals", "smoke.json"), []byte(suiteJSON), 0o644); err != nil {
		t.Fatalf("write smoke.json: %v", err)
	}

	var mu sync.Mutex
	var doneEvents []core.ForgeJob
	var doneCkpts []string
	mw := NewMockWorker("Qwen/Qwen2.5-1.5B")

	svc, err := NewService(Options{
		Config: config.ForgeConfig{
			Enabled:         true,
			Provider:        "mock",
			BaseModel:       "Qwen/Qwen2.5-1.5B",
			MaxExamples:     100,
			MaxEpochs:       5,
			PromoteMinLevel: "lead",
		},
		DataDir:     filepath.Join(dir, "forge"),
		HubFilesDir: filesDir,
		Worker:      mw,
		OnJobDone: func(job core.ForgeJob, ckpt *core.ForgeCheckpoint) {
			mu.Lock()
			doneEvents = append(doneEvents, job)
			if ckpt != nil {
				doneCkpts = append(doneCkpts, ckpt.ID)
			} else {
				doneCkpts = append(doneCkpts, "")
			}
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

	// LR alias works and ValDatasetFile triggers eval loss + dual-curve plot.
	job, err := svc.SubmitTrain("lead", "Lead", SubmitTrainRequest{
		DatasetFile:    "datasets/train.jsonl",
		ValDatasetFile: "datasets/val.jsonl",
		LR:             5e-5,
		Epochs:         2,
	})
	if err != nil {
		t.Fatalf("SubmitTrain with lr alias + val_dataset_file: %v", err)
	}
	if job.LearningRate != 5e-5 || job.ValExamples != 1 || !job.MaskPrompt {
		t.Fatalf("unexpected job fields: %+v", job)
	}

	// Wait for v1 completion.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(doneEvents)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	if len(doneEvents) != 1 || doneEvents[0].Status != "completed" || doneCkpts[0] != "v1" {
		t.Fatalf("unexpected OnJobDone for v1: events=%+v ckpts=%+v", doneEvents, doneCkpts)
	}
	mu.Unlock()

	svg, err := svc.PlotSVG("v1-loss.svg")
	if err != nil || !strings.Contains(string(svg), ">eval<") || !strings.Contains(string(svg), "eval=") {
		t.Fatalf("expected dual-curve eval SVG plot, err=%v svg=%s", err, string(svg))
	}

	// ValSplit splits deterministically when no ValDatasetFile is given.
	job2, err := svc.SubmitTrain("lead", "Lead", SubmitTrainRequest{
		Name:        "v2",
		Parent:      "v1",
		DatasetFile: "datasets/train.jsonl",
		ValSplit:    0.2,
		Epochs:      2,
	})
	if err != nil {
		t.Fatalf("SubmitTrain with val_split: %v", err)
	}
	if job2.Examples != 5 || job2.ValExamples != 1 {
		t.Fatalf("expected 5/1 split on 6 examples, got %d/%d", job2.Examples, job2.ValExamples)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(doneEvents)
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Failing job also triggers OnJobDone with nil checkpoint.
	mw.FailTrain = errors.New("boom")
	if _, err := svc.SubmitTrain("lead", "Lead", SubmitTrainRequest{
		Name:        "v3",
		Parent:      "v1",
		DatasetFile: "datasets/train.jsonl",
		Epochs:      1,
	}); err != nil {
		t.Fatalf("SubmitTrain v3: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(doneEvents)
		mu.Unlock()
		if n >= 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	if doneEvents[2].Status != "failed" || doneCkpts[2] != "" {
		t.Fatalf("expected failed OnJobDone with nil ckpt, got %+v %q", doneEvents[2], doneCkpts[2])
	}
	mu.Unlock()

	// Bridge POST /api/forge/eval with suite_file.
	var evalFrame proto.Frame
	svc.HandleBridgeRequest(ctx, "", proto.Frame{
		ID:      1,
		Kind:    proto.FrameRequest,
		Method:  "POST",
		Path:    "/api/forge/eval",
		Headers: map[string]string{"X-Agent-ID": "qa", "X-Agent-Name": "QA"},
		Body:    []byte(`{"checkpoint":"v1","suite_file":"evals/smoke.json"}`),
	}, func(f proto.Frame) error {
		evalFrame = f
		return nil
	})
	if evalFrame.Status != 200 {
		t.Fatalf("expected 200 from /api/forge/eval, got %d: %s", evalFrame.Status, string(evalFrame.Body))
	}
	var evalRun core.ForgeEvalRun
	if err := json.Unmarshal(evalFrame.Body, &evalRun); err != nil {
		t.Fatalf("decode evalRun: %v", err)
	}
	if evalRun.Passed != 2 || evalRun.Graded != 3 || evalRun.Total != 4 || evalRun.Suite != "smoke" {
		t.Fatalf("unexpected evalRun: %+v", evalRun)
	}

	// Bridge POST /api/forge/evals records external metrics.
	var recFrame proto.Frame
	svc.HandleBridgeRequest(ctx, "", proto.Frame{
		ID:      2,
		Kind:    proto.FrameRequest,
		Method:  "POST",
		Path:    "/api/forge/evals",
		Headers: map[string]string{"X-Agent-ID": "qa", "X-Agent-Name": "QA"},
		Body:    []byte(`{"checkpoint":"v2","suite":"external","passed":4,"total":5,"notes":"manual check"}`),
	}, func(f proto.Frame) error {
		recFrame = f
		return nil
	})
	if recFrame.Status != 201 {
		t.Fatalf("expected 201 from POST /api/forge/evals, got %d: %s", recFrame.Status, string(recFrame.Body))
	}

	// Bridge GET /api/forge/evals?checkpoint=v1 and GET /api/forge/evals/{id}.
	var listFrame proto.Frame
	svc.HandleBridgeRequest(ctx, "", proto.Frame{
		ID:     3,
		Kind:   proto.FrameRequest,
		Method: "GET",
		Path:   "/api/forge/evals?checkpoint=v1",
	}, func(f proto.Frame) error {
		listFrame = f
		return nil
	})
	var listResp struct {
		Evals []core.ForgeEvalRun `json:"evals"`
	}
	if err := json.Unmarshal(listFrame.Body, &listResp); err != nil || len(listResp.Evals) != 1 {
		t.Fatalf("expected 1 eval for v1, err=%v body=%s", err, string(listFrame.Body))
	}

	var getFrame proto.Frame
	svc.HandleBridgeRequest(ctx, "", proto.Frame{
		ID:     4,
		Kind:   proto.FrameRequest,
		Method: "GET",
		Path:   "/api/forge/evals/" + evalRun.ID,
	}, func(f proto.Frame) error {
		getFrame = f
		return nil
	})
	if getFrame.Status != 200 || !strings.Contains(string(getFrame.Body), `"smoke"`) {
		t.Fatalf("expected 200 for GET eval by id, got %d: %s", getFrame.Status, string(getFrame.Body))
	}

	// Bridge GET /api/forge/status?refresh=1 returns evals_count and healthy status.
	var statusFrame proto.Frame
	svc.HandleBridgeRequest(ctx, "", proto.Frame{
		ID:     5,
		Kind:   proto.FrameRequest,
		Method: "GET",
		Path:   "/api/forge/status?refresh=1",
	}, func(f proto.Frame) error {
		statusFrame = f
		return nil
	})
	if statusFrame.Status != 200 || !strings.Contains(string(statusFrame.Body), `"evals_count":2`) || !strings.Contains(string(statusFrame.Body), `"worker_healthy":true`) {
		t.Fatalf("unexpected status?refresh=1 frame: %d %s", statusFrame.Status, string(statusFrame.Body))
	}

	// LatestEvalScore set on v1 and persisted across Restore.
	st := svc.State()
	foundV1 := false
	for _, c := range st.Checkpoints {
		if c.ID == "v1" && c.LatestEvalScore != nil && c.LatestEvalSuite == "smoke" {
			foundV1 = true
		}
	}
	if !foundV1 {
		t.Fatalf("expected v1 LatestEvalScore/Suite to be set: %+v", st.Checkpoints)
	}
	svc2, err := NewService(Options{Config: config.ForgeConfig{Enabled: true}})
	if err != nil {
		t.Fatalf("NewService2: %v", err)
	}
	svc2.Restore(&st)
	if len(svc2.State().Evals) != 2 {
		t.Fatalf("expected 2 evals restored, got %d", len(svc2.State().Evals))
	}
}

func TestParseEvalSuiteFormats(t *testing.T) {
	// JSONL format with shorthand "expected".
	jsonl := `{"prompt":"Hi","expected":"hello"}` + "\n" + `{"mode":"complete","prompt":"1+1=","expected_exact":"2"}` + "\n"
	_, cases, err := ParseEvalSuite([]byte(jsonl), 10)
	if err != nil || len(cases) != 2 {
		t.Fatalf("unexpected JSONL eval suite parse: err=%v cases=%+v", err, cases)
	}
	pass, _ := GradeEvalCase(cases[0], "Hello there!")
	if pass == nil || !*pass {
		t.Fatalf("expected case 0 to pass, got %v", pass)
	}
	ungraded, _ := GradeEvalCase(core.ForgeEvalCase{Mode: "chat", Prompt: "hi"}, "anything")
	if ungraded != nil {
		t.Fatalf("expected ungraded case to return nil verdict, got %v", ungraded)
	}
}

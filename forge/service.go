package forge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/proto"
)

const (
	maxJobsHistory = 100
	defaultEpochs  = 3
	defaultLR      = 2e-4
	defaultLoraR   = 16
)

var (
	safeCkptRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,31}$`)
	safePlotRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,47}\.svg$`)
)

// SubmitTrainRequest describes a fine-tuning submission from an agent or admin.
type SubmitTrainRequest struct {
	Name         string            `json:"name"`
	Parent       string            `json:"parent"`
	DatasetFile  string            `json:"dataset_file"`
	Examples     []json.RawMessage `json:"examples"`
	Epochs       int               `json:"epochs"`
	LearningRate float64           `json:"learning_rate"`
	LoraR        int               `json:"lora_r"`
	MaxSeqLen    int               `json:"max_seq_len"`
	Notes        string            `json:"notes"`
}

// Options configures a Forge Service.
type Options struct {
	Config         config.ForgeConfig
	DataDir        string
	HubFilesDir    string
	Worker         Worker
	ChargeTreasury func(actorID core.AgentID, actorName string, amountUSD float64, note string) error
	RefundTreasury func(actorID core.AgentID, actorName string, amountUSD float64, note string)
	CanPromote     func(actorID core.AgentID) (bool, string)
	OnEvent        func(actorID core.AgentID, actorName, summary string, data map[string]any)
	OnPromoted     func(checkpointID, actorName, reason string)
	OnChanged      func()
}

type queuedJob struct {
	jobID     string
	actorID   core.AgentID
	actorName string
	notes     string
	req       TrainRequest
	costUSD   float64
}

// Service owns checkpoint lineage, FIFO training jobs, plot SVGs, and Worker dispatch.
type Service struct {
	opts     Options
	plotsDir string
	queue    chan queuedJob

	mu               sync.Mutex
	activeCheckpoint string
	checkpoints      map[string]core.ForgeCheckpoint
	jobs             []core.ForgeJob
	nextJobNum       int
	nextCkptNum      int
	workerHealthy    bool
	workerInfo       string

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewService constructs a Forge Service ready for Start(ctx).
func NewService(opts Options) (*Service, error) {
	if opts.Worker == nil {
		opts.Worker = NewMockWorker(opts.Config.BaseModel)
	}
	if opts.Config.BaseModel == "" {
		opts.Config.BaseModel = "Qwen/Qwen2.5-1.5B"
	}
	if opts.Config.MaxExamples <= 0 {
		opts.Config.MaxExamples = 5000
	}
	if opts.Config.MaxEpochs <= 0 {
		opts.Config.MaxEpochs = 10
	}
	plotsDir := ""
	if opts.DataDir != "" {
		plotsDir = filepath.Join(opts.DataDir, "plots")
		if err := os.MkdirAll(plotsDir, 0o755); err != nil {
			return nil, fmt.Errorf("mkdir forge plots dir: %w", err)
		}
	}
	s := &Service{
		opts:             opts,
		plotsDir:         plotsDir,
		queue:            make(chan queuedJob, 64),
		activeCheckpoint: "base",
		checkpoints: map[string]core.ForgeCheckpoint{
			"base": {
				ID:        "base",
				CreatedBy: "system",
				CreatedAt: time.Now().UTC(),
				Notes:     "Unmodified base model: " + opts.Config.BaseModel,
			},
		},
		nextJobNum:  1,
		nextCkptNum: 1,
	}
	return s, nil
}

// Start launches the background FIFO training worker and initial health probe.
func (s *Service) Start(parentCtx context.Context) {
	s.mu.Lock()
	if s.cancel != nil {
		s.mu.Unlock()
		return
	}
	s.ctx, s.cancel = context.WithCancel(parentCtx)
	ctx := s.ctx
	s.mu.Unlock()

	s.probeHealth(ctx)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.workerLoop(ctx)
	}()
}

// Stop stops the background worker loop and waits for exit.
func (s *Service) Stop() {
	s.mu.Lock()
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
}

func (s *Service) probeHealth(ctx context.Context) {
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	hi, err := s.opts.Worker.Health(pctx)
	s.mu.Lock()
	s.workerHealthy = err == nil && hi.OK
	if err != nil {
		s.workerInfo = err.Error()
	} else {
		s.workerInfo = hi.Info
	}
	s.mu.Unlock()
}

// Restore loads persisted checkpoints, active deployment, and jobs.
func (s *Service) Restore(saved *core.ForgeState) {
	if saved == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(saved.Checkpoints) > 0 {
		for _, c := range saved.Checkpoints {
			if c.ID != "" {
				s.checkpoints[c.ID] = c
				if strings.HasPrefix(c.ID, "v") {
					var n int
					if _, err := fmt.Sscanf(c.ID, "v%d", &n); err == nil && n >= s.nextCkptNum {
						s.nextCkptNum = n + 1
					}
				}
			}
		}
	}
	if saved.ActiveCheckpoint != "" {
		if _, ok := s.checkpoints[saved.ActiveCheckpoint]; ok {
			s.activeCheckpoint = saved.ActiveCheckpoint
		}
	}
	if len(saved.Jobs) > 0 {
		s.jobs = append([]core.ForgeJob(nil), saved.Jobs...)
		for i := range s.jobs {
			// Any job interrupted mid-flight by shutdown is marked failed on restore.
			if s.jobs[i].Status == "queued" || s.jobs[i].Status == "running" {
				s.jobs[i].Status = "failed"
				s.jobs[i].Error = "interrupted by restart"
			}
			var n int
			if _, err := fmt.Sscanf(s.jobs[i].ID, "job-%d", &n); err == nil && n >= s.nextJobNum {
				s.nextJobNum = n + 1
			}
		}
	}
}

// State returns an immutable snapshot of Forge state.
func (s *Service) State() core.ForgeState {
	s.mu.Lock()
	defer s.mu.Unlock()

	ckpts := make([]core.ForgeCheckpoint, 0, len(s.checkpoints))
	for _, c := range s.checkpoints {
		cp := c
		if len(c.LossHistory) > 0 {
			cp.LossHistory = append([]float64(nil), c.LossHistory...)
		}
		ckpts = append(ckpts, cp)
	}
	sort.Slice(ckpts, func(i, j int) bool {
		if ckpts[i].ID == "base" {
			return true
		}
		if ckpts[j].ID == "base" {
			return false
		}
		return ckpts[i].CreatedAt.Before(ckpts[j].CreatedAt)
	})

	jobs := make([]core.ForgeJob, len(s.jobs))
	copy(jobs, s.jobs)

	provider := strings.ToLower(strings.TrimSpace(s.opts.Config.Provider))
	if provider == "" {
		switch {
		case strings.TrimSpace(s.opts.Config.RunPodEndpointID) != "":
			provider = "runpod"
		case strings.TrimSpace(s.opts.Config.BaseURL) != "":
			provider = "remote"
		default:
			provider = "mock"
		}
	}
	return core.ForgeState{
		Enabled:          s.opts.Config.Enabled,
		Provider:         provider,
		BaseModel:        s.opts.Config.BaseModel,
		ActiveCheckpoint: s.activeCheckpoint,
		TrainCostUSD:     s.opts.Config.TrainCostUSD,
		PromoteMinLevel:  s.opts.Config.PromoteMinLevel,
		MachineSlot:      s.opts.Config.MachineSlot,
		WorkerHealthy:    s.workerHealthy,
		WorkerInfo:       s.workerInfo,
		Checkpoints:      ckpts,
		Jobs:             jobs,
	}
}

// SubmitTrain validates the dataset, charges the treasury if enabled, and enqueues a LoRA job.
func (s *Service) SubmitTrain(actorID core.AgentID, actorName string, req SubmitTrainRequest) (core.ForgeJob, error) {
	if actorName == "" {
		actorName = string(actorID)
	}
	if actorName == "" {
		actorName = "anonymous"
	}

	parent := strings.TrimSpace(req.Parent)
	if parent == "" {
		parent = "base"
	}
	epochs := req.Epochs
	if epochs <= 0 {
		epochs = defaultEpochs
	}
	epochs = min(epochs, s.opts.Config.MaxEpochs)
	lr := req.LearningRate
	if lr <= 0 {
		lr = defaultLR
	}
	lr = max(1e-6, min(5e-3, lr))
	loraR := req.LoraR
	if loraR <= 0 {
		loraR = defaultLoraR
	}
	loraR = max(4, min(64, loraR))

	var examples []TrainingExample
	var datasetRef string
	switch {
	case strings.TrimSpace(req.DatasetFile) != "":
		clean, ok := ValidDatasetPath(req.DatasetFile)
		if !ok {
			return core.ForgeJob{}, fmt.Errorf("invalid dataset_file path %q", req.DatasetFile)
		}
		if s.opts.HubFilesDir == "" {
			return core.ForgeJob{}, fmt.Errorf("hub files directory is unavailable")
		}
		raw, err := os.ReadFile(filepath.Join(s.opts.HubFilesDir, filepath.FromSlash(clean)))
		if err != nil {
			return core.ForgeJob{}, fmt.Errorf("read dataset_file %q: %w", clean, err)
		}
		examples, err = ParseJSONL(raw, s.opts.Config.MaxExamples)
		if err != nil {
			return core.ForgeJob{}, fmt.Errorf("invalid dataset %q: %w", clean, err)
		}
		datasetRef = clean
	case len(req.Examples) > 0:
		var err error
		examples, err = ParseInlineExamples(req.Examples, s.opts.Config.MaxExamples)
		if err != nil {
			return core.ForgeJob{}, fmt.Errorf("invalid inline examples: %w", err)
		}
		datasetRef = "inline"
	default:
		return core.ForgeJob{}, fmt.Errorf("either dataset_file or examples is required")
	}

	s.mu.Lock()
	if _, ok := s.checkpoints[parent]; !ok {
		s.mu.Unlock()
		return core.ForgeJob{}, fmt.Errorf("parent checkpoint %q does not exist", parent)
	}
	ckptID := strings.ToLower(strings.TrimSpace(req.Name))
	if ckptID == "" {
		ckptID = fmt.Sprintf("v%d", s.nextCkptNum)
		s.nextCkptNum++
	} else {
		if ckptID == "base" || ckptID == "active" || !safeCkptRe.MatchString(ckptID) {
			s.mu.Unlock()
			return core.ForgeJob{}, fmt.Errorf("invalid checkpoint name %q", req.Name)
		}
		if _, exists := s.checkpoints[ckptID]; exists {
			s.mu.Unlock()
			return core.ForgeJob{}, fmt.Errorf("checkpoint %q already exists", ckptID)
		}
	}
	jobID := fmt.Sprintf("job-%d", s.nextJobNum)
	s.nextJobNum++
	costUSD := s.opts.Config.TrainCostUSD
	s.mu.Unlock()

	if costUSD > 0 && s.opts.ChargeTreasury != nil {
		note := fmt.Sprintf("forge train %s (%d examples, %d ep)", ckptID, len(examples), epochs)
		if err := s.opts.ChargeTreasury(actorID, actorName, costUSD, note); err != nil {
			return core.ForgeJob{}, err
		}
	}

	job := core.ForgeJob{
		ID:           jobID,
		CheckpointID: ckptID,
		Parent:       parent,
		DatasetFile:  datasetRef,
		Examples:     len(examples),
		RequestedBy:  actorName,
		Status:       "queued",
		Epochs:       epochs,
		LearningRate: lr,
		LoraR:        loraR,
		CostUSD:      costUSD,
		CreatedAt:    time.Now().UTC(),
	}

	s.mu.Lock()
	s.jobs = append(s.jobs, job)
	if len(s.jobs) > maxJobsHistory {
		s.jobs = append([]core.ForgeJob(nil), s.jobs[len(s.jobs)-maxJobsHistory:]...)
	}
	s.mu.Unlock()

	item := queuedJob{
		jobID:     jobID,
		actorID:   actorID,
		actorName: actorName,
		notes:     strings.TrimSpace(req.Notes),
		costUSD:   costUSD,
		req: TrainRequest{
			CheckpointID: ckptID,
			Parent:       parent,
			Examples:     examples,
			Epochs:       epochs,
			LearningRate: lr,
			LoraR:        loraR,
			MaxSeqLen:    req.MaxSeqLen,
		},
	}

	select {
	case s.queue <- item:
	default:
		s.markJobFailed(jobID, "training queue is full")
		if costUSD > 0 && s.opts.RefundTreasury != nil {
			s.opts.RefundTreasury(actorID, actorName, costUSD, "refund: forge queue full")
		}
		return core.ForgeJob{}, fmt.Errorf("training queue is full")
	}

	if s.opts.OnEvent != nil {
		s.opts.OnEvent(actorID, actorName, fmt.Sprintf("%s queued forge train %s (parent=%s, dataset=%s, %d examples, cost=$%.4f)", actorName, ckptID, parent, datasetRef, len(examples), costUSD), map[string]any{
			"action": "train_queued", "job_id": jobID, "checkpoint": ckptID, "parent": parent, "dataset_file": datasetRef, "examples": len(examples), "cost_usd": costUSD,
		})
	}
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}
	return job, nil
}

func (s *Service) workerLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case item := <-s.queue:
			s.runJob(ctx, item)
		}
	}
}

func (s *Service) runJob(ctx context.Context, item queuedJob) {
	started := time.Now().UTC()
	s.mu.Lock()
	for i := range s.jobs {
		if s.jobs[i].ID == item.jobID {
			s.jobs[i].Status = "running"
			s.jobs[i].StartedAt = started
			break
		}
	}
	s.mu.Unlock()
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}

	res, err := s.opts.Worker.Train(ctx, item.req)
	finished := time.Now().UTC()
	if err != nil {
		s.markJobFailed(item.jobID, err.Error())
		if item.costUSD > 0 && s.opts.RefundTreasury != nil {
			s.opts.RefundTreasury(item.actorID, item.actorName, item.costUSD, fmt.Sprintf("refund: %s failed", item.req.CheckpointID))
		}
		if s.opts.OnEvent != nil {
			s.opts.OnEvent(item.actorID, item.actorName, fmt.Sprintf("forge train %s FAILED: %v", item.req.CheckpointID, err), map[string]any{
				"action": "train_failed", "job_id": item.jobID, "checkpoint": item.req.CheckpointID, "error": err.Error(),
			})
		}
		if s.opts.OnChanged != nil {
			s.opts.OnChanged()
		}
		return
	}

	plotURL := ""
	if s.plotsDir != "" && len(res.LossHistory) > 0 {
		plotName := item.req.CheckpointID + "-loss.svg"
		svg := RenderLossSVG(item.req.CheckpointID, res.LossHistory)
		if werr := os.WriteFile(filepath.Join(s.plotsDir, plotName), svg, 0o644); werr == nil {
			plotURL = "/api/forge/plots/" + plotName
		}
	}

	dur := res.DurationSec
	if dur <= 0 {
		dur = finished.Sub(started).Seconds()
	}

	s.mu.Lock()
	var datasetFile string
	for i := range s.jobs {
		if s.jobs[i].ID == item.jobID {
			s.jobs[i].Status = "completed"
			s.jobs[i].FinishedAt = finished
			s.jobs[i].DurationSec = dur
			s.jobs[i].FinalLoss = res.FinalLoss
			datasetFile = s.jobs[i].DatasetFile
			break
		}
	}
	ckpt := core.ForgeCheckpoint{
		ID:           item.req.CheckpointID,
		Parent:       item.req.Parent,
		DatasetFile:  datasetFile,
		Examples:     len(item.req.Examples),
		CreatedBy:    item.actorName,
		CreatedAt:    finished,
		FinalLoss:    res.FinalLoss,
		LossHistory:  res.LossHistory,
		Epochs:       item.req.Epochs,
		LearningRate: item.req.LearningRate,
		LoraR:        item.req.LoraR,
		Notes:        item.notes,
		PlotURL:      plotURL,
	}
	s.checkpoints[ckpt.ID] = ckpt
	s.workerHealthy = true
	s.mu.Unlock()

	if s.opts.OnEvent != nil {
		s.opts.OnEvent(item.actorID, item.actorName, fmt.Sprintf("forge checkpoint %s ready (parent=%s, final_loss=%.4f, %.1fs)", ckpt.ID, ckpt.Parent, ckpt.FinalLoss, dur), map[string]any{
			"action": "train_completed", "job_id": item.jobID, "checkpoint": ckpt.ID, "parent": ckpt.Parent, "final_loss": ckpt.FinalLoss, "plot_url": plotURL,
		})
	}
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}
}

func (s *Service) markJobFailed(jobID, msg string) {
	now := time.Now().UTC()
	s.mu.Lock()
	for i := range s.jobs {
		if s.jobs[i].ID == jobID {
			s.jobs[i].Status = "failed"
			s.jobs[i].Error = msg
			s.jobs[i].FinishedAt = now
			if !s.jobs[i].StartedAt.IsZero() {
				s.jobs[i].DurationSec = now.Sub(s.jobs[i].StartedAt).Seconds()
			}
			break
		}
	}
	s.mu.Unlock()
}

// Promote switches the live production checkpoint served as "active".
func (s *Service) Promote(actorID core.AgentID, actorName string, isAdmin bool, checkpointID, reason string) (core.ForgeState, error) {
	if !isAdmin && s.opts.CanPromote != nil {
		if ok, why := s.opts.CanPromote(actorID); !ok {
			return core.ForgeState{}, fmt.Errorf("permission denied: %s", why)
		}
	}
	ckptID := strings.ToLower(strings.TrimSpace(checkpointID))
	if ckptID == "" {
		return core.ForgeState{}, fmt.Errorf("checkpoint is required")
	}

	s.mu.Lock()
	if _, ok := s.checkpoints[ckptID]; !ok {
		s.mu.Unlock()
		return core.ForgeState{}, fmt.Errorf("checkpoint %q not found", ckptID)
	}
	prev := s.activeCheckpoint
	s.activeCheckpoint = ckptID
	s.mu.Unlock()

	if actorName == "" {
		actorName = string(actorID)
	}
	reason = strings.TrimSpace(reason)
	if s.opts.OnEvent != nil {
		summary := fmt.Sprintf("%s promoted checkpoint %s → %s", actorName, prev, ckptID)
		if reason != "" {
			summary += " — " + reason
		}
		s.opts.OnEvent(actorID, actorName, summary, map[string]any{
			"action": "checkpoint_promoted", "previous": prev, "checkpoint": ckptID, "reason": reason,
		})
	}
	if s.opts.OnPromoted != nil {
		s.opts.OnPromoted(ckptID, actorName, reason)
	}
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}
	return s.State(), nil
}

func (s *Service) resolveCheckpoint(raw string) (string, error) {
	ckpt := strings.ToLower(strings.TrimSpace(raw))
	s.mu.Lock()
	defer s.mu.Unlock()
	if ckpt == "" || ckpt == "active" {
		ckpt = s.activeCheckpoint
	}
	if _, ok := s.checkpoints[ckpt]; !ok {
		return "", fmt.Errorf("checkpoint %q not found", ckpt)
	}
	return ckpt, nil
}

// Chat runs chat inference against a specific checkpoint (or "active").
func (s *Service) Chat(ctx context.Context, checkpoint string, messages []core.ForgeChatMessage, temp *float64, maxTokens int) (core.ForgeChatResponse, error) {
	ckpt, err := s.resolveCheckpoint(checkpoint)
	if err != nil {
		return core.ForgeChatResponse{}, err
	}
	if len(messages) == 0 {
		return core.ForgeChatResponse{}, fmt.Errorf("messages must not be empty")
	}
	return s.opts.Worker.Chat(ctx, ckpt, messages, temp, maxTokens)
}

// Complete runs raw text completion against a specific checkpoint (or "active").
func (s *Service) Complete(ctx context.Context, checkpoint, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	ckpt, err := s.resolveCheckpoint(checkpoint)
	if err != nil {
		return core.ForgeCompleteResponse{}, err
	}
	return s.opts.Worker.Complete(ctx, ckpt, prompt, temp, maxTokens)
}

// PlotSVG returns a generated loss-curve SVG by filename.
func (s *Service) PlotSVG(name string) ([]byte, error) {
	base := strings.ToLower(strings.TrimSpace(name))
	if !safePlotRe.MatchString(base) || strings.Contains(base, "..") || s.plotsDir == "" {
		return nil, fmt.Errorf("invalid plot name %q", name)
	}
	return os.ReadFile(filepath.Join(s.plotsDir, base))
}

// HandleBridgeRequest serves /api/forge/* HTTP requests proxied from Hub via wmsg-bridge.
func (s *Service) HandleBridgeRequest(ctx context.Context, _ core.AgentID, req proto.Frame, send func(proto.Frame) error) {
	sendJSON := func(status int, payload any) {
		raw, _ := json.Marshal(payload)
		_ = send(proto.Frame{
			ID:      req.ID,
			Kind:    proto.FrameResponse,
			Status:  status,
			Headers: map[string]string{"Content-Type": "application/json"},
			Body:    raw,
		})
	}
	sendErr := func(status int, msg string) {
		sendJSON(status, map[string]string{"error": msg})
	}

	path := req.Path
	if idx := strings.IndexByte(path, '?'); idx >= 0 {
		path = path[:idx]
	}
	actorID := core.AgentID(strings.TrimSpace(req.Headers["X-Agent-ID"]))
	actorName := strings.TrimSpace(req.Headers["X-Agent-Name"])
	if actorName == "" {
		actorName = string(actorID)
	}

	switch {
	case req.Method == http.MethodGet && path == "/api/forge/status":
		st := s.State()
		sendJSON(http.StatusOK, map[string]any{
			"enabled":           st.Enabled,
			"provider":          st.Provider,
			"base_model":        st.BaseModel,
			"active_checkpoint": st.ActiveCheckpoint,
			"train_cost_usd":    st.TrainCostUSD,
			"promote_min_level": st.PromoteMinLevel,
			"machine_slot":      st.MachineSlot,
			"worker_healthy":    st.WorkerHealthy,
			"worker_info":       st.WorkerInfo,
			"checkpoints_count": len(st.Checkpoints),
			"jobs_count":        len(st.Jobs),
		})

	case req.Method == http.MethodGet && path == "/api/forge/checkpoints":
		sendJSON(http.StatusOK, map[string]any{"checkpoints": s.State().Checkpoints, "active_checkpoint": s.State().ActiveCheckpoint})

	case req.Method == http.MethodGet && path == "/api/forge/jobs":
		sendJSON(http.StatusOK, map[string]any{"jobs": s.State().Jobs})

	case req.Method == http.MethodGet && strings.HasPrefix(path, "/api/forge/jobs/"):
		id := strings.TrimPrefix(path, "/api/forge/jobs/")
		for _, j := range s.State().Jobs {
			if j.ID == id {
				sendJSON(http.StatusOK, j)
				return
			}
		}
		sendErr(http.StatusNotFound, "job not found")

	case req.Method == http.MethodGet && strings.HasPrefix(path, "/api/forge/plots/"):
		name := strings.TrimPrefix(path, "/api/forge/plots/")
		svg, err := s.PlotSVG(name)
		if err != nil {
			sendErr(http.StatusNotFound, "plot not found")
			return
		}
		quoted, _ := json.Marshal(string(svg))
		_ = send(proto.Frame{
			ID:     req.ID,
			Kind:   proto.FrameResponse,
			Status: http.StatusOK,
			Headers: map[string]string{
				"Content-Type":            "image/svg+xml",
				"X-Content-Type-Options":  "nosniff",
				"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; sandbox",
				"X-Raw-Body":              "1",
			},
			Body: quoted,
		})

	case req.Method == http.MethodPost && path == "/api/forge/train":
		var body SubmitTrainRequest
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		job, err := s.SubmitTrain(actorID, actorName, body)
		if err != nil {
			sendErr(http.StatusBadRequest, err.Error())
			return
		}
		sendJSON(http.StatusAccepted, job)

	case req.Method == http.MethodPost && path == "/api/forge/promote":
		var body struct {
			Checkpoint string `json:"checkpoint"`
			Reason     string `json:"reason"`
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		st, err := s.Promote(actorID, actorName, false, body.Checkpoint, body.Reason)
		if err != nil {
			code := http.StatusBadRequest
			if strings.Contains(err.Error(), "permission denied") {
				code = http.StatusForbidden
			}
			sendErr(code, err.Error())
			return
		}
		sendJSON(http.StatusOK, map[string]any{"ok": true, "active_checkpoint": st.ActiveCheckpoint})

	case req.Method == http.MethodPost && path == "/api/forge/chat":
		var body struct {
			Checkpoint  string                  `json:"checkpoint"`
			Messages    []core.ForgeChatMessage `json:"messages"`
			Temperature *float64                `json:"temperature"`
			MaxTokens   int                     `json:"max_tokens"`
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		res, err := s.Chat(ctx, body.Checkpoint, body.Messages, body.Temperature, body.MaxTokens)
		if err != nil {
			sendErr(http.StatusBadRequest, err.Error())
			return
		}
		sendJSON(http.StatusOK, res)

	case req.Method == http.MethodPost && path == "/api/forge/complete":
		var body struct {
			Checkpoint  string   `json:"checkpoint"`
			Prompt      string   `json:"prompt"`
			Temperature *float64 `json:"temperature"`
			MaxTokens   int      `json:"max_tokens"`
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		res, err := s.Complete(ctx, body.Checkpoint, body.Prompt, body.Temperature, body.MaxTokens)
		if err != nil {
			sendErr(http.StatusBadRequest, err.Error())
			return
		}
		sendJSON(http.StatusOK, res)

	default:
		sendErr(http.StatusNotFound, "unknown forge endpoint")
	}
}

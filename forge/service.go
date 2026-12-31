package forge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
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
	maxJobsHistory  = 100
	maxEvalsHistory = 30
	defaultEpochs   = 3
	defaultLR       = 2e-4
	defaultLoraR    = 16
)

var (
	safeCkptRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,31}$`)
	safePlotRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,47}\.svg$`)
)

// SubmitTrainRequest describes a fine-tuning submission from an agent or admin.
type SubmitTrainRequest struct {
	Name           string            `json:"name"`
	Parent         string            `json:"parent"`
	DatasetFile    string            `json:"dataset_file"`
	ValDatasetFile string            `json:"val_dataset_file"`
	ValSplit       float64           `json:"val_split"`
	Examples       []json.RawMessage `json:"examples"`
	Epochs         int               `json:"epochs"`
	LearningRate   float64           `json:"learning_rate"`
	LR             float64           `json:"lr"`
	LoraR          int               `json:"lora_r"`
	MaxSeqLen      int               `json:"max_seq_len"`
	MaskPrompt     *bool             `json:"mask_prompt"`
	Notes          string            `json:"notes"`
}

// SubmitEvalRequest describes a batched evaluation run executed against a checkpoint.
type SubmitEvalRequest struct {
	Checkpoint  string            `json:"checkpoint"`
	Suite       string            `json:"suite"`
	SuiteFile   string            `json:"suite_file"`
	Cases       []json.RawMessage `json:"cases"`
	Temperature *float64          `json:"temperature"`
	MaxTokens   int               `json:"max_tokens"`
	Notes       string            `json:"notes"`
}

// RecordEvalRequest records externally computed evaluation metrics for a checkpoint.
type RecordEvalRequest struct {
	Checkpoint string             `json:"checkpoint"`
	Suite      string             `json:"suite"`
	Passed     int                `json:"passed"`
	Graded     int                `json:"graded"`
	Total      int                `json:"total"`
	Score      *float64           `json:"score"`
	Metrics    map[string]float64 `json:"metrics"`
	Notes      string             `json:"notes"`
}

// Options configures a Forge Service.
type Options struct {
	Config         config.ForgeConfig
	DataDir        string
	HubFilesDir    string
	Worker         Worker
	PeriodicHealth bool
	ChargeTreasury func(actorID core.AgentID, actorName string, amountUSD float64, note string) error
	RefundTreasury func(actorID core.AgentID, actorName string, amountUSD float64, note string)
	CanPromote     func(actorID core.AgentID) (bool, string)
	OnEvent        func(actorID core.AgentID, actorName, summary string, data map[string]any)
	OnJobDone      func(job core.ForgeJob, ckpt *core.ForgeCheckpoint)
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
	evals            []core.ForgeEvalRun
	nextJobNum       int
	nextCkptNum      int
	nextEvalNum      int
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
		nextEvalNum: 1,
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

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.probeHealth(ctx, 35*time.Second)
		if !s.opts.PeriodicHealth {
			return
		}
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.probeHealth(ctx, 10*time.Second)
			}
		}
	}()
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

func (s *Service) probeHealth(ctx context.Context, timeout time.Duration) {
	if timeout <= 0 {
		timeout = 35 * time.Second
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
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

// RefreshHealth performs an on-demand worker health probe and returns the updated state.
func (s *Service) RefreshHealth(ctx context.Context) core.ForgeState {
	s.probeHealth(ctx, 35*time.Second)
	return s.State()
}

func (s *Service) recordWorkerOK() {
	s.mu.Lock()
	if !s.workerHealthy {
		s.workerInfo = "healthy"
	}
	s.workerHealthy = true
	s.mu.Unlock()
}

func (s *Service) recordWorkerErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	s.workerHealthy = false
	s.workerInfo = err.Error()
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
	if len(saved.Evals) > 0 {
		s.evals = append([]core.ForgeEvalRun(nil), saved.Evals...)
		for i := range s.evals {
			var n int
			if _, err := fmt.Sscanf(s.evals[i].ID, "eval-%d", &n); err == nil && n >= s.nextEvalNum {
				s.nextEvalNum = n + 1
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
		if len(c.EvalLossHistory) > 0 {
			cp.EvalLossHistory = append([]float64(nil), c.EvalLossHistory...)
		}
		if c.LatestEvalScore != nil {
			sc := *c.LatestEvalScore
			cp.LatestEvalScore = &sc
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

	evals := make([]core.ForgeEvalRun, len(s.evals))
	for i, ev := range s.evals {
		cp := ev
		if len(ev.Metrics) > 0 {
			cp.Metrics = make(map[string]float64, len(ev.Metrics))
			for k, v := range ev.Metrics {
				cp.Metrics[k] = v
			}
		}
		if len(ev.Results) > 0 {
			cp.Results = append([]core.ForgeEvalCaseResult(nil), ev.Results...)
			for j := range cp.Results {
				if ev.Results[j].Passed != nil {
					p := *ev.Results[j].Passed
					cp.Results[j].Passed = &p
				}
			}
		}
		evals[i] = cp
	}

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
		Evals:            evals,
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
		lr = req.LR
	}
	if lr <= 0 {
		lr = defaultLR
	}
	lr = max(1e-6, min(5e-3, lr))
	loraR := req.LoraR
	if loraR <= 0 {
		loraR = defaultLoraR
	}
	loraR = max(4, min(64, loraR))
	maskPrompt := true
	if req.MaskPrompt != nil {
		maskPrompt = *req.MaskPrompt
	}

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

	var valExamples []TrainingExample
	var valRef string
	if strings.TrimSpace(req.ValDatasetFile) != "" {
		cleanVal, ok := ValidDatasetPath(req.ValDatasetFile)
		if !ok {
			return core.ForgeJob{}, fmt.Errorf("invalid val_dataset_file path %q", req.ValDatasetFile)
		}
		if s.opts.HubFilesDir == "" {
			return core.ForgeJob{}, fmt.Errorf("hub files directory is unavailable")
		}
		raw, err := os.ReadFile(filepath.Join(s.opts.HubFilesDir, filepath.FromSlash(cleanVal)))
		if err != nil {
			return core.ForgeJob{}, fmt.Errorf("read val_dataset_file %q: %w", cleanVal, err)
		}
		valExamples, err = ParseValJSONL(raw, s.opts.Config.MaxExamples)
		if err != nil {
			return core.ForgeJob{}, fmt.Errorf("invalid val dataset %q: %w", cleanVal, err)
		}
		valRef = cleanVal
	} else if req.ValSplit > 0 {
		examples, valExamples = SplitTrainVal(examples, req.ValSplit)
		if len(valExamples) > 0 {
			valRef = fmt.Sprintf("split:%.2f", min(0.5, req.ValSplit))
		}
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
		ID:             jobID,
		CheckpointID:   ckptID,
		Parent:         parent,
		DatasetFile:    datasetRef,
		ValDatasetFile: valRef,
		Examples:       len(examples),
		ValExamples:    len(valExamples),
		MaskPrompt:     maskPrompt,
		RequestedBy:    actorName,
		Status:         "queued",
		Epochs:         epochs,
		LearningRate:   lr,
		LoraR:          loraR,
		CostUSD:        costUSD,
		CreatedAt:      time.Now().UTC(),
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
			ValExamples:  valExamples,
			Epochs:       epochs,
			LearningRate: lr,
			LoraR:        loraR,
			MaxSeqLen:    req.MaxSeqLen,
			MaskPrompt:   &maskPrompt,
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
		failedJob := s.markJobFailed(item.jobID, err.Error())
		s.recordWorkerErr(err)
		if item.costUSD > 0 && s.opts.RefundTreasury != nil {
			s.opts.RefundTreasury(item.actorID, item.actorName, item.costUSD, fmt.Sprintf("refund: %s failed", item.req.CheckpointID))
		}
		if s.opts.OnEvent != nil {
			s.opts.OnEvent(item.actorID, item.actorName, fmt.Sprintf("forge train %s FAILED: %v", item.req.CheckpointID, err), map[string]any{
				"action": "train_failed", "job_id": item.jobID, "checkpoint": item.req.CheckpointID, "error": err.Error(),
			})
		}
		if s.opts.OnJobDone != nil {
			s.opts.OnJobDone(failedJob, nil)
		}
		if s.opts.OnChanged != nil {
			s.opts.OnChanged()
		}
		return
	}

	plotURL := ""
	if s.plotsDir != "" && (len(res.LossHistory) > 0 || len(res.EvalLossHistory) > 0) {
		plotName := item.req.CheckpointID + "-loss.svg"
		svg := RenderLossSVGWithEval(item.req.CheckpointID, res.LossHistory, res.EvalLossHistory)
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
	var jobCopy core.ForgeJob
	for i := range s.jobs {
		if s.jobs[i].ID == item.jobID {
			s.jobs[i].Status = "completed"
			s.jobs[i].FinishedAt = finished
			s.jobs[i].DurationSec = dur
			s.jobs[i].FinalLoss = res.FinalLoss
			s.jobs[i].EvalLoss = res.EvalLoss
			datasetFile = s.jobs[i].DatasetFile
			jobCopy = s.jobs[i]
			break
		}
	}
	ckpt := core.ForgeCheckpoint{
		ID:              item.req.CheckpointID,
		Parent:          item.req.Parent,
		DatasetFile:     datasetFile,
		Examples:        len(item.req.Examples),
		CreatedBy:       item.actorName,
		CreatedAt:       finished,
		FinalLoss:       res.FinalLoss,
		LossHistory:     res.LossHistory,
		EvalLoss:        res.EvalLoss,
		EvalLossHistory: res.EvalLossHistory,
		Epochs:          item.req.Epochs,
		LearningRate:    item.req.LearningRate,
		LoraR:           item.req.LoraR,
		Notes:           item.notes,
		PlotURL:         plotURL,
	}
	s.checkpoints[ckpt.ID] = ckpt
	if !s.workerHealthy {
		s.workerInfo = "healthy"
	}
	s.workerHealthy = true
	ckptCopy := ckpt
	s.mu.Unlock()

	if s.opts.OnEvent != nil {
		evData := map[string]any{
			"action": "train_completed", "job_id": item.jobID, "checkpoint": ckpt.ID, "parent": ckpt.Parent, "final_loss": ckpt.FinalLoss, "plot_url": plotURL,
		}
		if ckpt.EvalLoss > 0 {
			evData["eval_loss"] = ckpt.EvalLoss
		}
		summary := fmt.Sprintf("forge checkpoint %s ready (parent=%s, final_loss=%.4f, %.1fs)", ckpt.ID, ckpt.Parent, ckpt.FinalLoss, dur)
		if ckpt.EvalLoss > 0 {
			summary = fmt.Sprintf("forge checkpoint %s ready (parent=%s, final_loss=%.4f, eval_loss=%.4f, %.1fs)", ckpt.ID, ckpt.Parent, ckpt.FinalLoss, ckpt.EvalLoss, dur)
		}
		s.opts.OnEvent(item.actorID, item.actorName, summary, evData)
	}
	if s.opts.OnJobDone != nil {
		s.opts.OnJobDone(jobCopy, &ckptCopy)
	}
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}
}

func (s *Service) markJobFailed(jobID, msg string) core.ForgeJob {
	now := time.Now().UTC()
	var cp core.ForgeJob
	s.mu.Lock()
	for i := range s.jobs {
		if s.jobs[i].ID == jobID {
			s.jobs[i].Status = "failed"
			s.jobs[i].Error = msg
			s.jobs[i].FinishedAt = now
			if !s.jobs[i].StartedAt.IsZero() {
				s.jobs[i].DurationSec = now.Sub(s.jobs[i].StartedAt).Seconds()
			}
			cp = s.jobs[i]
			break
		}
	}
	s.mu.Unlock()
	return cp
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
	res, err := s.opts.Worker.Chat(ctx, ckpt, messages, temp, maxTokens)
	if err != nil {
		s.recordWorkerErr(err)
		return core.ForgeChatResponse{}, err
	}
	s.recordWorkerOK()
	return res, nil
}

// Complete runs raw text completion against a specific checkpoint (or "active").
func (s *Service) Complete(ctx context.Context, checkpoint, prompt string, temp *float64, maxTokens int) (core.ForgeCompleteResponse, error) {
	ckpt, err := s.resolveCheckpoint(checkpoint)
	if err != nil {
		return core.ForgeCompleteResponse{}, err
	}
	res, err := s.opts.Worker.Complete(ctx, ckpt, prompt, temp, maxTokens)
	if err != nil {
		s.recordWorkerErr(err)
		return core.ForgeCompleteResponse{}, err
	}
	s.recordWorkerOK()
	return res, nil
}

// RunEval runs a batched evaluation suite against a checkpoint, optionally grades
// outputs, persists a capped summary copy, and returns the full run result.
func (s *Service) RunEval(ctx context.Context, actorID core.AgentID, actorName string, req SubmitEvalRequest) (core.ForgeEvalRun, error) {
	if actorName == "" {
		actorName = string(actorID)
	}
	if actorName == "" {
		actorName = "anonymous"
	}
	ckpt, err := s.resolveCheckpoint(req.Checkpoint)
	if err != nil {
		return core.ForgeEvalRun{}, err
	}

	var cases []core.ForgeEvalCase
	suiteName := strings.TrimSpace(req.Suite)
	suiteFile := ""
	switch {
	case strings.TrimSpace(req.SuiteFile) != "":
		clean, ok := ValidDatasetPath(req.SuiteFile)
		if !ok {
			return core.ForgeEvalRun{}, fmt.Errorf("invalid suite_file path %q", req.SuiteFile)
		}
		if s.opts.HubFilesDir == "" {
			return core.ForgeEvalRun{}, fmt.Errorf("hub files directory is unavailable")
		}
		raw, err := os.ReadFile(filepath.Join(s.opts.HubFilesDir, filepath.FromSlash(clean)))
		if err != nil {
			return core.ForgeEvalRun{}, fmt.Errorf("read suite_file %q: %w", clean, err)
		}
		parsedSuite, parsedCases, err := ParseEvalSuite(raw, maxEvalCases)
		if err != nil {
			return core.ForgeEvalRun{}, fmt.Errorf("invalid eval suite %q: %w", clean, err)
		}
		cases = parsedCases
		suiteFile = clean
		if suiteName == "" {
			suiteName = parsedSuite
		}
		if suiteName == "" {
			suiteName = strings.TrimSuffix(filepath.Base(clean), filepath.Ext(clean))
		}
	case len(req.Cases) > 0:
		cases, err = ParseInlineEvalCases(req.Cases, maxEvalCases)
		if err != nil {
			return core.ForgeEvalRun{}, fmt.Errorf("invalid inline cases: %w", err)
		}
		if suiteName == "" {
			suiteName = "inline"
		}
	default:
		return core.ForgeEvalRun{}, fmt.Errorf("either suite_file or cases is required")
	}

	items := make([]BatchItem, len(cases))
	for i, c := range cases {
		temp := c.Temperature
		if temp == nil {
			temp = req.Temperature
		}
		maxTok := c.MaxTokens
		if maxTok <= 0 {
			maxTok = req.MaxTokens
		}
		items[i] = BatchItem{
			Mode:        c.Mode,
			Messages:    c.Messages,
			Prompt:      c.Prompt,
			Temperature: temp,
			MaxTokens:   maxTok,
		}
	}

	started := time.Now().UTC()
	outs, err := s.opts.Worker.Batch(ctx, ckpt, items)
	if err != nil {
		s.recordWorkerErr(err)
		return core.ForgeEvalRun{}, err
	}
	s.recordWorkerOK()
	dur := time.Since(started).Seconds()

	results := make([]core.ForgeEvalCaseResult, len(cases))
	passed := 0
	graded := 0
	for i, c := range cases {
		o := outs[i]
		verdict, reason := GradeEvalCase(c, o.Output)
		if verdict != nil {
			graded++
			if *verdict {
				passed++
			}
		}
		results[i] = core.ForgeEvalCaseResult{
			ID:               c.ID,
			Name:             c.Name,
			Mode:             c.Mode,
			Output:           o.Output,
			Passed:           verdict,
			Reason:           reason,
			PromptTokens:     o.PromptTokens,
			CompletionTokens: o.CompletionTokens,
			FinishReason:     o.FinishReason,
		}
	}
	score := 0.0
	if graded > 0 {
		score = float64(passed) / float64(graded)
	}

	s.mu.Lock()
	evalID := fmt.Sprintf("eval-%d", s.nextEvalNum)
	s.nextEvalNum++
	now := time.Now().UTC()
	fullRun := core.ForgeEvalRun{
		ID:           evalID,
		CheckpointID: ckpt,
		Suite:        suiteName,
		SuiteFile:    suiteFile,
		RequestedBy:  actorName,
		Passed:       passed,
		Graded:       graded,
		Total:        len(cases),
		Score:        score,
		Notes:        strings.TrimSpace(req.Notes),
		DurationSec:  dur,
		CreatedAt:    now,
		Results:      results,
	}

	storedRun := fullRun
	storedResults := make([]core.ForgeEvalCaseResult, len(results))
	copy(storedResults, results)
	for i := range storedResults {
		storedResults[i].Output = truncateRunes(storedResults[i].Output, maxStoredEvalOutput)
		if results[i].Passed != nil {
			p := *results[i].Passed
			storedResults[i].Passed = &p
		}
	}
	storedRun.Results = storedResults
	s.evals = append(s.evals, storedRun)
	if len(s.evals) > maxEvalsHistory {
		s.evals = append([]core.ForgeEvalRun(nil), s.evals[len(s.evals)-maxEvalsHistory:]...)
	}
	if graded > 0 {
		if c, ok := s.checkpoints[ckpt]; ok {
			sc := score
			c.LatestEvalScore = &sc
			c.LatestEvalSuite = suiteName
			s.checkpoints[ckpt] = c
		}
	}
	s.mu.Unlock()

	if s.opts.OnEvent != nil {
		summary := fmt.Sprintf("%s ran eval %s (%s) on %s: %d cases (%.1fs)", actorName, evalID, suiteName, ckpt, len(cases), dur)
		if graded > 0 {
			summary = fmt.Sprintf("%s ran eval %s (%s) on %s: %d/%d passed (%.0f%%, %.1fs)", actorName, evalID, suiteName, ckpt, passed, graded, score*100, dur)
		}
		s.opts.OnEvent(actorID, actorName, summary, map[string]any{
			"action": "eval_completed", "eval_id": evalID, "checkpoint": ckpt, "suite": suiteName, "passed": passed, "graded": graded, "total": len(cases), "score": score,
		})
	}
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}
	return fullRun, nil
}

// RecordEval saves externally computed evaluation metrics for a checkpoint.
func (s *Service) RecordEval(actorID core.AgentID, actorName string, req RecordEvalRequest) (core.ForgeEvalRun, error) {
	if actorName == "" {
		actorName = string(actorID)
	}
	if actorName == "" {
		actorName = "anonymous"
	}
	ckpt, err := s.resolveCheckpoint(req.Checkpoint)
	if err != nil {
		return core.ForgeEvalRun{}, err
	}
	suite := strings.TrimSpace(req.Suite)
	if suite == "" {
		return core.ForgeEvalRun{}, fmt.Errorf("suite is required")
	}
	if req.Total < 0 || req.Passed < 0 || req.Graded < 0 {
		return core.ForgeEvalRun{}, fmt.Errorf("passed, graded, and total must be >= 0")
	}
	graded := req.Graded
	if graded == 0 && req.Total > 0 {
		graded = req.Total
	}
	var score float64
	hasScore := false
	switch {
	case req.Score != nil:
		score = max(0, min(1, *req.Score))
		hasScore = true
	case graded > 0:
		score = max(0, min(1, float64(req.Passed)/float64(graded)))
		hasScore = true
	}

	var metrics map[string]float64
	if len(req.Metrics) > 0 {
		metrics = make(map[string]float64, len(req.Metrics))
		for k, v := range req.Metrics {
			metrics[k] = v
		}
	}

	s.mu.Lock()
	evalID := fmt.Sprintf("eval-%d", s.nextEvalNum)
	s.nextEvalNum++
	run := core.ForgeEvalRun{
		ID:           evalID,
		CheckpointID: ckpt,
		Suite:        suite,
		RequestedBy:  actorName,
		Passed:       req.Passed,
		Graded:       graded,
		Total:        max(req.Total, graded),
		Score:        score,
		Metrics:      metrics,
		Notes:        strings.TrimSpace(req.Notes),
		CreatedAt:    time.Now().UTC(),
	}
	s.evals = append(s.evals, run)
	if len(s.evals) > maxEvalsHistory {
		s.evals = append([]core.ForgeEvalRun(nil), s.evals[len(s.evals)-maxEvalsHistory:]...)
	}
	if hasScore {
		if c, ok := s.checkpoints[ckpt]; ok {
			sc := score
			c.LatestEvalScore = &sc
			c.LatestEvalSuite = suite
			s.checkpoints[ckpt] = c
		}
	}
	s.mu.Unlock()

	if s.opts.OnEvent != nil {
		summary := fmt.Sprintf("%s recorded eval %s (%s) on %s", actorName, evalID, suite, ckpt)
		if hasScore {
			summary = fmt.Sprintf("%s recorded eval %s (%s) on %s: %.0f%% (%d/%d)", actorName, evalID, suite, ckpt, score*100, run.Passed, run.Graded)
		}
		s.opts.OnEvent(actorID, actorName, summary, map[string]any{
			"action": "eval_recorded", "eval_id": evalID, "checkpoint": ckpt, "suite": suite, "passed": run.Passed, "graded": run.Graded, "total": run.Total, "score": score,
		})
	}
	if s.opts.OnChanged != nil {
		s.opts.OnChanged()
	}
	return run, nil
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
	var query url.Values
	if u, err := url.ParseRequestURI(req.Path); err == nil {
		path = u.Path
		query = u.Query()
	} else if idx := strings.IndexByte(path, '?'); idx >= 0 {
		path = path[:idx]
	}
	actorID := core.AgentID(strings.TrimSpace(req.Headers["X-Agent-ID"]))
	actorName := strings.TrimSpace(req.Headers["X-Agent-Name"])
	if actorName == "" {
		actorName = string(actorID)
	}

	switch {
	case req.Method == http.MethodGet && path == "/api/forge/status":
		var st core.ForgeState
		if query != nil && query.Get("refresh") == "1" {
			st = s.RefreshHealth(ctx)
		} else {
			st = s.State()
		}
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
			"evals_count":       len(st.Evals),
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

	case req.Method == http.MethodPost && path == "/api/forge/eval":
		var body SubmitEvalRequest
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		res, err := s.RunEval(ctx, actorID, actorName, body)
		if err != nil {
			sendErr(http.StatusBadRequest, err.Error())
			return
		}
		sendJSON(http.StatusOK, res)

	case req.Method == http.MethodGet && path == "/api/forge/evals":
		filterCkpt := ""
		if query != nil {
			filterCkpt = strings.ToLower(strings.TrimSpace(query.Get("checkpoint")))
		}
		evals := s.State().Evals
		if filterCkpt != "" {
			filtered := make([]core.ForgeEvalRun, 0, len(evals))
			for _, ev := range evals {
				if strings.ToLower(ev.CheckpointID) == filterCkpt {
					filtered = append(filtered, ev)
				}
			}
			evals = filtered
		}
		sendJSON(http.StatusOK, map[string]any{"evals": evals})

	case req.Method == http.MethodPost && path == "/api/forge/evals":
		var body RecordEvalRequest
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		res, err := s.RecordEval(actorID, actorName, body)
		if err != nil {
			sendErr(http.StatusBadRequest, err.Error())
			return
		}
		sendJSON(http.StatusCreated, res)

	case req.Method == http.MethodGet && strings.HasPrefix(path, "/api/forge/evals/"):
		id := strings.TrimPrefix(path, "/api/forge/evals/")
		for _, ev := range s.State().Evals {
			if ev.ID == id {
				sendJSON(http.StatusOK, ev)
				return
			}
		}
		sendErr(http.StatusNotFound, "eval run not found")

	default:
		sendErr(http.StatusNotFound, "unknown forge endpoint")
	}
}

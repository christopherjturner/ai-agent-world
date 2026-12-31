package control

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"ai-agent-world/core"
)

const (
	defaultMaxRecentEvents = 500
	sseClientBuffer        = 128
	sseKeepaliveInterval   = 20 * time.Second
	busSubscriberID        = "control-admin"
)

type sseMessage struct {
	event string
	data  []byte
}

// Server exposes a localhost HTTP REST + SSE admin interface backed by Controller.
type Server struct {
	ctrl     Controller
	mux      *http.ServeMux
	httpSrv  *http.Server
	ln       net.Listener
	mu       sync.Mutex
	recent   []core.Event
	clients  map[chan sseMessage]struct{}
	stopOnce sync.Once
	stopCh   chan struct{}
	started  bool
}

// NewServer constructs the admin server and subscribes to bus events.
func NewServer(ctrl Controller) (*Server, error) {
	if ctrl == nil {
		return nil, fmt.Errorf("control.NewServer requires a non-nil Controller")
	}
	s := &Server{
		ctrl:    ctrl,
		mux:     http.NewServeMux(),
		recent:  ctrl.RecentEvents(defaultMaxRecentEvents),
		clients: make(map[chan sseMessage]struct{}),
		stopCh:  make(chan struct{}),
	}

	s.mux.HandleFunc("GET /api/state", s.handleGetState)
	s.mux.HandleFunc("GET /api/events/recent", s.handleGetRecentEvents)
	s.mux.HandleFunc("GET /api/events", s.handleEventStream)
	s.mux.HandleFunc("GET /api/chat/messages", s.handleGetMessages)
	s.mux.HandleFunc("POST /api/chat/announce", s.handleAnnounce)
	s.mux.HandleFunc("PUT /api/world/goal", s.handleSetWorldGoal)
	s.mux.HandleFunc("PUT /api/agents/{id}/goal", s.handleSetAgentGoal)
	s.mux.HandleFunc("PUT /api/agents/{id}/budget", s.handleSetAgentBudget)
	s.mux.HandleFunc("PUT /api/org/config", s.handleSetOrgConfig)
	s.mux.HandleFunc("POST /api/org/treasury", s.handleFundTreasury)
	s.mux.HandleFunc("PUT /api/org/members/{id}", s.handleSetOrgMember)
	s.mux.HandleFunc("POST /api/forge/promote", s.handleForgePromote)
	s.mux.HandleFunc("POST /api/forge/chat", s.handleForgeChat)
	s.mux.HandleFunc("POST /api/forge/complete", s.handleForgeComplete)
	s.mux.HandleFunc("GET /api/forge/plots/{name}", s.handleForgePlot)
	s.mux.HandleFunc("POST /api/agents/directive", s.handleDirective)
	s.mux.HandleFunc("GET /api/agents/{id}/stats", s.handleAgentStats)
	s.mux.HandleFunc("POST /api/agents/{id}/exec", s.handleAgentExec)
	s.mux.HandleFunc("POST /api/agents/{id}/pause", s.handleAgentPause)
	s.mux.HandleFunc("POST /api/agents/{id}/resume", s.handleAgentResume)
	s.mux.HandleFunc("POST /api/world/pause", s.handlePause)
	s.mux.HandleFunc("POST /api/world/resume", s.handleResume)
	s.mux.HandleFunc("POST /api/world/step", s.handleStep)
	s.mux.HandleFunc("POST /api/save", s.handleSave)
	s.mux.HandleFunc("GET /api/hub", s.handleHub)
	s.mux.HandleFunc("GET /api/hub/files/{path...}", s.handleHubFile)
	s.mux.HandleFunc("/proxy/hub", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/proxy/hub/", http.StatusTemporaryRedirect)
	})
	s.mux.HandleFunc("/proxy/hub/", s.handleProxyHub)
	s.mux.HandleFunc("/proxy/service/{host}/{port}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/proxy/service/"+r.PathValue("host")+"/"+r.PathValue("port")+"/", http.StatusTemporaryRedirect)
	})
	s.mux.HandleFunc("/proxy/service/{host}/{port}/", s.handleProxyService)
	s.mux.HandleFunc("GET /api/chronicles", s.handleGetChronicles)
	s.mux.HandleFunc("POST /api/chronicles/generate", s.handleGenerateChronicle)
	s.mux.Handle("/", staticHandler())

	s.ctrl.SubscribeEvents(busSubscriberID, s.handleEvent)
	return s, nil
}

// Handler returns the HTTP mux (for httptest).
func (s *Server) Handler() http.Handler { return s.mux }

// Start binds addr and starts serving HTTP.
func (s *Server) Start(addr string) (string, error) {
	s.mu.Lock()
	if s.started {
		lnAddr := ""
		if s.ln != nil {
			lnAddr = s.ln.Addr().String()
		}
		s.mu.Unlock()
		return lnAddr, fmt.Errorf("admin server already started")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		s.mu.Unlock()
		return "", fmt.Errorf("listen admin addr %q: %w", addr, err)
	}
	srv := &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.ln = ln
	s.httpSrv = srv
	s.started = true
	s.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()
	return ln.Addr().String(), nil
}

// Close unsubscribes from events, closes stopCh (releasing SSE loops), then shuts down HTTP.
func (s *Server) Close(ctx context.Context) error {
	s.stopOnce.Do(func() {
		s.ctrl.UnsubscribeEvents(busSubscriberID)
		close(s.stopCh)
	})
	s.mu.Lock()
	srv := s.httpSrv
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (s *Server) handleEvent(ev core.Event) {
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	msg := sseMessage{event: "world_event", data: data}

	s.mu.Lock()
	s.recent = append(s.recent, ev)
	if len(s.recent) > defaultMaxRecentEvents {
		drop := len(s.recent) - defaultMaxRecentEvents
		s.recent = append([]core.Event(nil), s.recent[drop:]...)
	}
	for ch := range s.clients {
		select {
		case ch <- msg:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *Server) handleGetState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.ctrl.State())
}

func (s *Server) handleGetRecentEvents(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	out := append([]core.Event(nil), s.recent...)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"events": out})
}

func (s *Server) handleEventStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan sseMessage, sseClientBuffer)
	s.mu.Lock()
	s.clients[ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.clients, ch)
		s.mu.Unlock()
	}()

	fmt.Fprint(w, ": connected\n\n")
	flusher.Flush()

	ka := time.NewTicker(sseKeepaliveInterval)
	defer ka.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.stopCh:
			return
		case <-ka.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case msg := <-ch:
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", msg.event, msg.data)
			flusher.Flush()
		}
	}
}

func (s *Server) handleGetMessages(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	target := q.Get("target")
	sinceID, _ := strconv.ParseInt(q.Get("since"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	msgs := s.ctrl.ChatMessages(target, sinceID, limit)
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func (s *Server) handleAnnounce(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Channel string `json:"channel"`
		Body    string `json:"body"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	msg, err := s.ctrl.SendAnnounce(req.Channel, req.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, msg)
}

func (s *Server) handleSetWorldGoal(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Goal            string `json:"goal"`
		ClearAgentGoals bool   `json:"clear_agent_goals"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	s.ctrl.SetWorldGoal(req.Goal, req.ClearAgentGoals)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"goal":              strings.TrimSpace(req.Goal),
		"clear_agent_goals": req.ClearAgentGoals,
	})
}

func (s *Server) handleSetAgentGoal(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	var req struct {
		Goal string `json:"goal"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if err := s.ctrl.SetAgentGoal(id, req.Goal); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "agent_id": id, "goal": strings.TrimSpace(req.Goal)})
}

func (s *Server) handleSetAgentBudget(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	var req struct {
		BudgetUSD float64 `json:"budget_usd"`
		AddUSD    float64 `json:"add_usd"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	st, err := s.ctrl.SetAgentBudget(id, req.BudgetUSD, req.AddUSD)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleSetOrgConfig(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled     bool   `json:"enabled"`
		CompanyName string `json:"company_name"`
		BossID      string `json:"boss_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	org, err := s.ctrl.ConfigureOrg(req.Enabled, req.CompanyName, core.AgentID(strings.TrimSpace(req.BossID)))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, org)
}

func (s *Server) handleFundTreasury(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AddUSD float64  `json:"add_usd"`
		SetUSD *float64 `json:"set_usd"`
		Note   string   `json:"note"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	org, err := s.ctrl.FundTreasury(req.AddUSD, req.SetUSD, req.Note)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, org)
}

func (s *Server) handleSetOrgMember(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	var req struct {
		Title string `json:"title"`
		Level string `json:"level"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	org, err := s.ctrl.SetOrgMember(id, req.Title, req.Level)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, org)
}

func (s *Server) handleForgePromote(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Checkpoint string `json:"checkpoint"`
		Reason     string `json:"reason"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	st, err := s.ctrl.PromoteCheckpoint(req.Checkpoint, req.Reason)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleForgeChat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Checkpoint  string                  `json:"checkpoint"`
		Messages    []core.ForgeChatMessage `json:"messages"`
		Temperature *float64                `json:"temperature"`
		MaxTokens   int                     `json:"max_tokens"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	res, err := s.ctrl.ForgeChat(r.Context(), req.Checkpoint, req.Messages, req.Temperature, req.MaxTokens)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleForgeComplete(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Checkpoint  string   `json:"checkpoint"`
		Prompt      string   `json:"prompt"`
		Temperature *float64 `json:"temperature"`
		MaxTokens   int      `json:"max_tokens"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	res, err := s.ctrl.ForgeComplete(r.Context(), req.Checkpoint, req.Prompt, req.Temperature, req.MaxTokens)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleForgePlot(w http.ResponseWriter, r *http.Request) {
	svg, err := s.ctrl.ForgePlotSVG(r.PathValue("name"))
	if err != nil {
		writeErr(w, http.StatusNotFound, "plot not found")
		return
	}
	w.Header().Set("Content-Type", "image/svg+xml")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; sandbox")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(svg)
}

func (s *Server) handleDirective(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TargetID string `json:"target_id"`
		Text     string `json:"text"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if err := s.ctrl.SendDirective(core.AgentID(strings.TrimSpace(req.TargetID)), req.Text); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAgentStats(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	st, err := s.ctrl.AgentStats(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleAgentExec(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	var req struct {
		Command    string `json:"command"`
		TimeoutSec int    `json:"timeout_sec"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if strings.TrimSpace(req.Command) == "" {
		writeErr(w, http.StatusBadRequest, "command is required")
		return
	}
	timeout := time.Duration(req.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	res, err := s.ctrl.AdminExec(r.Context(), id, req.Command, timeout)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleAgentPause(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	if err := s.ctrl.PauseAgent(id); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"agent_id": id, "paused": true})
}

func (s *Server) handleAgentResume(w http.ResponseWriter, r *http.Request) {
	id := core.AgentID(strings.TrimSpace(r.PathValue("id")))
	if err := s.ctrl.ResumeAgent(id); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"agent_id": id, "paused": false})
}

func (s *Server) handlePause(w http.ResponseWriter, _ *http.Request) {
	s.ctrl.Pause()
	writeJSON(w, http.StatusOK, map[string]any{"paused": true})
}

func (s *Server) handleResume(w http.ResponseWriter, _ *http.Request) {
	s.ctrl.Resume()
	writeJSON(w, http.StatusOK, map[string]any{"paused": false})
}

func (s *Server) handleStep(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AgentID string `json:"agent_id"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4*1024)).Decode(&req)
	s.ctrl.Step(core.AgentID(strings.TrimSpace(req.AgentID)))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSave(w http.ResponseWriter, _ *http.Request) {
	if err := s.ctrl.SaveState(); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleHub(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.ctrl.HubSnapshot())
}

func (s *Server) handleGetChronicles(w http.ResponseWriter, _ *http.Request) {
	dir := s.ctrl.ChronicleDir()
	type doc struct {
		Name    string `json:"name"`
		Content string `json:"content"`
	}
	var docs []doc
	entries, err := os.ReadDir(dir)
	if err == nil {
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".md") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(dir, ent.Name()))
			if err != nil {
				continue
			}
			docs = append(docs, doc{Name: ent.Name(), Content: string(raw)})
		}
		sort.Slice(docs, func(i, j int) bool { return docs[i].Name < docs[j].Name })
	}
	writeJSON(w, http.StatusOK, map[string]any{"chronicles": docs})
}

func (s *Server) handleGenerateChronicle(w http.ResponseWriter, r *http.Request) {
	path, md, err := s.ctrl.GenerateChronicle(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"path": path, "content": md})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

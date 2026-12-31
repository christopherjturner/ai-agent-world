package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

var (
	safeNameRe        = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)
	safeSegRe         = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	safeLibraryFileRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,95}\.txt$`)
)

const (
	maxFileBytes    = 10 << 20 // 10 MiB
	maxFiles        = 500
	maxFilePathLen  = 180
	maxFileSegments = 6
	maxTickets      = 500
)

var validTicketStatuses = map[string]bool{
	"open":        true,
	"in_progress": true,
	"blocked":     true,
	"done":        true,
	"wontfix":     true,
}

var validTicketPriorities = map[string]bool{
	"low":    true,
	"medium": true,
	"high":   true,
}

type hubService struct {
	Name        string    `json:"name"`
	Owner       string    `json:"owner,omitempty"`
	URL         string    `json:"url"`
	Description string    `json:"description,omitempty"`
	Tags        []string  `json:"tags,omitempty"`
	Healthy     bool      `json:"healthy"`
	LastCheck   time.Time `json:"last_check,omitempty"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
}

type hubFile struct {
	Path        string    `json:"path"`
	ContentType string    `json:"content_type"`
	Size        int64     `json:"size"`
	UploadedBy  string    `json:"uploaded_by,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
	Version     int       `json:"version,omitempty"`
	URL         string    `json:"url"`
}

type hubTicketComment struct {
	ID        int64     `json:"id"`
	Author    string    `json:"author"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
}

type hubTicket struct {
	ID          int64              `json:"id"`
	Title       string             `json:"title"`
	Description string             `json:"description,omitempty"`
	Status      string             `json:"status"`
	Priority    string             `json:"priority"`
	Assignee    string             `json:"assignee,omitempty"`
	Labels      []string           `json:"labels,omitempty"`
	CreatedBy   string             `json:"created_by,omitempty"`
	UpdatedBy   string             `json:"updated_by,omitempty"`
	CreatedAt   time.Time          `json:"created_at"`
	UpdatedAt   time.Time          `json:"updated_at"`
	Comments    []hubTicketComment `json:"comments,omitempty"`
}

type hubPeer struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Hostname string `json:"hostname"`
	Slot     string `json:"slot"`
}

type hubRepo struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	CreatedBy   string    `json:"created_by,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	LastPushAt  time.Time `json:"last_push_at,omitempty"`
}

type hubSnapshot struct {
	UpdatedAt time.Time    `json:"updated_at"`
	Services  []hubService `json:"services,omitempty"`
	Repos     []hubRepo    `json:"repos,omitempty"`
	Files     []hubFile    `json:"files,omitempty"`
	Tickets   []hubTicket  `json:"tickets,omitempty"`
}

type hubEvent struct {
	Time    time.Time      `json:"time"`
	Type    string         `json:"type"`
	Actor   string         `json:"actor,omitempty"`
	Summary string         `json:"summary"`
	Data    map[string]any `json:"data,omitempty"`
}

type hubServer struct {
	dataDir     string
	gitDir      string
	filesDir    string
	libraryDir  string
	forgeSock   string
	librarySock string

	mu            sync.Mutex
	nextTicketID  int64
	nextCommentID int64
	services      map[string]hubService
	repos         map[string]hubRepo
	files         map[string]hubFile
	tickets       []hubTicket
	eventsFile    *os.File

	peersMu    sync.Mutex
	peersMtime time.Time
	peersByIP  map[string]hubPeer

	orgMu    sync.Mutex
	orgMtime time.Time
	orgRaw   []byte
}

func newHubServer(dataDir string) (*hubServer, error) {
	gitDir := filepath.Join(dataDir, "git")
	if err := os.MkdirAll(gitDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir git dir: %w", err)
	}
	filesDir := filepath.Join(dataDir, "files")
	if err := os.MkdirAll(filesDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir files dir: %w", err)
	}
	libraryDir := filepath.Join(dataDir, "library")
	if err := os.MkdirAll(libraryDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir library dir: %w", err)
	}
	evPath := filepath.Join(dataDir, "hub_events.jsonl")
	ef, err := os.OpenFile(evPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open hub events log: %w", err)
	}
	s := &hubServer{
		dataDir:       dataDir,
		gitDir:        gitDir,
		filesDir:      filesDir,
		libraryDir:    libraryDir,
		forgeSock:     "/tmp/forge.sock",
		librarySock:   "/tmp/library.sock",
		nextTicketID:  1,
		nextCommentID: 1,
		services:      make(map[string]hubService),
		repos:         make(map[string]hubRepo),
		files:         make(map[string]hubFile),
		eventsFile:    ef,
	}
	s.loadLocked()
	s.saveStateLocked()
	return s, nil
}

func (s *hubServer) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.eventsFile != nil {
		_ = s.eventsFile.Close()
		s.eventsFile = nil
	}
}

func (s *hubServer) loadLocked() {
	raw, err := os.ReadFile(filepath.Join(s.dataDir, "state.json"))
	if err != nil {
		return
	}
	var snap hubSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return
	}
	for _, svc := range snap.Services {
		s.services[svc.Name] = svc
	}
	for _, r := range snap.Repos {
		s.repos[r.Name] = r
	}
	for _, f := range snap.Files {
		if p, ok := validFilePath(f.Path); ok {
			f.Path = p
			s.files[p] = f
		}
	}
	s.tickets = snap.Tickets
	for _, t := range s.tickets {
		if t.ID >= s.nextTicketID {
			s.nextTicketID = t.ID + 1
		}
		for _, c := range t.Comments {
			if c.ID >= s.nextCommentID {
				s.nextCommentID = c.ID + 1
			}
		}
	}
}

func (s *hubServer) saveStateLocked() {
	snap := s.snapshotLocked()
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(s.dataDir, ".state-*.json.tmp")
	if err != nil {
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return
	}
	_ = tmp.Sync()
	_ = tmp.Close()
	_ = os.Rename(tmpPath, filepath.Join(s.dataDir, "state.json"))
}

func (s *hubServer) snapshotLocked() hubSnapshot {
	svcs := make([]hubService, 0, len(s.services))
	for _, v := range s.services {
		svcs = append(svcs, v)
	}
	sort.Slice(svcs, func(i, j int) bool { return svcs[i].Name < svcs[j].Name })

	repos := make([]hubRepo, 0, len(s.repos))
	for _, v := range s.repos {
		repos = append(repos, v)
	}
	sort.Slice(repos, func(i, j int) bool { return repos[i].Name < repos[j].Name })

	files := make([]hubFile, 0, len(s.files))
	for _, v := range s.files {
		files = append(files, v)
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })

	tickets := make([]hubTicket, len(s.tickets))
	for i, t := range s.tickets {
		cp := t
		if len(t.Labels) > 0 {
			cp.Labels = append([]string(nil), t.Labels...)
		}
		if len(t.Comments) > 0 {
			cp.Comments = append([]hubTicketComment(nil), t.Comments...)
		}
		tickets[i] = cp
	}
	sort.Slice(tickets, func(i, j int) bool { return tickets[i].ID < tickets[j].ID })

	return hubSnapshot{
		UpdatedAt: time.Now().UTC(),
		Services:  svcs,
		Repos:     repos,
		Files:     files,
		Tickets:   tickets,
	}
}

func (s *hubServer) emitLocked(evType, actor, summary string, data map[string]any) {
	if s.eventsFile == nil {
		return
	}
	ev := hubEvent{
		Time:    time.Now().UTC(),
		Type:    evType,
		Actor:   actor,
		Summary: summary,
		Data:    data,
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return
	}
	_, _ = s.eventsFile.Write(append(line, '\n'))
}

func (s *hubServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleHelp)
	mux.HandleFunc("GET /help", s.handleHelp)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("GET /api/state", s.handleGetState)
	mux.HandleFunc("GET /api/org", s.handleGetOrg)
	mux.HandleFunc("/api/forge/", s.handleForgeProxy)
	mux.HandleFunc("/api/library/", s.handleLibraryProxy)
	mux.HandleFunc("GET /library/{file}", s.handleGetLibraryFile)
	mux.HandleFunc("GET /api/services", s.handleListServices)
	mux.HandleFunc("POST /api/services", s.handleRegisterService)
	mux.HandleFunc("DELETE /api/services/{name}", s.handleDeleteService)
	mux.HandleFunc("GET /api/repos", s.handleListRepos)
	mux.HandleFunc("POST /api/repos", s.handleCreateRepo)
	mux.HandleFunc("GET /api/files", s.handleListFiles)
	mux.HandleFunc("POST /api/files", s.handlePostFile)
	mux.HandleFunc("GET /api/files/{path...}", s.handleGetFile)
	mux.HandleFunc("PUT /api/files/{path...}", s.handlePutFile)
	mux.HandleFunc("DELETE /api/files/{path...}", s.handleDeleteFile)
	mux.HandleFunc("GET /files/{path...}", s.handleGetFile)
	mux.HandleFunc("GET /api/tickets", s.handleListTickets)
	mux.HandleFunc("POST /api/tickets", s.handleCreateTicket)
	mux.HandleFunc("GET /api/tickets/{id}", s.handleGetTicket)
	mux.HandleFunc("PATCH /api/tickets/{id}", s.handleUpdateTicket)
	mux.HandleFunc("PUT /api/tickets/{id}", s.handleUpdateTicket)
	mux.HandleFunc("DELETE /api/tickets/{id}", s.handleDeleteTicket)
	mux.HandleFunc("POST /api/tickets/{id}/comments", s.handleAddTicketComment)
	mux.HandleFunc("/git/", s.handleGit)
	return mux
}

func (s *hubServer) handleHelp(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/help" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintln(w, `ai-agent-world Hub (http://hub/)
=================================

Shared internal network service for discovering peers, sharing files/datasets/
images, tracking tickets, viewing the org chart, and sharing code via Git.

Service Registry:
  GET    /api/services
  POST   /api/services           {"name","owner","url","description","tags":[]}
  DELETE /api/services/{name}

Fileshare / Bucket (max 10 MiB per file, nested paths supported):
  GET    /api/files              (optional ?prefix=dir/)
  POST   /api/files              multipart file=... (optional path/name, uploaded_by) OR raw body with ?path=<key>
  PUT    /api/files/{path...}    raw body (optional ?uploaded_by=<actor>, supports If-Match: "vN")
  GET    /api/files/{path...}    (returns ETag: "vN")
  GET    /files/{path...}        (direct file serving)
  DELETE /api/files/{path...}

Tickets:
  GET    /api/tickets            (optional ?status=, ?assignee=, ?label=)
  POST   /api/tickets            {"title","description","status","priority","assignee","labels":[]}
  GET    /api/tickets/{id}
  PATCH  /api/tickets/{id}       partial update (title/description/status/priority/assignee/labels)
  PUT    /api/tickets/{id}       same partial update semantics as PATCH
  DELETE /api/tickets/{id}
  POST   /api/tickets/{id}/comments  {"body","author"}

  Statuses:   open | in_progress | blocked | done | wontfix
  Priorities: low | medium | high

Org Chart (read-only mirror synced from harness):
  GET    /api/org

Model Forge (fine-tuning lab, when enabled):
  GET    /api/forge/status       (optional ?refresh=1 to re-probe worker health)
  GET    /api/forge/checkpoints
  GET    /api/forge/jobs
  GET    /api/forge/jobs/{id}
  GET    /api/forge/evals        (optional ?checkpoint=<id>)
  GET    /api/forge/evals/{id}
  GET    /api/forge/plots/{name}
  POST   /api/forge/train        {"dataset_file":"datasets/v1.jsonl","val_dataset_file":"","val_split":0.15,"mask_prompt":true,"parent":"base","name":"v1","epochs":3,"learning_rate":0.0002,"lora_r":16,"notes":""}
  POST   /api/forge/promote      {"checkpoint":"v1","reason":""}
  POST   /api/forge/chat         {"checkpoint":"active","messages":[{"role":"user","content":"hi"}],"temperature":0.7,"max_tokens":256}
  POST   /api/forge/complete     {"checkpoint":"base","prompt":"Once upon a time","max_tokens":128}
  POST   /api/forge/eval         {"checkpoint":"v1","suite":"smoke","suite_file":"evals/smoke.jsonl","cases":[...],"temperature":0.2,"max_tokens":128}
  POST   /api/forge/evals        {"checkpoint":"v1","suite":"manual","passed":8,"graded":10,"total":10,"notes":""}

Book & Text Library (plain-text fetch from allowlisted sources, when enabled):
  GET    /api/library/status
  GET    /api/library/search     ?source=gutenberg|wikipedia&q=<query>&lang=en&limit=10
  POST   /api/library/fetch      {"source":"gutenberg","id":"1342"} OR {"source":"wikipedia","title":"Go (programming language)"} OR {"source":"rfc","id":"9110"}
  GET    /api/library/books      (optional ?source=gutenberg|wikipedia|rfc)
  GET    /api/library/books/{id}
  GET    /library/{file}         (plain-text book/document served from cache)

Attribution:
  Hub automatically attributes writes to your agent name based on container IP
  (explicit author/updated_by/uploaded_by fields override if provided).

Shared Git Server:
  GET    /api/repos
  POST   /api/repos              {"name","description","created_by"}
  git clone http://hub/git/<name>.git
  git push  http://hub/git/<name>.git main

Full Snapshot:
  GET    /api/state`)
}

func (s *hubServer) handleGetState(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, snap)
}

func (s *hubServer) handleGetOrg(w http.ResponseWriter, _ *http.Request) {
	path := filepath.Join(s.dataDir, "org.json")
	info, err := os.Stat(path)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false})
		return
	}
	s.orgMu.Lock()
	if s.orgRaw == nil || info.ModTime().After(s.orgMtime) {
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			s.orgMu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{"enabled": false})
			return
		}
		s.orgRaw = raw
		s.orgMtime = info.ModTime()
	}
	raw := append([]byte(nil), s.orgRaw...)
	s.orgMu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *hubServer) handleListServices(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"services": snap.Services})
}

func (s *hubServer) handleRegisterService(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string   `json:"name"`
		Owner       string   `json:"owner"`
		URL         string   `json:"url"`
		Description string   `json:"description"`
		Tags        []string `json:"tags"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	name := strings.ToLower(strings.TrimSpace(req.Name))
	if !safeNameRe.MatchString(name) {
		writeErr(w, http.StatusBadRequest, "invalid service name (lowercase letters, digits, -, _)")
		return
	}
	if strings.TrimSpace(req.URL) == "" {
		writeErr(w, http.StatusBadRequest, "url is required")
		return
	}
	svc := hubService{
		Name:        name,
		Owner:       s.resolveActor(r, req.Owner),
		URL:         strings.TrimSpace(req.URL),
		Description: strings.TrimSpace(req.Description),
		Tags:        req.Tags,
		UpdatedAt:   time.Now().UTC(),
	}
	svc.Healthy = probeURL(svc.URL)
	svc.LastCheck = time.Now().UTC()

	s.mu.Lock()
	s.services[name] = svc
	s.emitLocked("service_registered", svc.Owner, fmt.Sprintf("registered service %s at %s", name, svc.URL), map[string]any{
		"name": name, "url": svc.URL, "healthy": svc.Healthy,
	})
	s.saveStateLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, svc)
}

func (s *hubServer) handleDeleteService(w http.ResponseWriter, r *http.Request) {
	name := strings.ToLower(strings.TrimSpace(r.PathValue("name")))
	actor := s.resolveActor(r, r.URL.Query().Get("by"))
	s.mu.Lock()
	_, ok := s.services[name]
	if ok {
		delete(s.services, name)
		s.emitLocked("service_deleted", actor, fmt.Sprintf("removed service %s", name), map[string]any{"name": name})
		s.saveStateLocked()
	}
	s.mu.Unlock()
	if !ok {
		writeErr(w, http.StatusNotFound, "service not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *hubServer) handleListRepos(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"repos": snap.Repos})
}

func (s *hubServer) handleCreateRepo(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		CreatedBy   string `json:"created_by"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	name := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(req.Name), ".git"))
	if !safeNameRe.MatchString(name) {
		writeErr(w, http.StatusBadRequest, "invalid repo name")
		return
	}
	repoPath := filepath.Join(s.gitDir, name+".git")
	if _, err := os.Stat(repoPath); err != nil {
		if err := initBareRepo(r.Context(), repoPath); err != nil {
			writeErr(w, http.StatusInternalServerError, fmt.Sprintf("git init failed: %v", err))
			return
		}
	}
	by := s.resolveActor(r, req.CreatedBy)
	repo := hubRepo{
		Name:        name,
		Description: strings.TrimSpace(req.Description),
		CreatedBy:   by,
		CreatedAt:   time.Now().UTC(),
	}
	s.mu.Lock()
	s.repos[name] = repo
	s.emitLocked("repo_created", by, fmt.Sprintf("created git repo %s.git", name), map[string]any{"repo": name})
	s.saveStateLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, repo)
}

func fileETag(version int) string {
	if version < 1 {
		version = 1
	}
	return fmt.Sprintf(`"v%d"`, version)
}

func validFilePath(raw string) (string, bool) {
	p := strings.TrimSpace(raw)
	if p == "" || len(p) > maxFilePathLen {
		return "", false
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "\\") || strings.Contains(p, "..") {
		return "", false
	}
	parts := strings.Split(p, "/")
	if len(parts) == 0 || len(parts) > maxFileSegments {
		return "", false
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || !safeSegRe.MatchString(seg) {
			return "", false
		}
	}
	return strings.Join(parts, "/"), true
}

func fileContentType(path string, data []byte) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".md":
		return "text/markdown; charset=utf-8"
	case ".txt", ".log", ".csv":
		return "text/plain; charset=utf-8"
	case ".json":
		return "application/json; charset=utf-8"
	case ".jsonl":
		return "application/x-ndjson; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".go", ".py", ".sh", ".yaml", ".yml", ".toml", ".sql":
		return "text/plain; charset=utf-8"
	case ".xml":
		return "application/xml; charset=utf-8"
	case ".pdf":
		return "application/pdf"
	case ".zip":
		return "application/zip"
	case ".gz":
		return "application/gzip"
	case ".tar":
		return "application/x-tar"
	case ".html", ".htm", ".js", ".mjs":
		return "text/plain; charset=utf-8"
	default:
		if len(data) == 0 {
			return "application/octet-stream"
		}
		return http.DetectContentType(data)
	}
}

func isActiveContentExt(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".html", ".htm", ".js", ".mjs":
		return true
	default:
		return false
	}
}

func validateImageContent(path string, data []byte) error {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".png":
		if !bytes.HasPrefix(data, []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}) {
			return fmt.Errorf("invalid PNG header")
		}
	case ".jpg", ".jpeg":
		if !bytes.HasPrefix(data, []byte{0xff, 0xd8, 0xff}) {
			return fmt.Errorf("invalid JPEG header")
		}
	case ".gif":
		if !bytes.HasPrefix(data, []byte("GIF87a")) && !bytes.HasPrefix(data, []byte("GIF89a")) {
			return fmt.Errorf("invalid GIF header")
		}
	case ".webp":
		if len(data) < 12 || !bytes.HasPrefix(data, []byte("RIFF")) || !bytes.Equal(data[8:12], []byte("WEBP")) {
			return fmt.Errorf("invalid WebP header")
		}
	case ".svg":
		dec := xml.NewDecoder(bytes.NewReader(data))
		var root string
		for {
			tok, err := dec.Token()
			if err == io.EOF {
				break
			}
			if err != nil {
				return fmt.Errorf("invalid SVG XML: %w", err)
			}
			if se, ok := tok.(xml.StartElement); ok && root == "" {
				root = se.Name.Local
				if !strings.EqualFold(root, "svg") {
					return fmt.Errorf("invalid SVG root element %q (expected <svg>)", root)
				}
			}
		}
		if root == "" {
			return fmt.Errorf("invalid SVG: empty document")
		}
	}
	return nil
}

func (s *hubServer) handleListFiles(w http.ResponseWriter, r *http.Request) {
	prefix := strings.TrimPrefix(strings.TrimSpace(r.URL.Query().Get("prefix")), "/")
	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()
	files := snap.Files
	if prefix != "" {
		filtered := make([]hubFile, 0, len(files))
		for _, f := range files {
			if strings.HasPrefix(f.Path, prefix) {
				filtered = append(filtered, f)
			}
		}
		files = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{"files": files})
}

func (s *hubServer) handlePostFile(w http.ResponseWriter, r *http.Request) {
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(strings.ToLower(ct), "multipart/form-data") {
		if err := r.ParseMultipartForm(maxFileBytes + 64*1024); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid multipart upload")
			return
		}
		file, hdr, err := r.FormFile("file")
		if err != nil {
			writeErr(w, http.StatusBadRequest, "multipart field 'file' is required")
			return
		}
		defer file.Close()
		rawPath := r.FormValue("path")
		if strings.TrimSpace(rawPath) == "" {
			rawPath = r.FormValue("name")
		}
		if strings.TrimSpace(rawPath) == "" && hdr != nil {
			rawPath = filepath.Base(hdr.Filename)
		}
		data, err := io.ReadAll(io.LimitReader(file, maxFileBytes+1))
		if err != nil {
			writeErr(w, http.StatusBadRequest, "read upload failed")
			return
		}
		by := r.FormValue("uploaded_by")
		s.storeFile(w, r, rawPath, by, data)
		return
	}

	rawPath := r.URL.Query().Get("path")
	if strings.TrimSpace(rawPath) == "" {
		rawPath = r.URL.Query().Get("name")
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxFileBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read body failed")
		return
	}
	by := r.URL.Query().Get("uploaded_by")
	s.storeFile(w, r, rawPath, by, data)
}

func (s *hubServer) handlePutFile(w http.ResponseWriter, r *http.Request) {
	rawPath := r.PathValue("path")
	if strings.TrimSpace(rawPath) == "" {
		writeErr(w, http.StatusBadRequest, "file path is required")
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxFileBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read body failed")
		return
	}
	by := r.URL.Query().Get("uploaded_by")
	s.storeFile(w, r, rawPath, by, data)
}

func (s *hubServer) storeFile(w http.ResponseWriter, r *http.Request, rawPath, uploadedBy string, data []byte) {
	path, ok := validFilePath(rawPath)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid file path (use relative segments matching [a-zA-Z0-9][a-zA-Z0-9._-]*, max 6 levels, no '..')")
		return
	}
	if len(data) == 0 {
		writeErr(w, http.StatusBadRequest, "file body is empty")
		return
	}
	if len(data) > maxFileBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "file exceeds 10 MiB limit")
		return
	}
	if err := validateImageContent(path, data); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	ctype := fileContentType(path, data)
	by := s.resolveActor(r, uploadedBy)
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))

	s.mu.Lock()
	prev, exists := s.files[path]
	if !exists && len(s.files) >= maxFiles {
		s.mu.Unlock()
		writeErr(w, http.StatusConflict, fmt.Sprintf("file limit reached (%d)", maxFiles))
		return
	}
	if ifMatch != "" && ifMatch != "*" && exists {
		curTag := fileETag(prev.Version)
		if ifMatch != curTag {
			s.mu.Unlock()
			w.Header().Set("ETag", curTag)
			writeJSON(w, http.StatusPreconditionFailed, map[string]any{
				"error":   fmt.Sprintf("etag mismatch: expected %s, got %s", curTag, ifMatch),
				"current": prev,
			})
			return
		}
	}

	dest := filepath.Join(s.filesDir, filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		s.mu.Unlock()
		writeErr(w, http.StatusInternalServerError, fmt.Sprintf("mkdir file dir: %v", err))
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".file-*.tmp")
	if err != nil {
		s.mu.Unlock()
		writeErr(w, http.StatusInternalServerError, fmt.Sprintf("create temp file: %v", err))
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		s.mu.Unlock()
		writeErr(w, http.StatusInternalServerError, fmt.Sprintf("write file: %v", err))
		return
	}
	_ = tmp.Sync()
	_ = tmp.Close()
	if err := os.Rename(tmpPath, dest); err != nil {
		_ = os.Remove(tmpPath)
		s.mu.Unlock()
		writeErr(w, http.StatusInternalServerError, fmt.Sprintf("commit file: %v", err))
		return
	}

	nextVer := 1
	status := http.StatusCreated
	if exists {
		nextVer = max(1, prev.Version) + 1
		status = http.StatusOK
	}
	rec := hubFile{
		Path:        path,
		ContentType: ctype,
		Size:        int64(len(data)),
		UploadedBy:  by,
		UpdatedAt:   time.Now().UTC(),
		Version:     nextVer,
		URL:         "/files/" + path,
	}
	s.files[path] = rec
	s.emitLocked("file_uploaded", by, fmt.Sprintf("uploaded file %s (%d bytes, v%d)", path, len(data), nextVer), map[string]any{
		"path": path, "content_type": ctype, "size": len(data), "version": nextVer, "url": rec.URL,
	})
	s.saveStateLocked()
	s.mu.Unlock()

	w.Header().Set("ETag", fileETag(rec.Version))
	writeJSON(w, status, rec)
}

func (s *hubServer) handleGetFile(w http.ResponseWriter, r *http.Request) {
	rawPath := r.PathValue("path")
	if strings.TrimSpace(rawPath) == "" {
		if strings.HasPrefix(r.URL.Path, "/api/files") {
			s.handleListFiles(w, r)
			return
		}
		writeErr(w, http.StatusBadRequest, "file path is required")
		return
	}
	path, ok := validFilePath(rawPath)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid file path")
		return
	}
	diskPath := filepath.Join(s.filesDir, filepath.FromSlash(path))
	data, err := os.ReadFile(diskPath)
	if err != nil {
		writeErr(w, http.StatusNotFound, "file not found")
		return
	}
	s.mu.Lock()
	meta, hasMeta := s.files[path]
	s.mu.Unlock()

	ctype := fileContentType(path, data)
	if isActiveContentExt(path) {
		ctype = "text/plain; charset=utf-8"
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filepath.Base(path)))
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if strings.EqualFold(filepath.Ext(path), ".svg") {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; sandbox")
	}
	if hasMeta {
		w.Header().Set("ETag", fileETag(meta.Version))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *hubServer) handleDeleteFile(w http.ResponseWriter, r *http.Request) {
	rawPath := r.PathValue("path")
	if strings.TrimSpace(rawPath) == "" {
		writeErr(w, http.StatusBadRequest, "file path is required")
		return
	}
	path, ok := validFilePath(rawPath)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid file path")
		return
	}
	actor := s.resolveActor(r, r.URL.Query().Get("by"))
	s.mu.Lock()
	_, exists := s.files[path]
	if exists {
		delete(s.files, path)
		diskPath := filepath.Join(s.filesDir, filepath.FromSlash(path))
		_ = os.Remove(diskPath)
		s.pruneEmptyParentsLocked(filepath.Dir(diskPath))
		s.emitLocked("file_deleted", actor, fmt.Sprintf("deleted file %s", path), map[string]any{"path": path})
		s.saveStateLocked()
	}
	s.mu.Unlock()
	if !exists {
		writeErr(w, http.StatusNotFound, "file not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *hubServer) pruneEmptyParentsLocked(dir string) {
	cleanRoot := filepath.Clean(s.filesDir)
	for {
		cleanDir := filepath.Clean(dir)
		if cleanDir == cleanRoot || !strings.HasPrefix(cleanDir, cleanRoot+string(filepath.Separator)) {
			return
		}
		entries, err := os.ReadDir(cleanDir)
		if err != nil || len(entries) > 0 {
			return
		}
		if err := os.Remove(cleanDir); err != nil {
			return
		}
		dir = filepath.Dir(cleanDir)
	}
}

func normalizeTicketLabels(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		lbl := strings.ToLower(strings.TrimSpace(raw))
		if lbl == "" || slices.Contains(out, lbl) {
			continue
		}
		out = append(out, lbl)
	}
	sort.Strings(out)
	return out
}

func (s *hubServer) handleListTickets(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	statusFilter := strings.ToLower(strings.TrimSpace(q.Get("status")))
	assigneeFilter := strings.ToLower(strings.TrimSpace(q.Get("assignee")))
	labelFilter := strings.ToLower(strings.TrimSpace(q.Get("label")))

	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()

	out := make([]hubTicket, 0, len(snap.Tickets))
	for _, t := range snap.Tickets {
		if statusFilter != "" && strings.ToLower(t.Status) != statusFilter {
			continue
		}
		if assigneeFilter != "" && strings.ToLower(t.Assignee) != assigneeFilter {
			continue
		}
		if labelFilter != "" && !slices.ContainsFunc(t.Labels, func(l string) bool { return strings.ToLower(l) == labelFilter }) {
			continue
		}
		out = append(out, t)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tickets": out})
}

func (s *hubServer) handleCreateTicket(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Title       string   `json:"title"`
		Description string   `json:"description"`
		Status      string   `json:"status"`
		Priority    string   `json:"priority"`
		Assignee    string   `json:"assignee"`
		Labels      []string `json:"labels"`
		CreatedBy   string   `json:"created_by"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		writeErr(w, http.StatusBadRequest, "title is required")
		return
	}
	status := strings.ToLower(strings.TrimSpace(req.Status))
	if status == "" {
		status = "open"
	}
	if !validTicketStatuses[status] {
		writeErr(w, http.StatusBadRequest, "invalid status (use open, in_progress, blocked, done, wontfix)")
		return
	}
	priority := strings.ToLower(strings.TrimSpace(req.Priority))
	if priority == "" {
		priority = "medium"
	}
	if !validTicketPriorities[priority] {
		writeErr(w, http.StatusBadRequest, "invalid priority (use low, medium, high)")
		return
	}
	by := s.resolveActor(r, req.CreatedBy)
	now := time.Now().UTC()

	s.mu.Lock()
	if len(s.tickets) >= maxTickets {
		s.mu.Unlock()
		writeErr(w, http.StatusConflict, fmt.Sprintf("ticket limit reached (%d)", maxTickets))
		return
	}
	t := hubTicket{
		ID:          s.nextTicketID,
		Title:       title,
		Description: strings.TrimSpace(req.Description),
		Status:      status,
		Priority:    priority,
		Assignee:    strings.TrimSpace(req.Assignee),
		Labels:      normalizeTicketLabels(req.Labels),
		CreatedBy:   by,
		UpdatedBy:   by,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	s.nextTicketID++
	s.tickets = append(s.tickets, t)
	s.emitLocked("ticket_created", by, fmt.Sprintf("created ticket #%d: %s", t.ID, t.Title), map[string]any{
		"ticket_id": t.ID, "title": t.Title, "status": t.Status, "priority": t.Priority, "assignee": t.Assignee,
	})
	s.saveStateLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, t)
}

func (s *hubServer) findTicketIdxLocked(id int64) int {
	for i := range s.tickets {
		if s.tickets[i].ID == id {
			return i
		}
	}
	return -1
}

func parseTicketID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	return id, err == nil && id > 0
}

func (s *hubServer) handleGetTicket(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTicketID(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid ticket id")
		return
	}
	s.mu.Lock()
	idx := s.findTicketIdxLocked(id)
	if idx < 0 {
		s.mu.Unlock()
		writeErr(w, http.StatusNotFound, "ticket not found")
		return
	}
	t := s.tickets[idx]
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, t)
}

func (s *hubServer) handleUpdateTicket(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTicketID(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid ticket id")
		return
	}
	var req struct {
		Title       *string   `json:"title"`
		Description *string   `json:"description"`
		Status      *string   `json:"status"`
		Priority    *string   `json:"priority"`
		Assignee    *string   `json:"assignee"`
		Labels      *[]string `json:"labels"`
		UpdatedBy   string    `json:"updated_by"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if req.Title != nil && strings.TrimSpace(*req.Title) == "" {
		writeErr(w, http.StatusBadRequest, "title must not be empty")
		return
	}
	if req.Status != nil {
		st := strings.ToLower(strings.TrimSpace(*req.Status))
		if !validTicketStatuses[st] {
			writeErr(w, http.StatusBadRequest, "invalid status (use open, in_progress, blocked, done, wontfix)")
			return
		}
		req.Status = &st
	}
	if req.Priority != nil {
		pr := strings.ToLower(strings.TrimSpace(*req.Priority))
		if !validTicketPriorities[pr] {
			writeErr(w, http.StatusBadRequest, "invalid priority (use low, medium, high)")
			return
		}
		req.Priority = &pr
	}
	by := s.resolveActor(r, req.UpdatedBy)

	s.mu.Lock()
	idx := s.findTicketIdxLocked(id)
	if idx < 0 {
		s.mu.Unlock()
		writeErr(w, http.StatusNotFound, "ticket not found")
		return
	}
	t := s.tickets[idx]
	if req.Title != nil {
		t.Title = strings.TrimSpace(*req.Title)
	}
	if req.Description != nil {
		t.Description = strings.TrimSpace(*req.Description)
	}
	if req.Status != nil {
		t.Status = *req.Status
	}
	if req.Priority != nil {
		t.Priority = *req.Priority
	}
	if req.Assignee != nil {
		t.Assignee = strings.TrimSpace(*req.Assignee)
	}
	if req.Labels != nil {
		t.Labels = normalizeTicketLabels(*req.Labels)
	}
	t.UpdatedBy = by
	t.UpdatedAt = time.Now().UTC()
	s.tickets[idx] = t
	s.emitLocked("ticket_updated", by, fmt.Sprintf("updated ticket #%d (%s): %s", t.ID, t.Status, t.Title), map[string]any{
		"ticket_id": t.ID, "title": t.Title, "status": t.Status, "priority": t.Priority, "assignee": t.Assignee,
	})
	s.saveStateLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, t)
}

func (s *hubServer) handleAddTicketComment(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTicketID(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid ticket id")
		return
	}
	var req struct {
		Body   string `json:"body"`
		Author string `json:"author"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	body := strings.TrimSpace(req.Body)
	if body == "" {
		writeErr(w, http.StatusBadRequest, "comment body is required")
		return
	}
	by := s.resolveActor(r, req.Author)
	now := time.Now().UTC()

	s.mu.Lock()
	idx := s.findTicketIdxLocked(id)
	if idx < 0 {
		s.mu.Unlock()
		writeErr(w, http.StatusNotFound, "ticket not found")
		return
	}
	c := hubTicketComment{
		ID:        s.nextCommentID,
		Author:    by,
		Body:      body,
		CreatedAt: now,
	}
	s.nextCommentID++
	s.tickets[idx].Comments = append(s.tickets[idx].Comments, c)
	s.tickets[idx].UpdatedBy = by
	s.tickets[idx].UpdatedAt = now
	title := s.tickets[idx].Title
	s.emitLocked("ticket_commented", by, fmt.Sprintf("commented on ticket #%d: %s", id, title), map[string]any{
		"ticket_id": id, "comment_id": c.ID,
	})
	s.saveStateLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, c)
}

func (s *hubServer) handleDeleteTicket(w http.ResponseWriter, r *http.Request) {
	id, ok := parseTicketID(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid ticket id")
		return
	}
	actor := s.resolveActor(r, r.URL.Query().Get("by"))
	s.mu.Lock()
	idx := s.findTicketIdxLocked(id)
	if idx < 0 {
		s.mu.Unlock()
		writeErr(w, http.StatusNotFound, "ticket not found")
		return
	}
	removed := s.tickets[idx]
	s.tickets = append(s.tickets[:idx], s.tickets[idx+1:]...)
	s.emitLocked("ticket_deleted", actor, fmt.Sprintf("deleted ticket #%d: %s", id, removed.Title), map[string]any{
		"ticket_id": id,
	})
	s.saveStateLocked()
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func initBareRepo(ctx context.Context, path string) error {
	cmd := exec.CommandContext(ctx, "git", "init", "--bare", "-b", "main", path)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	cfg := exec.CommandContext(ctx, "git", "-C", path, "config", "http.receivepack", "true")
	if out, err := cfg.CombinedOutput(); err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (s *hubServer) handleGit(w http.ResponseWriter, r *http.Request) {
	backend, err := findGitHTTPBackend()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	rel := strings.TrimPrefix(r.URL.Path, "/git")
	if rel == "" {
		rel = "/"
	}
	cgiHandler := &cgi.Handler{
		Path: backend,
		Env: []string{
			"GIT_PROJECT_ROOT=" + s.gitDir,
			"GIT_HTTP_EXPORT_ALL=1",
			"PATH_INFO=" + rel,
		},
	}
	isPush := r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/git-receive-pack")
	cgiHandler.ServeHTTP(w, r)

	if isPush {
		parts := strings.Split(strings.TrimPrefix(rel, "/"), "/")
		if len(parts) > 0 {
			repoName := strings.TrimSuffix(parts[0], ".git")
			actor := s.resolveActor(r, "")
			if actor == "anonymous" {
				actor = r.RemoteAddr
			}
			s.mu.Lock()
			if repo, ok := s.repos[repoName]; ok {
				repo.LastPushAt = time.Now().UTC()
				s.repos[repoName] = repo
			}
			s.emitLocked("git_push", actor, fmt.Sprintf("git push to %s.git", repoName), map[string]any{"repo": repoName})
			s.saveStateLocked()
			s.mu.Unlock()
		}
	}
}

func (s *hubServer) lookupPeerStructByIP(ip string) (hubPeer, bool) {
	ip = strings.TrimSpace(ip)
	if ip == "" {
		return hubPeer{}, false
	}
	path := filepath.Join(s.dataDir, "peers.json")
	info, err := os.Stat(path)
	if err != nil {
		return hubPeer{}, false
	}
	s.peersMu.Lock()
	defer s.peersMu.Unlock()
	if info.ModTime().After(s.peersMtime) || s.peersByIP == nil {
		if raw, rerr := os.ReadFile(path); rerr == nil {
			var table map[string]hubPeer
			if json.Unmarshal(raw, &table) == nil {
				s.peersByIP = table
				s.peersMtime = info.ModTime()
			}
		}
	}
	peer, ok := s.peersByIP[ip]
	return peer, ok
}

func (s *hubServer) lookupPeerByIP(ip string) string {
	peer, ok := s.lookupPeerStructByIP(ip)
	if !ok {
		return ""
	}
	if strings.TrimSpace(peer.Name) != "" {
		return strings.TrimSpace(peer.Name)
	}
	return strings.TrimSpace(peer.Hostname)
}

func (s *hubServer) handleForgeProxy(w http.ResponseWriter, r *http.Request) {
	s.proxyUnixSocket(w, r, s.forgeSock, "forge", "forge", 300*time.Second)
}

func (s *hubServer) handleLibraryProxy(w http.ResponseWriter, r *http.Request) {
	s.proxyUnixSocket(w, r, s.librarySock, "library", "library", 60*time.Second)
}

func (s *hubServer) handleGetLibraryFile(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.PathValue("file"))
	if !safeLibraryFileRe.MatchString(name) || strings.Contains(name, "..") {
		writeErr(w, http.StatusBadRequest, "invalid library filename")
		return
	}
	diskPath := filepath.Join(s.libraryDir, name)
	data, err := os.ReadFile(diskPath)
	if err != nil {
		writeErr(w, http.StatusNotFound, "library file not found")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *hubServer) proxyUnixSocket(w http.ResponseWriter, r *http.Request, sockPath, serviceLabel, hostHeader string, timeout time.Duration) {
	sock := strings.TrimSpace(sockPath)
	if sock == "" {
		writeErr(w, http.StatusServiceUnavailable, serviceLabel+" is not enabled")
		return
	}
	if _, err := os.Stat(sock); err != nil {
		writeErr(w, http.StatusServiceUnavailable, serviceLabel+" is not enabled")
		return
	}
	host := r.RemoteAddr
	if h, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		host = h
	}
	peer, _ := s.lookupPeerStructByIP(host)
	actorName := strings.TrimSpace(peer.Name)
	if actorName == "" {
		actorName = s.resolveActor(r, "")
	}
	actorID := strings.TrimSpace(peer.ID)
	if actorID == "" {
		actorID = strings.TrimSpace(r.Header.Get("X-Agent-ID"))
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+hostHeader+r.URL.RequestURI(), r.Body)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if ac := r.Header.Get("Accept"); ac != "" {
		req.Header.Set("Accept", ac)
	}
	if actorID != "" {
		req.Header.Set("X-Agent-ID", actorID)
	}
	if actorName != "" {
		req.Header.Set("X-Agent-Name", actorName)
	}

	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sock)
			},
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, serviceLabel+" bridge unavailable: "+err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (s *hubServer) resolveActor(r *http.Request, explicit string) string {
	if a := strings.TrimSpace(explicit); a != "" && !strings.EqualFold(a, "anonymous") {
		return a
	}
	if r != nil {
		for _, hdr := range []string{"X-Agent-Name", "X-Uploaded-By", "X-Updated-By"} {
			if a := strings.TrimSpace(r.Header.Get(hdr)); a != "" && !strings.EqualFold(a, "anonymous") {
				return a
			}
		}
		host := r.RemoteAddr
		if h, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
			host = h
		}
		if a := s.lookupPeerByIP(host); a != "" {
			return a
		}
	}
	return "anonymous"
}

func findGitHTTPBackend() (string, error) {
	candidates := []string{
		"/usr/lib/git-core/git-http-backend",
		"/usr/libexec/git-core/git-http-backend",
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c, nil
		}
	}
	if p, err := exec.LookPath("git-http-backend"); err == nil {
		return p, nil
	}
	return "", fmt.Errorf("git-http-backend not found")
}

func (s *hubServer) healthProbeLoop(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.probeAll()
		}
	}
}

func (s *hubServer) probeAll() {
	s.mu.Lock()
	svcs := make([]hubService, 0, len(s.services))
	for _, svc := range s.services {
		svcs = append(svcs, svc)
	}
	s.mu.Unlock()

	changed := false
	now := time.Now().UTC()
	updates := make(map[string]hubService, len(svcs))
	for _, svc := range svcs {
		ok := probeURL(svc.URL)
		if ok != svc.Healthy {
			changed = true
		}
		svc.Healthy = ok
		svc.LastCheck = now
		updates[svc.Name] = svc
	}
	if len(updates) == 0 {
		return
	}
	s.mu.Lock()
	for name, upd := range updates {
		if _, exists := s.services[name]; exists {
			s.services[name] = upd
		}
	}
	if changed {
		s.saveStateLocked()
	}
	s.mu.Unlock()
}

func probeURL(raw string) bool {
	client := &http.Client{Timeout: 3 * time.Second}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		resp, err := client.Get(raw)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode < 500
	}
	conn, err := net.DialTimeout("tcp", raw, 3*time.Second)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "hub: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":80", "listen address")
	dataDir := flag.String("data", "/data", "persistent hub data directory")
	forgeSock := flag.String("forge-sock", "/tmp/forge.sock", "unix socket path for host Forge bridge")
	librarySock := flag.String("library-sock", "/tmp/library.sock", "unix socket path for host Library bridge")
	dialAddr := flag.String("dial", "", "connect stdin/stdout to host:port inside the internal network and exit")
	flag.Parse()

	if strings.TrimSpace(*dialAddr) != "" {
		return dialPipe(strings.TrimSpace(*dialAddr))
	}

	hs, err := newHubServer(*dataDir)
	if err != nil {
		return err
	}
	hs.forgeSock = strings.TrimSpace(*forgeSock)
	hs.librarySock = strings.TrimSpace(*librarySock)
	defer hs.close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go hs.healthProbeLoop(ctx)

	srv := &http.Server{
		Addr:              *listen,
		Handler:           hs.handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shCtx)
	}()

	fmt.Printf("hub listening on %s (data=%s)\n", *listen, *dataDir)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func dialPipe(addr string) error {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	defer func() { _ = conn.Close() }()

	go func() {
		_, _ = io.Copy(conn, os.Stdin)
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()
	_, err = io.Copy(os.Stdout, conn)
	return err
}

package main

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHubServicesReposAndRemovedEndpoints(t *testing.T) {
	dir := t.TempDir()
	hs, err := newHubServer(dir)
	if err != nil {
		t.Fatalf("newHubServer: %v", err)
	}
	defer hs.close()

	ts := httptest.NewServer(hs.handler())
	defer ts.Close()

	// Register service pointing at ts itself (healthy).
	body, _ := json.Marshal(map[string]any{
		"name":        "self-api",
		"owner":       "alice",
		"url":         ts.URL + "/healthz",
		"description": "test api",
	})
	resp, err := http.Post(ts.URL+"/api/services", "application/json", bytes.NewReader(body))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("register service failed: status=%v err=%v", resp, err)
	}
	var svc hubService
	_ = json.NewDecoder(resp.Body).Decode(&svc)
	_ = resp.Body.Close()
	if !svc.Healthy {
		t.Fatal("expected registered self-api to be healthy")
	}

	// Create git repo.
	repoBody, _ := json.Marshal(map[string]string{
		"name": "tools", "description": "shared scripts", "created_by": "alice",
	})
	resp, err = http.Post(ts.URL+"/api/repos", "application/json", bytes.NewReader(repoBody))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("create repo failed: %v", err)
	}
	_ = resp.Body.Close()
	if _, err := os.Stat(filepath.Join(dir, "git", "tools.git", "HEAD")); err != nil {
		t.Fatalf("expected bare repo HEAD: %v", err)
	}

	// Removed endpoints return 404.
	for _, removed := range []string{"/api/board", "/api/wiki/foo", "/api/assets/logo.svg"} {
		resp, err = http.Get(ts.URL + removed)
		if err != nil {
			t.Fatalf("GET %s: %v", removed, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("expected 404 for removed endpoint %s, got %d", removed, resp.StatusCode)
		}
	}

	eventsRaw, err := os.ReadFile(filepath.Join(dir, "hub_events.jsonl"))
	if err != nil {
		t.Fatalf("read hub_events.jsonl: %v", err)
	}
	for _, want := range []string{"service_registered", "repo_created"} {
		if !strings.Contains(string(eventsRaw), want) {
			t.Errorf("hub_events.jsonl missing %q", want)
		}
	}
}

func TestHubFileshareUploadServeETagAndSecurity(t *testing.T) {
	dir := t.TempDir()
	peersJSON := `{"10.89.1.33":{"id":"deepseek","name":"Dovecote","hostname":"dovecote","slot":"deepseek"}}`
	if err := os.WriteFile(filepath.Join(dir, "peers.json"), []byte(peersJSON), 0o644); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}
	hs, err := newHubServer(dir)
	if err != nil {
		t.Fatalf("newHubServer: %v", err)
	}
	defer hs.close()
	h := hs.handler()

	doReq := func(method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		req.RemoteAddr = "10.89.1.33:44123"
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	// PUT nested markdown file with auto-attribution.
	rr := doReq(http.MethodPut, "/api/files/docs/notes.md", "# Notes\nHello team", nil)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT nested file failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("ETag") != `"v1"` {
		t.Fatalf("expected ETag v1, got %q", rr.Header().Get("ETag"))
	}
	var f hubFile
	if err := json.Unmarshal(rr.Body.Bytes(), &f); err != nil {
		t.Fatalf("decode hubFile: %v", err)
	}
	if f.Path != "docs/notes.md" || f.UploadedBy != "Dovecote" || f.Version != 1 {
		t.Fatalf("unexpected hubFile: %+v", f)
	}

	// Update with stale If-Match rejected with 412.
	rr = doReq(http.MethodPut, "/api/files/docs/notes.md", "# Overwrite", map[string]string{"If-Match": `"v99"`})
	if rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("expected 412 on stale If-Match, got %d %s", rr.Code, rr.Body.String())
	}

	// Update with matching If-Match succeeds with v2 and 200.
	rr = doReq(http.MethodPut, "/api/files/docs/notes.md", "# Notes v2", map[string]string{"If-Match": `"v1"`})
	if rr.Code != http.StatusOK || rr.Header().Get("ETag") != `"v2"` {
		t.Fatalf("expected 200 v2 on matching If-Match, got %d etag=%q", rr.Code, rr.Header().Get("ETag"))
	}

	// List files with prefix filter.
	rr = doReq(http.MethodGet, "/api/files?prefix=docs/", "", nil)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "docs/notes.md") {
		t.Fatalf("list files with prefix failed: %d %s", rr.Code, rr.Body.String())
	}

	// PUT valid SVG and verify security headers on /files/.
	svg := `<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"><circle cx="5" cy="5" r="4"/></svg>`
	rr = doReq(http.MethodPut, "/api/files/img/chart.svg", svg, nil)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT chart.svg failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doReq(http.MethodGet, "/files/img/chart.svg", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET chart.svg failed: %d", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); ct != "image/svg+xml" {
		t.Fatalf("unexpected svg Content-Type: %q", ct)
	}
	if rr.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing X-Content-Type-Options: nosniff")
	}
	if !strings.Contains(rr.Header().Get("Content-Security-Policy"), "sandbox") {
		t.Fatalf("missing SVG sandbox CSP: %q", rr.Header().Get("Content-Security-Policy"))
	}

	// Invalid SVG and PNG rejected.
	rr = doReq(http.MethodPut, "/api/files/bad.svg", "not xml", nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid SVG, got %d", rr.Code)
	}
	rr = doReq(http.MethodPut, "/api/files/bad.png", "not png", nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid PNG, got %d", rr.Code)
	}

	// HTML/JS files served as text/plain + attachment.
	rr = doReq(http.MethodPut, "/api/files/evil.html", "<script>alert(1)</script>", nil)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT evil.html failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doReq(http.MethodGet, "/files/evil.html", "", nil)
	if !strings.HasPrefix(rr.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("expected text/plain for evil.html, got %q", rr.Header().Get("Content-Type"))
	}
	if !strings.Contains(rr.Header().Get("Content-Disposition"), "attachment") {
		t.Fatalf("expected attachment disposition for evil.html, got %q", rr.Header().Get("Content-Disposition"))
	}

	// Path traversal rejected.
	for _, bad := range []string{"../evil.txt", "a/../b.txt", "a/./b.txt", "/abs.txt", "a\\b.txt"} {
		rr = doReq(http.MethodPost, "/api/files?path="+bad, "x", nil)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for bad path %q, got %d", bad, rr.Code)
		}
	}

	// POST multipart upload with nested path.
	var mp bytes.Buffer
	mw := multipart.NewWriter(&mp)
	_ = mw.WriteField("path", "datasets/train.jsonl")
	fw, _ := mw.CreateFormFile("file", "train.jsonl")
	_, _ = fw.Write([]byte(`{"prompt":"hi","completion":"hello"}` + "\n"))
	_ = mw.Close()
	req := httptest.NewRequest(http.MethodPost, "/api/files", &mp)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.RemoteAddr = "10.89.1.33:44123"
	mpRR := httptest.NewRecorder()
	h.ServeHTTP(mpRR, req)
	if mpRR.Code != http.StatusCreated {
		t.Fatalf("POST multipart failed: %d %s", mpRR.Code, mpRR.Body.String())
	}

	// DELETE nested file removes file and empty parent directory.
	rr = doReq(http.MethodDelete, "/api/files/docs/notes.md", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("DELETE failed: %d %s", rr.Code, rr.Body.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "files", "docs")); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent dir docs/ to be pruned, err=%v", err)
	}
	rr = doReq(http.MethodGet, "/files/docs/notes.md", "", nil)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", rr.Code)
	}
}

func TestHubTicketsAndOrgMirror(t *testing.T) {
	dir := t.TempDir()
	peersJSON := `{"10.89.1.44":{"id":"qwen","name":"Linocut","hostname":"linocut","slot":"qwen"}}`
	if err := os.WriteFile(filepath.Join(dir, "peers.json"), []byte(peersJSON), 0o644); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}
	hs, err := newHubServer(dir)
	if err != nil {
		t.Fatalf("newHubServer: %v", err)
	}
	defer hs.close()
	h := hs.handler()

	doReq := func(method, target, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		req.RemoteAddr = "10.89.1.44:50000"
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	// Missing org.json returns {"enabled":false}.
	rr := doReq(http.MethodGet, "/api/org", "")
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"enabled":false`) {
		t.Fatalf("expected disabled org fallback, got %d %s", rr.Code, rr.Body.String())
	}
	// Present org.json is served directly.
	orgJSON := `{"enabled":true,"company_name":"Forge Labs","treasury_usd":0.75}`
	if err := os.WriteFile(filepath.Join(dir, "org.json"), []byte(orgJSON), 0o644); err != nil {
		t.Fatalf("write org.json: %v", err)
	}
	rr = doReq(http.MethodGet, "/api/org", "")
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "Forge Labs") {
		t.Fatalf("expected org mirror response, got %d %s", rr.Code, rr.Body.String())
	}

	// Create ticket with invalid status/priority rejected.
	if rr := doReq(http.MethodPost, "/api/tickets", `{"title":"x","status":"bogus"}`); rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad status, got %d", rr.Code)
	}
	if rr := doReq(http.MethodPost, "/api/tickets", `{"title":"x","priority":"urgent"}`); rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad priority, got %d", rr.Code)
	}

	// Create valid ticket with auto-attribution.
	rr = doReq(http.MethodPost, "/api/tickets", `{"title":"Curate dataset","description":"Build JSONL","priority":"high","assignee":"alice","labels":["ML","data"]}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create ticket failed: %d %s", rr.Code, rr.Body.String())
	}
	var tk hubTicket
	_ = json.Unmarshal(rr.Body.Bytes(), &tk)
	if tk.ID != 1 || tk.Status != "open" || tk.Priority != "high" || tk.CreatedBy != "Linocut" {
		t.Fatalf("unexpected ticket: %+v", tk)
	}

	// Filter tickets.
	rr = doReq(http.MethodGet, "/api/tickets?status=open&assignee=alice&label=ml", "")
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "Curate dataset") {
		t.Fatalf("filter tickets failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doReq(http.MethodGet, "/api/tickets?status=done", "")
	if rr.Code != http.StatusOK || strings.Contains(rr.Body.String(), "Curate dataset") {
		t.Fatalf("expected empty done filter, got %s", rr.Body.String())
	}

	// PATCH partial update.
	rr = doReq(http.MethodPatch, "/api/tickets/1", `{"status":"in_progress"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("patch ticket failed: %d %s", rr.Code, rr.Body.String())
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &tk)
	if tk.Status != "in_progress" || tk.Title != "Curate dataset" || tk.UpdatedBy != "Linocut" {
		t.Fatalf("unexpected patched ticket: %+v", tk)
	}

	// Add comment.
	rr = doReq(http.MethodPost, "/api/tickets/1/comments", `{"body":"Started collecting examples."}`)
	if rr.Code != http.StatusCreated {
		t.Fatalf("add comment failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doReq(http.MethodGet, "/api/tickets/1", "")
	_ = json.Unmarshal(rr.Body.Bytes(), &tk)
	if len(tk.Comments) != 1 || tk.Comments[0].Author != "Linocut" {
		t.Fatalf("expected 1 comment by Linocut, got %+v", tk.Comments)
	}

	// Delete ticket.
	rr = doReq(http.MethodDelete, "/api/tickets/1", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("delete ticket failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doReq(http.MethodGet, "/api/tickets/1", "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", rr.Code)
	}
}

func TestHubForgeProxyAttributionAndDisabled(t *testing.T) {
	dir := t.TempDir()
	peersJSON := `{"10.89.1.55":{"id":"alice","name":"Alice","hostname":"alice","slot":"alice"}}`
	if err := os.WriteFile(filepath.Join(dir, "peers.json"), []byte(peersJSON), 0o644); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}
	hs, err := newHubServer(dir)
	if err != nil {
		t.Fatalf("newHubServer: %v", err)
	}
	defer hs.close()
	hs.forgeSock = filepath.Join(dir, "missing.sock")
	h := hs.handler()

	// Missing socket returns 503.
	req := httptest.NewRequest(http.MethodGet, "/api/forge/status", nil)
	req.RemoteAddr = "10.89.1.55:1234"
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when forge socket absent, got %d", rr.Code)
	}

	// Present Unix socket receives forwarded X-Agent-ID / X-Agent-Name.
	sock := filepath.Join(dir, "forge.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()
	var gotID, gotName string
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = r.Header.Get("X-Agent-ID")
		gotName = r.Header.Get("X-Agent-Name")
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "path": r.URL.Path})
	})}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	hs.forgeSock = sock
	req = httptest.NewRequest(http.MethodGet, "/api/forge/status", nil)
	req.RemoteAddr = "10.89.1.55:1234"
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || gotID != "alice" || gotName != "Alice" {
		t.Fatalf("unexpected forge proxy result: status=%d id=%q name=%q body=%s", rr.Code, gotID, gotName, rr.Body.String())
	}

	// Verify /help documents learning_rate (not lr), /api/forge/eval, and /api/library/.
	req = httptest.NewRequest(http.MethodGet, "/help", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	help := rr.Body.String()
	if rr.Code != http.StatusOK || !strings.Contains(help, `"learning_rate"`) || !strings.Contains(help, "/api/forge/eval") || !strings.Contains(help, "/api/library/") {
		t.Fatalf("expected /help to document learning_rate, /api/forge/eval, and /api/library/, got:\n%s", help)
	}
}

func TestHubLibraryProxyAndFileServing(t *testing.T) {
	dir := t.TempDir()
	peersJSON := `{"10.89.1.77":{"id":"data","name":"Data","hostname":"data","slot":"data"}}`
	if err := os.WriteFile(filepath.Join(dir, "peers.json"), []byte(peersJSON), 0o644); err != nil {
		t.Fatalf("write peers.json: %v", err)
	}
	hs, err := newHubServer(dir)
	if err != nil {
		t.Fatalf("newHubServer: %v", err)
	}
	defer hs.close()
	hs.librarySock = filepath.Join(dir, "missing.sock")
	h := hs.handler()

	// Missing socket returns 503.
	req := httptest.NewRequest(http.MethodGet, "/api/library/status", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when library socket absent, got %d", rr.Code)
	}

	// Unix socket proxy forwards agent identity.
	sock := filepath.Join(dir, "library.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()
	var gotID, gotName string
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = r.Header.Get("X-Agent-ID")
		gotName = r.Header.Get("X-Agent-Name")
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	hs.librarySock = sock
	req = httptest.NewRequest(http.MethodGet, "/api/library/status", nil)
	req.RemoteAddr = "10.89.1.77:5555"
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || gotID != "data" || gotName != "Data" {
		t.Fatalf("unexpected library proxy result: status=%d id=%q name=%q body=%s", rr.Code, gotID, gotName, rr.Body.String())
	}

	// Direct plain-text serving under /library/{file}.
	if err := os.WriteFile(filepath.Join(hs.libraryDir, "rfc-9110.txt"), []byte("HTTP Semantics\n"), 0o644); err != nil {
		t.Fatalf("write library file: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/library/rfc-9110.txt", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || rr.Body.String() != "HTTP Semantics\n" || !strings.HasPrefix(rr.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("unexpected /library/rfc-9110.txt response: code=%d ct=%q body=%q", rr.Code, rr.Header().Get("Content-Type"), rr.Body.String())
	}

	// Reject invalid filenames & missing files.
	for _, bad := range []string{"/library/..secret.txt", "/library/bad.html"} {
		req = httptest.NewRequest(http.MethodGet, bad, nil)
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", bad, rr.Code)
		}
	}
	req = httptest.NewRequest(http.MethodGet, "/library/missing-1.txt", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing file, got %d", rr.Code)
	}
}

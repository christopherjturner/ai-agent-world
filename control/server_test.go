package control

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"ai-agent-world/core"
	"ai-agent-world/sandbox"
)

type fakeCtrl struct {
	mu          sync.Mutex
	worldGoal   string
	agentGoals  map[core.AgentID]string
	agentPaused map[core.AgentID]bool
	org         core.OrgState
	forge       core.ForgeState
	paused      bool
	sub         func(core.Event)
	directives  []string
	hubDir      string
	dialFn      func(ctx context.Context, host string, port int) (net.Conn, error)
}

func (f *fakeCtrl) State() StateDTO {
	f.mu.Lock()
	defer f.mu.Unlock()
	return StateDTO{
		Paused: f.paused,
		World:  core.WorldMeta{WorldID: "test", Goal: f.worldGoal},
		Org:    f.org,
		Forge:  f.forge,
		Agents: []core.AgentState{{ID: "alice", Name: "Alice", Hostname: "alice", Goal: f.agentGoals["alice"], Paused: f.agentPaused["alice"]}},
	}
}
func (f *fakeCtrl) RecentEvents(int) []core.Event { return nil }
func (f *fakeCtrl) SubscribeEvents(_ string, fn func(core.Event)) {
	f.mu.Lock()
	f.sub = fn
	f.mu.Unlock()
}
func (f *fakeCtrl) UnsubscribeEvents(string)                       { f.mu.Lock(); f.sub = nil; f.mu.Unlock() }
func (f *fakeCtrl) ChatMessages(string, int64, int) []core.Message { return nil }
func (f *fakeCtrl) SendAnnounce(ch, body string) (core.Message, error) {
	return core.Message{ID: 1, Channel: ch, Body: body}, nil
}
func (f *fakeCtrl) SetWorldGoal(g string, clearAgentGoals bool) {
	f.mu.Lock()
	f.worldGoal = strings.TrimSpace(g)
	if clearAgentGoals {
		for id := range f.agentGoals {
			f.agentGoals[id] = ""
		}
	}
	f.mu.Unlock()
}
func (f *fakeCtrl) SetAgentGoal(id core.AgentID, g string) error {
	f.mu.Lock()
	f.agentGoals[id] = strings.TrimSpace(g)
	f.mu.Unlock()
	return nil
}
func (f *fakeCtrl) SetAgentBudget(id core.AgentID, budgetUSD, addUSD float64) (core.AgentState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if addUSD > 0 {
		return core.AgentState{ID: id, BudgetUSD: 0.25 + addUSD}, nil
	}
	return core.AgentState{ID: id, BudgetUSD: budgetUSD}, nil
}
func (f *fakeCtrl) ConfigureOrg(enabled bool, companyName string, bossID core.AgentID) (core.OrgState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.org.Enabled = enabled
	f.org.CompanyName = companyName
	f.org.BossID = bossID
	return f.org, nil
}
func (f *fakeCtrl) FundTreasury(addUSD float64, setUSD *float64, _ string) (core.OrgState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if setUSD != nil {
		f.org.TreasuryUSD = *setUSD
	} else {
		f.org.TreasuryUSD += addUSD
	}
	return f.org, nil
}
func (f *fakeCtrl) SetOrgMember(targetID core.AgentID, title, level string) (core.OrgState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.org.Members = []core.OrgMember{{AgentID: targetID, Title: title, Level: level}}
	return f.org, nil
}
func (f *fakeCtrl) PromoteCheckpoint(checkpointID, _ string) (core.ForgeState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forge.Enabled = true
	f.forge.ActiveCheckpoint = checkpointID
	return f.forge, nil
}
func (f *fakeCtrl) ForgeChat(_ context.Context, checkpointID string, _ []core.ForgeChatMessage, _ *float64, _ int) (core.ForgeChatResponse, error) {
	return core.ForgeChatResponse{Checkpoint: checkpointID, Content: "hi from " + checkpointID}, nil
}
func (f *fakeCtrl) ForgeComplete(_ context.Context, checkpointID, prompt string, _ *float64, _ int) (core.ForgeCompleteResponse, error) {
	return core.ForgeCompleteResponse{Checkpoint: checkpointID, Text: prompt + "..."}, nil
}
func (f *fakeCtrl) ForgePlotSVG(name string) ([]byte, error) {
	if name == "v1-loss.svg" {
		return []byte(`<svg xmlns="http://www.w3.org/2000/svg"></svg>`), nil
	}
	return nil, os.ErrNotExist
}
func (f *fakeCtrl) SendDirective(_ core.AgentID, t string) error {
	f.mu.Lock()
	f.directives = append(f.directives, t)
	f.mu.Unlock()
	return nil
}
func (f *fakeCtrl) AgentStats(context.Context, core.AgentID) (sandbox.ContainerStats, error) {
	return sandbox.ContainerStats{PIDs: 4}, nil
}
func (f *fakeCtrl) AdminExec(_ context.Context, _ core.AgentID, cmd string, _ time.Duration) (sandbox.ExecResult, error) {
	return sandbox.ExecResult{Stdout: "ran: " + cmd, ExitCode: 0}, nil
}
func (f *fakeCtrl) Pause()  { f.mu.Lock(); f.paused = true; f.mu.Unlock() }
func (f *fakeCtrl) Resume() { f.mu.Lock(); f.paused = false; f.mu.Unlock() }
func (f *fakeCtrl) PauseAgent(id core.AgentID) error {
	f.mu.Lock()
	if f.agentPaused == nil {
		f.agentPaused = make(map[core.AgentID]bool)
	}
	f.agentPaused[id] = true
	f.mu.Unlock()
	return nil
}
func (f *fakeCtrl) ResumeAgent(id core.AgentID) error {
	f.mu.Lock()
	delete(f.agentPaused, id)
	f.mu.Unlock()
	return nil
}
func (f *fakeCtrl) Step(core.AgentID)             {}
func (f *fakeCtrl) SaveState() error              { return nil }
func (f *fakeCtrl) HubSnapshot() core.HubSnapshot { return core.HubSnapshot{} }
func (f *fakeCtrl) HubDataDir() string            { return f.hubDir }
func (f *fakeCtrl) DialInternal(ctx context.Context, host string, port int) (net.Conn, error) {
	if f.dialFn != nil {
		return f.dialFn(ctx, host, port)
	}
	return nil, net.ErrClosed
}
func (f *fakeCtrl) ChronicleDir() string                                      { return "" }
func (f *fakeCtrl) GenerateChronicle(context.Context) (string, string, error) { return "", "", nil }

func TestAdminGoalsExecAndSSEClose(t *testing.T) {
	fc := &fakeCtrl{agentGoals: make(map[core.AgentID]string)}
	srv, err := NewServer(fc)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Set world goal.
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/world/goal", bytes.NewBufferString(`{"goal":"Build a wiki"}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/world/goal failed: %v", err)
	}
	_ = resp.Body.Close()

	// Set agent goal.
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/agents/alice/goal", bytes.NewBufferString(`{"goal":"Write API"}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/agents/alice/goal failed: %v", err)
	}
	_ = resp.Body.Close()

	// Verify state reflects both goals.
	resp, err = http.Get(ts.URL + "/api/state")
	if err != nil {
		t.Fatalf("GET /api/state: %v", err)
	}
	var st StateDTO
	_ = json.NewDecoder(resp.Body).Decode(&st)
	_ = resp.Body.Close()
	if st.World.Goal != "Build a wiki" || st.Agents[0].Goal != "Write API" {
		t.Fatalf("unexpected goals in state: %+v", st)
	}

	// Admin Exec.
	resp, err = http.Post(ts.URL+"/api/agents/alice/exec", "application/json", bytes.NewBufferString(`{"command":"ls"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST exec failed: %v", err)
	}
	var er sandbox.ExecResult
	_ = json.NewDecoder(resp.Body).Decode(&er)
	_ = resp.Body.Close()
	if er.Stdout != "ran: ls" {
		t.Fatalf("unexpected exec output: %+v", er)
	}

	// Admin pause/resume per agent.
	resp, err = http.Post(ts.URL+"/api/agents/alice/pause", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST pause agent failed: %v", err)
	}
	_ = resp.Body.Close()
	if !fc.agentPaused["alice"] {
		t.Fatal("expected alice to be individually paused")
	}
	resp, err = http.Post(ts.URL+"/api/agents/alice/resume", "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST resume agent failed: %v", err)
	}
	_ = resp.Body.Close()
	if fc.agentPaused["alice"] {
		t.Fatal("expected alice to be resumed")
	}

	if fc.agentPaused["alice"] {
		t.Fatal("expected alice to be resumed")
	}

	// Admin budget set & top-up.
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/agents/alice/budget", bytes.NewBufferString(`{"budget_usd":0.5}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT budget failed: %v", err)
	}
	var bst core.AgentState
	_ = json.NewDecoder(resp.Body).Decode(&bst)
	_ = resp.Body.Close()
	if bst.BudgetUSD != 0.5 {
		t.Fatalf("expected budget_usd=0.5, got %v", bst.BudgetUSD)
	}

	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/agents/alice/budget", bytes.NewBufferString(`{"add_usd":0.1}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT top-up failed: %v", err)
	}
	_ = json.NewDecoder(resp.Body).Decode(&bst)
	_ = resp.Body.Close()
	if bst.BudgetUSD < 0.34 {
		t.Fatalf("expected top-up budget_usd=0.35, got %v", bst.BudgetUSD)
	}

	// Setting a world goal with clear_agent_goals=true clears existing agent goals.
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/world/goal", bytes.NewBufferString(`{"goal":"New world task","clear_agent_goals":true}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/world/goal clear_agent_goals failed: %v", err)
	}
	_ = resp.Body.Close()
	resp, err = http.Get(ts.URL + "/api/state")
	if err != nil {
		t.Fatalf("GET /api/state after world goal: %v", err)
	}
	var st2 StateDTO
	_ = json.NewDecoder(resp.Body).Decode(&st2)
	_ = resp.Body.Close()
	if st2.World.Goal != "New world task" || st2.Agents[0].Goal != "" {
		t.Fatalf("expected world goal set and agent goal cleared, got world=%q agent=%q", st2.World.Goal, st2.Agents[0].Goal)
	}

	if err := srv.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestProxyAndHubFileServing(t *testing.T) {
	hubDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(hubDir, "files", "docs"), 0o755); err != nil {
		t.Fatalf("mkdir files: %v", err)
	}
	svg := `<svg xmlns="http://www.w3.org/2000/svg"><rect width="4" height="4"/></svg>`
	if err := os.WriteFile(filepath.Join(hubDir, "files", "pic.svg"), []byte(svg), 0o644); err != nil {
		t.Fatalf("write pic.svg: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hubDir, "files", "docs", "note.md"), []byte("# Hi"), 0o644); err != nil {
		t.Fatalf("write note.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hubDir, "files", "evil.html"), []byte("<script>alert(1)</script>"), 0o644); err != nil {
		t.Fatalf("write evil.html: %v", err)
	}

	upstreamMux := http.NewServeMux()
	upstreamMux.HandleFunc("/hello", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("from-upstream"))
	})
	upstreamMux.HandleFunc("/redir", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/hello", http.StatusFound)
	})
	upstreamSrv := httptest.NewServer(upstreamMux)
	defer upstreamSrv.Close()

	fc := &fakeCtrl{
		agentGoals: make(map[core.AgentID]string),
		hubDir:     hubDir,
		dialFn: func(_ context.Context, _ string, _ int) (net.Conn, error) {
			return net.Dial("tcp", upstreamSrv.Listener.Addr().String())
		},
	}
	srv, err := NewServer(fc)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	defer srv.Close(context.Background())

	// SVG serves with sandbox CSP and nosniff.
	resp, err := http.Get(ts.URL + "/api/hub/files/pic.svg")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET pic.svg failed: %v", err)
	}
	if resp.Header.Get("Content-Type") != "image/svg+xml" || !strings.Contains(resp.Header.Get("Content-Security-Policy"), "sandbox") {
		t.Fatalf("missing SVG security headers: %v", resp.Header)
	}
	_ = resp.Body.Close()

	// Nested markdown file serves cleanly.
	resp, err = http.Get(ts.URL + "/api/hub/files/docs/note.md")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET docs/note.md failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// HTML served safely as text/plain + attachment.
	resp, err = http.Get(ts.URL + "/api/hub/files/evil.html")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET evil.html failed: status=%v err=%v", resp, err)
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") || !strings.Contains(resp.Header.Get("Content-Disposition"), "attachment") {
		t.Fatalf("expected safe plain/attachment headers for evil.html, got %v", resp.Header)
	}
	_ = resp.Body.Close()

	// Traversal rejected.
	resp, err = http.Get(ts.URL + "/api/hub/files/docs/..%2Fpic.svg")
	if err != nil {
		t.Fatalf("GET traversal: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for path traversal, got %d", resp.StatusCode)
	}

	// Org admin endpoints work.
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/org/config", bytes.NewBufferString(`{"enabled":true,"company_name":"Forge Labs","boss_id":"alice"}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/org/config failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	resp, err = http.Post(ts.URL+"/api/org/treasury", "application/json", bytes.NewBufferString(`{"add_usd":0.5,"note":"Seed"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/org/treasury failed: status=%v err=%v", resp, err)
	}
	var org core.OrgState
	_ = json.NewDecoder(resp.Body).Decode(&org)
	_ = resp.Body.Close()
	if !org.Enabled || org.CompanyName != "Forge Labs" || org.TreasuryUSD != 0.5 {
		t.Fatalf("unexpected org state: %+v", org)
	}

	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/org/members/alice", bytes.NewBufferString(`{"title":"CEO","level":"exec"}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/org/members/alice failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Forge admin endpoints work.
	resp, err = http.Post(ts.URL+"/api/forge/promote", "application/json", bytes.NewBufferString(`{"checkpoint":"v1","reason":"demo"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/forge/promote failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()
	resp, err = http.Post(ts.URL+"/api/forge/chat", "application/json", bytes.NewBufferString(`{"checkpoint":"v1","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/forge/chat failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()
	resp, err = http.Get(ts.URL + "/api/forge/plots/v1-loss.svg")
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "image/svg+xml" {
		t.Fatalf("GET /api/forge/plots/v1-loss.svg failed: status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Agent service proxy strips prefix and sets sandbox CSP.
	resp, err = http.Get(ts.URL + "/proxy/service/alice/8080/hello")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("proxy service failed: status=%v err=%v", resp, err)
	}
	if !strings.Contains(resp.Header.Get("Content-Security-Policy"), "sandbox") {
		t.Fatalf("expected sandbox CSP on proxied agent service, got %q", resp.Header.Get("Content-Security-Policy"))
	}
	var buf [64]byte
	n, _ := resp.Body.Read(buf[:])
	_ = resp.Body.Close()
	if string(buf[:n]) != "from-upstream" {
		t.Fatalf("unexpected proxy body: %q", string(buf[:n]))
	}

	// Redirect Location header rewritten under prefix.
	noRedir := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err = noRedir.Get(ts.URL + "/proxy/hub/redir")
	if err != nil {
		t.Fatalf("proxy hub redir: %v", err)
	}
	_ = resp.Body.Close()
	if loc := resp.Header.Get("Location"); loc != "/proxy/hub/hello" {
		t.Fatalf("expected rewritten Location /proxy/hub/hello, got %q", loc)
	}
}

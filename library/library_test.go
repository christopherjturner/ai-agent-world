package library

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/proto"
)

func TestStripGutenbergBoilerplate(t *testing.T) {
	in := "\xef\xbb\xbfHeader preamble\r\n*** START OF THE PROJECT GUTENBERG EBOOK FRANKENSTEIN ***\r\n\r\nChapter 1\r\nHello world.\r\n\r\n*** END OF THE PROJECT GUTENBERG EBOOK FRANKENSTEIN ***\r\nFooter license"
	got := StripGutenbergBoilerplate(in)
	if got != "Chapter 1\nHello world." {
		t.Fatalf("unexpected stripped text: %q", got)
	}

	older := "Preamble\n*** START OF THIS PROJECT GUTENBERG EBOOK SAMPLE ***\nBody text.\n*** END OF THIS PROJECT GUTENBERG EBOOK SAMPLE ***\nEnd."
	if got2 := StripGutenbergBoilerplate(older); got2 != "Body text." {
		t.Fatalf("unexpected stripped text (THIS variant): %q", got2)
	}

	plain := "  Just plain text without markers.  "
	if got3 := StripGutenbergBoilerplate(plain); got3 != "Just plain text without markers." {
		t.Fatalf("expected trimmed plain text, got %q", got3)
	}
}

func TestLibrarySearchFetchCacheReloadAndBridge(t *testing.T) {
	var gutenbergHits atomic.Int32
	var tsURL string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /books", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": []map[string]any{{
				"id":             1342,
				"title":          "Pride and Prejudice",
				"authors":        []map[string]string{{"name": "Austen, Jane"}},
				"languages":      []string{"en"},
				"download_count": 50000,
			}},
		})
	})
	mux.HandleFunc("GET /books/1342", func(w http.ResponseWriter, _ *http.Request) {
		gutenbergHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":        1342,
			"title":     "Pride and Prejudice",
			"authors":   []map[string]string{{"name": "Austen, Jane"}},
			"languages": []string{"en"},
			"formats": map[string]string{
				"text/plain; charset=utf-8": tsURL + "/cache/epub/1342/pg1342.txt",
			},
		})
	})
	mux.HandleFunc("GET /cache/epub/1342/pg1342.txt", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("Header\n*** START OF THE PROJECT GUTENBERG EBOOK PRIDE AND PREJUDICE ***\nIt is a truth universally acknowledged.\n*** END OF THE PROJECT GUTENBERG EBOOK PRIDE AND PREJUDICE ***\nFooter"))
	})
	mux.HandleFunc("GET /w/api.php", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list") == "search" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"query": map[string]any{
					"search": []map[string]any{{
						"pageid":  42,
						"title":   "Go (programming language)",
						"snippet": "<span>Go</span> is a programming language.",
					}},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"query": map[string]any{
				"pages": map[string]any{
					"42": map[string]any{
						"title":   "Go (programming language)",
						"extract": "Go is a statically typed, compiled language.",
					},
				},
			},
		})
	})
	mux.HandleFunc("GET /rfc/rfc9110.txt", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("Internet Engineering Task Force (IETF)\nRequest for Comments: 9110\n\nHTTP Semantics\n\nAbstract\nThis document describes HTTP."))
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()
	tsURL = ts.URL

	dir := t.TempDir()
	var events []string
	svc, err := NewService(Options{
		Config: config.LibraryConfig{
			Enabled:         true,
			Sources:         []string{"gutenberg", "wikipedia", "rfc"},
			MaxBooks:        10,
			MaxBookBytes:    4096,
			RateLimitPerMin: 20,
			TimeoutSec:      5,
		},
		DataDir: dir,
		Endpoints: SourceEndpoints{
			GutendexBaseURL:  ts.URL,
			GutenbergBaseURL: ts.URL,
			WikipediaBaseURL: ts.URL,
			RFCBaseURL:       ts.URL,
			AllowCustomHosts: true,
		},
		OnEvent: func(_ core.AgentID, _, summary string, _ map[string]any) {
			events = append(events, summary)
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	ctx := context.Background()
	// Search Gutenberg.
	res, err := svc.Search(ctx, "gutenberg", "pride", "en", 5)
	if err != nil || len(res) != 1 || res[0].SourceID != "1342" {
		t.Fatalf("unexpected gutenberg search: res=%+v err=%v", res, err)
	}

	// Fetch Gutenberg book twice: second call hits cache without upstream call.
	meta1, err := svc.Fetch(ctx, "data-eng", "DataEng", FetchRequest{GutenbergID: 1342})
	if err != nil || meta1.Cached || !meta1.StrippedBoilerplate || meta1.URL != "/library/gutenberg-1342.txt" {
		t.Fatalf("unexpected first gutenberg fetch: meta=%+v err=%v", meta1, err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, meta1.Filename))
	if err != nil || strings.TrimSpace(string(raw)) != "It is a truth universally acknowledged." {
		t.Fatalf("unexpected saved gutenberg file: err=%v raw=%q", err, string(raw))
	}
	meta2, err := svc.Fetch(ctx, "qa", "QA", FetchRequest{Source: "gutenberg", ID: "1342"})
	if err != nil || !meta2.Cached || gutenbergHits.Load() != 1 {
		t.Fatalf("expected cached hit without upstream call: meta=%+v err=%v hits=%d", meta2, err, gutenbergHits.Load())
	}

	// Search & fetch Wikipedia.
	wres, err := svc.Search(ctx, "wikipedia", "go lang", "", 5)
	if err != nil || len(wres) != 1 || strings.Contains(wres[0].Snippet, "<span>") {
		t.Fatalf("unexpected wikipedia search: res=%+v err=%v", wres, err)
	}
	wmeta, err := svc.Fetch(ctx, "ml-lead", "MLLead", FetchRequest{Source: "wikipedia", Title: "Go (programming language)"})
	if err != nil || !strings.HasPrefix(wmeta.ID, "wikipedia-") {
		t.Fatalf("unexpected wikipedia fetch: meta=%+v err=%v", wmeta, err)
	}

	// Fetch RFC with prefix.
	rmeta, err := svc.Fetch(ctx, "qa", "QA", FetchRequest{Source: "rfc", ID: "rfc9110"})
	if err != nil || rmeta.ID != "rfc-9110" || !strings.Contains(rmeta.Title, "HTTP Semantics") {
		t.Fatalf("unexpected rfc fetch: meta=%+v err=%v", rmeta, err)
	}
	if _, err := svc.Fetch(ctx, "qa", "QA", FetchRequest{Source: "rfc", ID: "../etc/passwd"}); err == nil {
		t.Fatal("expected invalid RFC id rejection")
	}

	// Reload from disk preserves index.
	svc2, err := NewService(Options{Config: config.LibraryConfig{Enabled: true}, DataDir: dir})
	if err != nil {
		t.Fatalf("NewService reload: %v", err)
	}
	if len(svc2.ListBooks("")) != 3 {
		t.Fatalf("expected 3 books reloaded, got %d", len(svc2.ListBooks("")))
	}
	if len(events) != 3 {
		t.Fatalf("expected 3 fetch events, got %d", len(events))
	}

	// Bridge endpoints.
	callBridge := func(method, path string, body []byte) proto.Frame {
		var out proto.Frame
		svc.HandleBridgeRequest(ctx, "", proto.Frame{
			ID:      1,
			Kind:    proto.FrameRequest,
			Method:  method,
			Path:    path,
			Headers: map[string]string{"X-Agent-ID": "qa", "X-Agent-Name": "QA"},
			Body:    body,
		}, func(f proto.Frame) error {
			out = f
			return nil
		})
		return out
	}

	if fr := callBridge(http.MethodGet, "/api/library/status", nil); fr.Status != 200 || !strings.Contains(string(fr.Body), `"books_count":3`) {
		t.Fatalf("unexpected status frame: %d %s", fr.Status, string(fr.Body))
	}
	if fr := callBridge(http.MethodGet, "/api/library/books?source=rfc", nil); fr.Status != 200 || !strings.Contains(string(fr.Body), `"rfc-9110"`) {
		t.Fatalf("unexpected books frame: %d %s", fr.Status, string(fr.Body))
	}
	if fr := callBridge(http.MethodGet, "/api/library/books/gutenberg-1342", nil); fr.Status != 200 || !strings.Contains(string(fr.Body), "Pride and Prejudice") {
		t.Fatalf("unexpected book detail frame: %d %s", fr.Status, string(fr.Body))
	}
	if fr := callBridge(http.MethodPost, "/api/library/fetch", []byte(`{"source":"gutenberg","id":"1342"}`)); fr.Status != 200 || !strings.Contains(string(fr.Body), `"cached":true`) {
		t.Fatalf("unexpected cached bridge fetch: %d %s", fr.Status, string(fr.Body))
	}
	if fr := callBridge(http.MethodGet, "/api/library/search?source=rfc&q=http", nil); fr.Status != 400 {
		t.Fatalf("expected 400 for rfc search, got %d %s", fr.Status, string(fr.Body))
	}
}

func TestLibraryLimitsAllowlistAndSSRFGuard(t *testing.T) {
	// Reject unallowlisted redirect host/scheme when AllowCustomHosts is false.
	client := newSafeHTTPClient(0, false)
	if err := checkAllowedURL(mustParseURL(t, "http://www.gutenberg.org/cache/epub/1/pg1.txt")); err == nil {
		t.Fatal("expected http scheme to be rejected")
	}
	if err := checkAllowedURL(mustParseURL(t, "https://evil.example/book.txt")); err == nil {
		t.Fatal("expected unallowlisted host to be rejected")
	}
	if err := client.CheckRedirect(&http.Request{URL: mustParseURL(t, "https://evil.example/x")}, []*http.Request{{}}); err == nil {
		t.Fatal("expected redirect to unallowlisted host to be rejected")
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rfc/rfc1.txt" {
			_, _ = w.Write([]byte(strings.Repeat("A", 128)))
			return
		}
		_, _ = w.Write([]byte("short rfc"))
	}))
	defer ts.Close()

	svc, err := NewService(Options{
		Config: config.LibraryConfig{
			Enabled:         true,
			Sources:         []string{"rfc"},
			MaxBooks:        1,
			MaxBookBytes:    64,
			RateLimitPerMin: 1,
		},
		DataDir: t.TempDir(),
		Endpoints: SourceEndpoints{
			RFCBaseURL:       ts.URL,
			AllowCustomHosts: true,
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	ctx := context.Background()
	if _, err := svc.Fetch(ctx, "a", "A", FetchRequest{Source: "gutenberg", ID: "1"}); err == nil {
		t.Fatal("expected disabled source rejection")
	}
	if _, err := svc.Fetch(ctx, "a", "A", FetchRequest{Source: "rfc", ID: "1"}); err == nil || !strings.Contains(err.Error(), "max_book_bytes") {
		t.Fatalf("expected max_book_bytes error, got %v", err)
	}
	// Rate limit hit (1 req/min consumed by RFC 1 attempt).
	if _, err := svc.Fetch(ctx, "a", "A", FetchRequest{Source: "rfc", ID: "2"}); err == nil || !strings.Contains(err.Error(), "rate limit") {
		t.Fatalf("expected rate limit error, got %v", err)
	}
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url %q: %v", raw, err)
	}
	return u
}

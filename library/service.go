package library

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"ai-agent-world/config"
	"ai-agent-world/core"
	"ai-agent-world/proto"
)

const (
	defaultMaxBooks        = 100
	defaultMaxBookBytes    = 10 << 20 // 10 MiB
	defaultRateLimitPerMin = 10
	defaultTimeoutSec      = 30
	defaultSearchLimit     = 10
	maxSearchLimit         = 25
)

// BookMeta describes a fetched plain-text book/document stored in Hub /data/library/.
type BookMeta struct {
	ID                  string    `json:"id"`
	Filename            string    `json:"filename"`
	Source              string    `json:"source"`
	SourceID            string    `json:"source_id"`
	Title               string    `json:"title"`
	Authors             []string  `json:"authors,omitempty"`
	Language            string    `json:"language,omitempty"`
	Bytes               int64     `json:"bytes"`
	URL                 string    `json:"url"`
	StrippedBoilerplate bool      `json:"stripped_boilerplate,omitempty"`
	FetchedBy           string    `json:"fetched_by,omitempty"`
	FetchedAt           time.Time `json:"fetched_at"`
	Cached              bool      `json:"cached,omitempty"`
}

// SearchResult represents a candidate book or article returned by a source search.
type SearchResult struct {
	Source        string   `json:"source"`
	SourceID      string   `json:"source_id"`
	Title         string   `json:"title"`
	Authors       []string `json:"authors,omitempty"`
	Languages     []string `json:"languages,omitempty"`
	Subjects      []string `json:"subjects,omitempty"`
	DownloadCount int      `json:"download_count,omitempty"`
	Snippet       string   `json:"snippet,omitempty"`
}

// FetchRequest requests a plain-text copy of a book/document from an allowlisted source.
type FetchRequest struct {
	Source           string `json:"source"`
	ID               string `json:"id"`
	GutenbergID      int    `json:"gutenberg_id"`
	Title            string `json:"title"`
	Query            string `json:"query"`
	Language         string `json:"language"`
	StripBoilerplate *bool  `json:"strip_boilerplate"`
}

// Status reports Library configuration and cache usage.
type Status struct {
	Enabled         bool     `json:"enabled"`
	Sources         []string `json:"sources"`
	BooksCount      int      `json:"books_count"`
	MaxBooks        int      `json:"max_books"`
	MaxBookBytes    int64    `json:"max_book_bytes"`
	RateLimitPerMin int      `json:"rate_limit_per_min"`
}

// Options configures a Library Service.
type Options struct {
	Config     config.LibraryConfig
	DataDir    string
	HTTPClient *http.Client
	Endpoints  SourceEndpoints
	OnEvent    func(actorID core.AgentID, actorName, summary string, data map[string]any)
}

// Service fetches, cleans, caches, and indexes plain-text corpora from allowlisted sources.
type Service struct {
	cfg          config.LibraryConfig
	dataDir      string
	maxBooks     int
	maxBookBytes int64
	ratePerMin   int
	sources      map[string]bool
	sourceList   []string
	client       *http.Client
	endpoints    SourceEndpoints
	onEvent      func(actorID core.AgentID, actorName, summary string, data map[string]any)

	mu          sync.Mutex
	books       map[string]BookMeta
	rateBuckets []time.Time
}

// NewService constructs a Library Service backed by DataDir.
func NewService(opts Options) (*Service, error) {
	if strings.TrimSpace(opts.DataDir) == "" {
		return nil, fmt.Errorf("library DataDir is required")
	}
	if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir library dir: %w", err)
	}
	maxBooks := opts.Config.MaxBooks
	if maxBooks <= 0 {
		maxBooks = defaultMaxBooks
	}
	maxBookBytes := opts.Config.MaxBookBytes
	if maxBookBytes <= 0 {
		maxBookBytes = defaultMaxBookBytes
	}
	ratePerMin := opts.Config.RateLimitPerMin
	if ratePerMin <= 0 {
		ratePerMin = defaultRateLimitPerMin
	}
	timeoutSec := opts.Config.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = defaultTimeoutSec
	}

	rawSources := opts.Config.Sources
	if len(rawSources) == 0 {
		rawSources = []string{"gutenberg", "wikipedia", "rfc"}
	}
	srcMap := make(map[string]bool, len(rawSources))
	srcList := make([]string, 0, len(rawSources))
	for _, raw := range rawSources {
		s := strings.ToLower(strings.TrimSpace(raw))
		switch s {
		case "gutenberg", "wikipedia", "rfc":
			if !srcMap[s] {
				srcMap[s] = true
				srcList = append(srcList, s)
			}
		default:
			return nil, fmt.Errorf("unsupported library source %q", raw)
		}
	}
	sort.Strings(srcList)

	endpoints := opts.Endpoints.withDefaults()
	client := opts.HTTPClient
	if client == nil {
		client = newSafeHTTPClient(time.Duration(timeoutSec)*time.Second, endpoints.AllowCustomHosts)
	}

	svc := &Service{
		cfg:          opts.Config,
		dataDir:      opts.DataDir,
		maxBooks:     maxBooks,
		maxBookBytes: maxBookBytes,
		ratePerMin:   ratePerMin,
		sources:      srcMap,
		sourceList:   srcList,
		client:       client,
		endpoints:    endpoints,
		onEvent:      opts.OnEvent,
		books:        make(map[string]BookMeta),
	}
	svc.loadIndex()
	return svc, nil
}

func (s *Service) indexPath() string {
	return filepath.Join(s.dataDir, "index.json")
}

func (s *Service) loadIndex() {
	raw, err := os.ReadFile(s.indexPath())
	if err != nil {
		return
	}
	var items []BookMeta
	if err := json.Unmarshal(raw, &items); err != nil {
		return
	}
	for _, b := range items {
		if b.ID == "" || b.Filename == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(s.dataDir, b.Filename)); err != nil {
			continue
		}
		b.Cached = false
		s.books[b.ID] = b
	}
}

func (s *Service) saveIndexLocked() error {
	items := s.sortedBooksLocked("")
	data, err := json.MarshalIndent(items, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return writeFileAtomic(s.dataDir, "index.json", data)
}

func (s *Service) sortedBooksLocked(sourceFilter string) []BookMeta {
	out := make([]BookMeta, 0, len(s.books))
	for _, b := range s.books {
		if sourceFilter != "" && strings.ToLower(b.Source) != sourceFilter {
			continue
		}
		cp := b
		if len(b.Authors) > 0 {
			cp.Authors = append([]string(nil), b.Authors...)
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// Status returns current Library configuration and cached book count.
func (s *Service) Status() Status {
	s.mu.Lock()
	count := len(s.books)
	s.mu.Unlock()
	return Status{
		Enabled:         s.cfg.Enabled,
		Sources:         append([]string(nil), s.sourceList...),
		BooksCount:      count,
		MaxBooks:        s.maxBooks,
		MaxBookBytes:    s.maxBookBytes,
		RateLimitPerMin: s.ratePerMin,
	}
}

// ListBooks returns cached books, optionally filtered by source.
func (s *Service) ListBooks(sourceFilter string) []BookMeta {
	sf := strings.ToLower(strings.TrimSpace(sourceFilter))
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sortedBooksLocked(sf)
}

// GetBook looks up a cached book by ID.
func (s *Service) GetBook(id string) (BookMeta, bool) {
	id = strings.ToLower(strings.TrimSpace(id))
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.books[id]
	if !ok {
		return BookMeta{}, false
	}
	if len(b.Authors) > 0 {
		b.Authors = append([]string(nil), b.Authors...)
	}
	return b, true
}

func (s *Service) checkRateLimit() error {
	now := time.Now().UTC()
	cutoff := now.Add(-time.Minute)
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.rateBuckets[:0]
	for _, ts := range s.rateBuckets {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= s.ratePerMin {
		s.rateBuckets = kept
		return fmt.Errorf("library rate limit exceeded (%d requests/minute)", s.ratePerMin)
	}
	kept = append(kept, now)
	s.rateBuckets = kept
	return nil
}

// Search queries an allowlisted source for matching books or articles.
func (s *Service) Search(ctx context.Context, source, query, lang string, limit int) ([]SearchResult, error) {
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "gutenberg"
	}
	if !s.sources[src] {
		return nil, fmt.Errorf("source %q is not enabled (allowed: %s)", src, strings.Join(s.sourceList, ", "))
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, fmt.Errorf("search query 'q' is required")
	}
	if limit <= 0 {
		limit = defaultSearchLimit
	}
	if limit > maxSearchLimit {
		limit = maxSearchLimit
	}
	if err := s.checkRateLimit(); err != nil {
		return nil, err
	}

	switch src {
	case "gutenberg":
		if strings.TrimSpace(lang) == "" {
			lang = "en"
		}
		return s.searchGutenberg(ctx, query, lang, limit)
	case "wikipedia":
		return s.searchWikipedia(ctx, query, limit)
	case "rfc":
		return nil, fmt.Errorf("rfc source does not support search; fetch directly with POST /api/library/fetch {\"source\":\"rfc\",\"id\":\"9110\"}")
	default:
		return nil, fmt.Errorf("unsupported source %q", src)
	}
}

// Fetch retrieves, cleans, and caches a plain-text copy from an allowlisted source.
// Cached books return immediately with Cached=true without hitting the network or rate limit.
func (s *Service) Fetch(ctx context.Context, actorID core.AgentID, actorName string, req FetchRequest) (BookMeta, error) {
	if actorName == "" {
		actorName = string(actorID)
	}
	if actorName == "" {
		actorName = "anonymous"
	}

	src := strings.ToLower(strings.TrimSpace(req.Source))
	if src == "" {
		src = "gutenberg"
	}
	if !s.sources[src] {
		return BookMeta{}, fmt.Errorf("source %q is not enabled (allowed: %s)", src, strings.Join(s.sourceList, ", "))
	}

	stripBoilerplate := true
	if req.StripBoilerplate != nil {
		stripBoilerplate = *req.StripBoilerplate
	}

	id := strings.TrimSpace(req.ID)
	if id == "" && src == "gutenberg" && req.GutenbergID > 0 {
		id = strconv.Itoa(req.GutenbergID)
	}
	if id == "" && src == "wikipedia" && strings.TrimSpace(req.Title) != "" {
		id = strings.TrimSpace(req.Title)
	}

	// If no direct ID was provided, resolve via search when query is given.
	if id == "" && strings.TrimSpace(req.Query) != "" {
		lang := strings.TrimSpace(req.Language)
		if lang == "" {
			lang = "en"
		}
		results, err := s.Search(ctx, src, req.Query, lang, 1)
		if err != nil {
			return BookMeta{}, err
		}
		if len(results) == 0 {
			return BookMeta{}, fmt.Errorf("no %s results found for %q", src, req.Query)
		}
		id = results[0].SourceID
	}
	if id == "" {
		return BookMeta{}, fmt.Errorf("provide 'id' (or 'gutenberg_id' / 'title' / 'query')")
	}

	// Check cache before rate-limit or outbound network call.
	var cacheKey string
	switch src {
	case "gutenberg":
		if !digitsOnlyRe.MatchString(id) || len(id) > 8 {
			return BookMeta{}, fmt.Errorf("invalid gutenberg book id %q (expected digits)", id)
		}
		cacheKey = "gutenberg-" + id
	case "wikipedia":
		cacheKey = wikipediaBookID(id)
	case "rfc":
		num, err := normalizeRFCID(id)
		if err != nil {
			return BookMeta{}, err
		}
		id = num
		cacheKey = "rfc-" + num
	}

	s.mu.Lock()
	if existing, ok := s.books[cacheKey]; ok {
		if _, statErr := os.Stat(filepath.Join(s.dataDir, existing.Filename)); statErr == nil {
			existing.Cached = true
			if len(existing.Authors) > 0 {
				existing.Authors = append([]string(nil), existing.Authors...)
			}
			s.mu.Unlock()
			return existing, nil
		}
	}
	atLimit := len(s.books) >= s.maxBooks
	s.mu.Unlock()

	if atLimit {
		return BookMeta{}, fmt.Errorf("library limit reached (%d books)", s.maxBooks)
	}
	if err := s.checkRateLimit(); err != nil {
		return BookMeta{}, err
	}

	var meta BookMeta
	var content []byte
	var err error
	switch src {
	case "gutenberg":
		meta, content, err = s.fetchGutenberg(ctx, id, stripBoilerplate)
	case "wikipedia":
		meta, content, err = s.fetchWikipedia(ctx, id)
	case "rfc":
		meta, content, err = s.fetchRFC(ctx, id)
	default:
		return BookMeta{}, fmt.Errorf("unsupported source %q", src)
	}
	if err != nil {
		return BookMeta{}, err
	}

	// Check again if a resolved redirect title (e.g. Wikipedia) is already cached.
	s.mu.Lock()
	if existing, ok := s.books[meta.ID]; ok {
		if _, statErr := os.Stat(filepath.Join(s.dataDir, existing.Filename)); statErr == nil {
			existing.Cached = true
			if len(existing.Authors) > 0 {
				existing.Authors = append([]string(nil), existing.Authors...)
			}
			s.mu.Unlock()
			return existing, nil
		}
	}
	if len(s.books) >= s.maxBooks {
		s.mu.Unlock()
		return BookMeta{}, fmt.Errorf("library limit reached (%d books)", s.maxBooks)
	}
	s.mu.Unlock()

	data := copyBytes(content)
	if err := writeFileAtomic(s.dataDir, meta.Filename, data); err != nil {
		return BookMeta{}, fmt.Errorf("save book file: %w", err)
	}
	meta.Bytes = int64(len(data))
	meta.URL = "/library/" + meta.Filename
	meta.FetchedBy = actorName
	meta.FetchedAt = time.Now().UTC()
	meta.Cached = false

	s.mu.Lock()
	s.books[meta.ID] = meta
	if err := s.saveIndexLocked(); err != nil {
		s.mu.Unlock()
		return BookMeta{}, fmt.Errorf("save library index: %w", err)
	}
	cp := meta
	if len(meta.Authors) > 0 {
		cp.Authors = append([]string(nil), meta.Authors...)
	}
	s.mu.Unlock()

	if s.onEvent != nil {
		s.onEvent(actorID, actorName, fmt.Sprintf("fetched %s (%s, %d bytes) -> %s", meta.Title, meta.Source, meta.Bytes, meta.URL), map[string]any{
			"id":        meta.ID,
			"source":    meta.Source,
			"source_id": meta.SourceID,
			"title":     meta.Title,
			"bytes":     meta.Bytes,
			"url":       meta.URL,
		})
	}
	return cp, nil
}

// HandleBridgeRequest serves /api/library/* HTTP requests proxied from Hub via wmsg-bridge.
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
	case req.Method == http.MethodGet && path == "/api/library/status":
		sendJSON(http.StatusOK, s.Status())

	case req.Method == http.MethodGet && path == "/api/library/search":
		src := ""
		q := ""
		lang := ""
		limit := 0
		if query != nil {
			src = query.Get("source")
			q = query.Get("q")
			if q == "" {
				q = query.Get("query")
			}
			lang = query.Get("lang")
			limit, _ = strconv.Atoi(query.Get("limit"))
		}
		results, err := s.Search(ctx, src, q, lang, limit)
		if err != nil {
			code := http.StatusBadRequest
			if strings.Contains(err.Error(), "rate limit") {
				code = http.StatusTooManyRequests
			}
			sendErr(code, err.Error())
			return
		}
		sendJSON(http.StatusOK, map[string]any{"results": results})

	case req.Method == http.MethodPost && path == "/api/library/fetch":
		var body FetchRequest
		if err := json.Unmarshal(req.Body, &body); err != nil {
			sendErr(http.StatusBadRequest, "invalid JSON")
			return
		}
		meta, err := s.Fetch(ctx, actorID, actorName, body)
		if err != nil {
			code := http.StatusBadRequest
			switch {
			case strings.Contains(err.Error(), "rate limit"):
				code = http.StatusTooManyRequests
			case strings.Contains(err.Error(), "not found"):
				code = http.StatusNotFound
			case strings.Contains(err.Error(), "library limit"):
				code = http.StatusConflict
			}
			sendErr(code, err.Error())
			return
		}
		status := http.StatusCreated
		if meta.Cached {
			status = http.StatusOK
		}
		sendJSON(status, meta)

	case req.Method == http.MethodGet && path == "/api/library/books":
		sf := ""
		if query != nil {
			sf = query.Get("source")
		}
		sendJSON(http.StatusOK, map[string]any{"books": s.ListBooks(sf)})

	case req.Method == http.MethodGet && strings.HasPrefix(path, "/api/library/books/"):
		id := strings.TrimPrefix(path, "/api/library/books/")
		meta, ok := s.GetBook(id)
		if !ok {
			sendErr(http.StatusNotFound, "book not found")
			return
		}
		sendJSON(http.StatusOK, meta)

	default:
		sendErr(http.StatusNotFound, "unknown library endpoint")
	}
}

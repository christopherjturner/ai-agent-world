package library

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"ai-agent-world/core"
)

const (
	defaultGutendexBaseURL  = "https://gutendex.com"
	defaultGutenbergBaseURL = "https://www.gutenberg.org"
	defaultWikipediaBaseURL = "https://en.wikipedia.org"
	defaultRFCBaseURL       = "https://www.rfc-editor.org"
	libraryUserAgent        = "ai-agent-world-library/1.0 (text-only public corpus fetcher)"
	maxRedirects            = 5
)

var (
	allowedHosts = map[string]bool{
		"gutendex.com":       true,
		"gutenberg.org":      true,
		"www.gutenberg.org":  true,
		"en.wikipedia.org":   true,
		"rfc-editor.org":     true,
		"www.rfc-editor.org": true,
	}
	gutenbergStartRe = regexp.MustCompile(`(?im)^\*{3}\s*START OF (?:THE|THIS) PROJECT GUTENBERG EBOOK[^\r\n]*\*{3}[ \t]*\r?$`)
	gutenbergEndRe   = regexp.MustCompile(`(?im)^\*{3}\s*END OF (?:THE|THIS) PROJECT GUTENBERG EBOOK[^\r\n]*\*{3}[ \t]*\r?$`)
	digitsOnlyRe     = regexp.MustCompile(`^\d+$`)
	htmlTagRe        = regexp.MustCompile(`<[^>]+>`)
)

// SourceEndpoints allows overriding upstream base URLs (e.g. for offline httptest servers).
type SourceEndpoints struct {
	GutendexBaseURL  string
	GutenbergBaseURL string
	WikipediaBaseURL string
	RFCBaseURL       string
	AllowCustomHosts bool
}

func (e SourceEndpoints) withDefaults() SourceEndpoints {
	if strings.TrimSpace(e.GutendexBaseURL) == "" {
		e.GutendexBaseURL = defaultGutendexBaseURL
	}
	if strings.TrimSpace(e.GutenbergBaseURL) == "" {
		e.GutenbergBaseURL = defaultGutenbergBaseURL
	}
	if strings.TrimSpace(e.WikipediaBaseURL) == "" {
		e.WikipediaBaseURL = defaultWikipediaBaseURL
	}
	if strings.TrimSpace(e.RFCBaseURL) == "" {
		e.RFCBaseURL = defaultRFCBaseURL
	}
	e.GutendexBaseURL = strings.TrimRight(e.GutendexBaseURL, "/")
	e.GutenbergBaseURL = strings.TrimRight(e.GutenbergBaseURL, "/")
	e.WikipediaBaseURL = strings.TrimRight(e.WikipediaBaseURL, "/")
	e.RFCBaseURL = strings.TrimRight(e.RFCBaseURL, "/")
	return e
}

func newSafeHTTPClient(timeout time.Duration, allowCustomHosts bool) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxRedirects {
				return errors.New("too many redirects")
			}
			if !allowCustomHosts {
				if err := checkAllowedURL(req.URL); err != nil {
					return err
				}
			}
			req.Header.Set("User-Agent", libraryUserAgent)
			return nil
		},
	}
}

func checkAllowedURL(u *url.URL) error {
	if u == nil {
		return errors.New("empty URL")
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return fmt.Errorf("disallowed scheme %q (only https is permitted)", u.Scheme)
	}
	host := strings.ToLower(u.Hostname())
	if !allowedHosts[host] {
		return fmt.Errorf("disallowed host %q", host)
	}
	return nil
}

func (s *Service) doGET(ctx context.Context, rawURL string, maxBytes int64) ([]byte, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", err)
	}
	if !s.endpoints.AllowCustomHosts {
		if err := checkAllowedURL(u); err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", libraryUserAgent)
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, errNotFound
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("upstream returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("document exceeds max_book_bytes (%d bytes)", maxBytes)
	}
	return data, nil
}

var errNotFound = errors.New("not found")

// StripGutenbergBoilerplate removes standard Project Gutenberg header and footer boilerplate.
// Returns trimmed original text if markers are absent.
func StripGutenbergBoilerplate(text string) string {
	norm := normalizeText(text)
	startLoc := gutenbergStartRe.FindStringIndex(norm)
	if startLoc != nil {
		norm = norm[startLoc[1]:]
	}
	endLoc := gutenbergEndRe.FindStringIndex(norm)
	if endLoc != nil {
		norm = norm[:endLoc[0]]
	}
	return strings.TrimSpace(norm)
}

func normalizeText(raw string) string {
	raw = strings.TrimPrefix(raw, "\xef\xbb\xbf")
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.ReplaceAll(raw, "\r", "\n")
	return raw
}

type gutendexPerson struct {
	Name string `json:"name"`
}

type gutendexBook struct {
	ID            int               `json:"id"`
	Title         string            `json:"title"`
	Authors       []gutendexPerson  `json:"authors"`
	Languages     []string          `json:"languages"`
	Subjects      []string          `json:"subjects"`
	Formats       map[string]string `json:"formats"`
	DownloadCount int               `json:"download_count"`
}

func (s *Service) searchGutenberg(ctx context.Context, query, lang string, limit int) ([]SearchResult, error) {
	q := url.Values{}
	q.Set("search", query)
	if strings.TrimSpace(lang) != "" {
		q.Set("languages", strings.TrimSpace(lang))
	}
	raw, err := s.doGET(ctx, s.endpoints.GutendexBaseURL+"/books?"+q.Encode(), 4<<20)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Results []gutendexBook `json:"results"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("decode gutendex search: %w", err)
	}
	out := make([]SearchResult, 0, min(limit, len(resp.Results)))
	for _, b := range resp.Results {
		if len(out) >= limit {
			break
		}
		authors := make([]string, 0, len(b.Authors))
		for _, a := range b.Authors {
			if n := strings.TrimSpace(a.Name); n != "" {
				authors = append(authors, n)
			}
		}
		out = append(out, SearchResult{
			Source:        "gutenberg",
			SourceID:      strconv.Itoa(b.ID),
			Title:         strings.TrimSpace(b.Title),
			Authors:       authors,
			Languages:     b.Languages,
			Subjects:      b.Subjects,
			DownloadCount: b.DownloadCount,
		})
	}
	return out, nil
}

func (s *Service) fetchGutenberg(ctx context.Context, id string, stripBoilerplate bool) (BookMeta, []byte, error) {
	id = strings.TrimSpace(id)
	if !digitsOnlyRe.MatchString(id) || len(id) > 8 {
		return BookMeta{}, nil, fmt.Errorf("invalid gutenberg book id %q (expected digits)", id)
	}
	metaRaw, err := s.doGET(ctx, s.endpoints.GutendexBaseURL+"/books/"+id, 1<<20)
	if err != nil {
		if errors.Is(err, errNotFound) {
			return BookMeta{}, nil, fmt.Errorf("gutenberg book %s not found", id)
		}
		return BookMeta{}, nil, err
	}
	var b gutendexBook
	if err := json.Unmarshal(metaRaw, &b); err != nil {
		return BookMeta{}, nil, fmt.Errorf("decode gutendex book: %w", err)
	}

	textURL := s.pickGutenbergTextURL(b.Formats, id)
	textRaw, err := s.doGET(ctx, textURL, s.maxBookBytes)
	if err != nil {
		if errors.Is(err, errNotFound) {
			return BookMeta{}, nil, fmt.Errorf("plain-text copy for gutenberg book %s not found", id)
		}
		return BookMeta{}, nil, err
	}

	text := normalizeText(string(textRaw))
	stripped := false
	if stripBoilerplate {
		cleaned := StripGutenbergBoilerplate(text)
		stripped = cleaned != strings.TrimSpace(text)
		text = cleaned
	} else {
		text = strings.TrimSpace(text)
	}
	if text == "" {
		return BookMeta{}, nil, fmt.Errorf("gutenberg book %s text is empty", id)
	}

	authors := make([]string, 0, len(b.Authors))
	for _, a := range b.Authors {
		if n := strings.TrimSpace(a.Name); n != "" {
			authors = append(authors, n)
		}
	}
	lang := "en"
	if len(b.Languages) > 0 && strings.TrimSpace(b.Languages[0]) != "" {
		lang = strings.TrimSpace(b.Languages[0])
	}
	bookID := "gutenberg-" + id
	return BookMeta{
		ID:                  bookID,
		Filename:            bookID + ".txt",
		Source:              "gutenberg",
		SourceID:            id,
		Title:               strings.TrimSpace(b.Title),
		Authors:             authors,
		Language:            lang,
		StrippedBoilerplate: stripped,
	}, []byte(text + "\n"), nil
}

func (s *Service) pickGutenbergTextURL(formats map[string]string, id string) string {
	preferred := []string{
		"text/plain; charset=utf-8",
		"text/plain; charset=us-ascii",
		"text/plain",
	}
	for _, k := range preferred {
		if raw, ok := formats[k]; ok && s.isValidGutenbergTextURL(raw) {
			return strings.TrimSpace(raw)
		}
	}
	for k, raw := range formats {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "text/plain") && s.isValidGutenbergTextURL(raw) {
			return strings.TrimSpace(raw)
		}
	}
	return fmt.Sprintf("%s/cache/epub/%s/pg%s.txt", s.endpoints.GutenbergBaseURL, id, id)
}

func (s *Service) isValidGutenbergTextURL(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasSuffix(strings.ToLower(raw), ".zip") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	if s.endpoints.AllowCustomHosts {
		return u.Scheme == "http" || u.Scheme == "https"
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "gutenberg.org" || host == "www.gutenberg.org"
}

func (s *Service) searchWikipedia(ctx context.Context, query string, limit int) ([]SearchResult, error) {
	q := url.Values{}
	q.Set("action", "query")
	q.Set("list", "search")
	q.Set("srsearch", query)
	q.Set("srlimit", strconv.Itoa(limit))
	q.Set("format", "json")
	raw, err := s.doGET(ctx, s.endpoints.WikipediaBaseURL+"/w/api.php?"+q.Encode(), 2<<20)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Query struct {
			Search []struct {
				PageID  int    `json:"pageid"`
				Title   string `json:"title"`
				Snippet string `json:"snippet"`
			} `json:"search"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("decode wikipedia search: %w", err)
	}
	out := make([]SearchResult, 0, len(resp.Query.Search))
	for _, it := range resp.Query.Search {
		snip := strings.TrimSpace(htmlTagRe.ReplaceAllString(it.Snippet, ""))
		out = append(out, SearchResult{
			Source:    "wikipedia",
			SourceID:  it.Title,
			Title:     it.Title,
			Languages: []string{"en"},
			Snippet:   snip,
		})
	}
	return out, nil
}

func (s *Service) fetchWikipedia(ctx context.Context, title string) (BookMeta, []byte, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		return BookMeta{}, nil, fmt.Errorf("wikipedia title/id is required")
	}
	q := url.Values{}
	q.Set("action", "query")
	q.Set("prop", "extracts")
	q.Set("explaintext", "1")
	q.Set("redirects", "1")
	q.Set("titles", title)
	q.Set("format", "json")
	raw, err := s.doGET(ctx, s.endpoints.WikipediaBaseURL+"/w/api.php?"+q.Encode(), s.maxBookBytes)
	if err != nil {
		return BookMeta{}, nil, err
	}
	var resp struct {
		Query struct {
			Pages map[string]struct {
				Title   string `json:"title"`
				Extract string `json:"extract"`
				Missing *any   `json:"missing"`
			} `json:"pages"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return BookMeta{}, nil, fmt.Errorf("decode wikipedia page: %w", err)
	}
	for pid, page := range resp.Query.Pages {
		if pid == "-1" || page.Missing != nil {
			return BookMeta{}, nil, fmt.Errorf("wikipedia article %q not found", title)
		}
		text := strings.TrimSpace(normalizeText(page.Extract))
		if text == "" {
			return BookMeta{}, nil, fmt.Errorf("wikipedia article %q has no plain-text extract", title)
		}
		resolvedTitle := strings.TrimSpace(page.Title)
		if resolvedTitle == "" {
			resolvedTitle = title
		}
		bookID := wikipediaBookID(resolvedTitle)
		return BookMeta{
			ID:       bookID,
			Filename: bookID + ".txt",
			Source:   "wikipedia",
			SourceID: resolvedTitle,
			Title:    resolvedTitle,
			Language: "en",
		}, []byte(text + "\n"), nil
	}
	return BookMeta{}, nil, fmt.Errorf("wikipedia article %q not found", title)
}

func wikipediaBookID(title string) string {
	slug := core.SlugifyHostname(title)
	if slug == "" {
		slug = "article"
	}
	// Add short hash suffix when title was altered beyond lowercase/space slugging
	// or exceeds safe length so distinct articles never collide.
	cleanSimple := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(title, " ", "-"), "_", "-")))
	needHash := len(title) > 48 || slug != cleanSimple
	if len(slug) > 48 {
		slug = strings.TrimRight(slug[:48], "-")
	}
	if needHash {
		sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(title))))
		slug = slug + "-" + hex.EncodeToString(sum[:])[:6]
	}
	return "wikipedia-" + slug
}

func normalizeRFCID(raw string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(raw))
	id = strings.TrimPrefix(id, "rfc")
	id = strings.TrimLeft(id, "- ")
	if id == "" || len(id) > 6 || !digitsOnlyRe.MatchString(id) {
		return "", fmt.Errorf("invalid RFC id %q (expected digits like 9110 or rfc9110)", raw)
	}
	id = strings.TrimLeft(id, "0")
	if id == "" {
		return "", fmt.Errorf("invalid RFC id %q", raw)
	}
	return id, nil
}

func (s *Service) fetchRFC(ctx context.Context, rawID string) (BookMeta, []byte, error) {
	num, err := normalizeRFCID(rawID)
	if err != nil {
		return BookMeta{}, nil, err
	}
	raw, err := s.doGET(ctx, fmt.Sprintf("%s/rfc/rfc%s.txt", s.endpoints.RFCBaseURL, num), s.maxBookBytes)
	if err != nil {
		if errors.Is(err, errNotFound) {
			return BookMeta{}, nil, fmt.Errorf("RFC %s not found", num)
		}
		return BookMeta{}, nil, err
	}
	text := strings.TrimSpace(normalizeText(string(raw)))
	if text == "" {
		return BookMeta{}, nil, fmt.Errorf("RFC %s text is empty", num)
	}
	title := deriveRFCTitle(num, text)
	bookID := "rfc-" + num
	return BookMeta{
		ID:       bookID,
		Filename: bookID + ".txt",
		Source:   "rfc",
		SourceID: num,
		Title:    title,
		Language: "en",
	}, []byte(text + "\n"), nil
}

func deriveRFCTitle(num, text string) string {
	lines := strings.Split(text, "\n")
	limit := min(len(lines), 40)
	var candidate string
	for _, line := range lines[:limit] {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		// Skip RFC boilerplate header columns/lines that contain double spaces or dates/authors.
		if strings.Contains(trimmed, "   ") ||
			strings.HasPrefix(trimmed, "Internet ") ||
			strings.HasPrefix(trimmed, "Request for Comments:") ||
			strings.HasPrefix(trimmed, "Network Working Group") ||
			strings.HasPrefix(trimmed, "Category:") ||
			strings.HasPrefix(trimmed, "Updates:") ||
			strings.HasPrefix(trimmed, "Obsoletes:") ||
			strings.HasPrefix(trimmed, "ISSN:") {
			continue
		}
		candidate = trimmed
		break
	}
	if candidate == "" || len(candidate) > 120 {
		return "RFC " + num
	}
	return fmt.Sprintf("RFC %s: %s", num, candidate)
}

func writeFileAtomic(dir, filename string, data []byte) error {
	tmp, err := os.CreateTemp(dir, ".lib-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, filepath.Join(dir, filename))
}

func copyBytes(b []byte) []byte {
	return bytes.Clone(b)
}

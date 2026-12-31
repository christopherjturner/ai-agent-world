package control

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var safeFileSegRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

func validHubFilePath(raw string) (string, bool) {
	p := strings.TrimSpace(raw)
	if p == "" || len(p) > 180 {
		return "", false
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "\\") || strings.Contains(p, "..") {
		return "", false
	}
	parts := strings.Split(p, "/")
	if len(parts) == 0 || len(parts) > 6 {
		return "", false
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || !safeFileSegRe.MatchString(seg) {
			return "", false
		}
	}
	return strings.Join(parts, "/"), true
}

func hubFileContentType(path string, data []byte) string {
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

func isActiveHubExt(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".html", ".htm", ".js", ".mjs":
		return true
	default:
		return false
	}
}

func (s *Server) handleHubFile(w http.ResponseWriter, r *http.Request) {
	path, ok := validHubFilePath(r.PathValue("path"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid file path")
		return
	}
	hubDir := s.ctrl.HubDataDir()
	if hubDir == "" {
		writeErr(w, http.StatusNotFound, "hub files unavailable")
		return
	}
	data, err := os.ReadFile(filepath.Join(hubDir, "files", filepath.FromSlash(path)))
	if err != nil {
		writeErr(w, http.StatusNotFound, "file not found")
		return
	}
	ctype := hubFileContentType(path, data)
	if isActiveHubExt(path) {
		ctype = "text/plain; charset=utf-8"
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filepath.Base(path)))
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if strings.EqualFold(filepath.Ext(path), ".svg") {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; sandbox")
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleProxyHub(w http.ResponseWriter, r *http.Request) {
	host := "hub"
	s.serveInternalProxy(w, r, "/proxy/hub", host, 80, false)
}

func (s *Server) handleProxyService(w http.ResponseWriter, r *http.Request) {
	host := strings.TrimSpace(r.PathValue("host"))
	portStr := strings.TrimSpace(r.PathValue("port"))
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 || host == "" {
		writeErr(w, http.StatusBadRequest, "invalid proxy target host/port")
		return
	}
	prefix := "/proxy/service/" + host + "/" + portStr
	s.serveInternalProxy(w, r, prefix, host, port, true)
}

func (s *Server) serveInternalProxy(w http.ResponseWriter, r *http.Request, prefix, host string, port int, sandboxUntrusted bool) {
	target := &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			trimmed := strings.TrimPrefix(pr.In.URL.Path, prefix)
			if trimmed == "" {
				trimmed = "/"
			} else if !strings.HasPrefix(trimmed, "/") {
				trimmed = "/" + trimmed
			}
			pr.Out.URL.Path = trimmed
			pr.Out.URL.RawPath = ""
			pr.Out.Host = target.Host
		},
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return s.ctrl.DialInternal(ctx, host, port)
			},
		},
		ModifyResponse: func(resp *http.Response) error {
			if loc := resp.Header.Get("Location"); strings.HasPrefix(loc, "/") && !strings.HasPrefix(loc, prefix+"/") {
				resp.Header.Set("Location", prefix+loc)
			}
			if sandboxUntrusted {
				resp.Header.Set("Content-Security-Policy", "sandbox allow-scripts allow-forms allow-downloads allow-popups")
				resp.Header.Set("Access-Control-Allow-Origin", "*")
			}
			return nil
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, err error) {
			writeErr(rw, http.StatusBadGateway, "proxy error: "+err.Error())
		},
	}
	proxy.ServeHTTP(w, r)
}

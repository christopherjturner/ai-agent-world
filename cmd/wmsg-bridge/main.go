package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"

	"ai-agent-world/proto"
)

type pendingCall struct {
	ch     chan proto.Frame
	closed atomic.Bool
}

type bridgeClient struct {
	encMu   sync.Mutex
	enc     *json.Encoder
	nextID  atomic.Uint64
	mu      sync.Mutex
	pending map[uint64]*pendingCall
}

func newBridgeClient(w io.Writer) *bridgeClient {
	return &bridgeClient{
		enc:     json.NewEncoder(w),
		pending: make(map[uint64]*pendingCall),
	}
}

func (c *bridgeClient) send(f proto.Frame) error {
	c.encMu.Lock()
	defer c.encMu.Unlock()
	return c.enc.Encode(f)
}

func (c *bridgeClient) open(req proto.Frame) (uint64, *pendingCall, error) {
	id := c.nextID.Add(1)
	req.ID = id
	req.Kind = proto.FrameRequest
	pc := &pendingCall{ch: make(chan proto.Frame, 32)}
	c.mu.Lock()
	c.pending[id] = pc
	c.mu.Unlock()
	if err := c.send(req); err != nil {
		c.closeCall(id)
		return 0, nil, err
	}
	return id, pc, nil
}

func (c *bridgeClient) closeCall(id uint64) {
	c.mu.Lock()
	pc, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	}
	c.mu.Unlock()
	if ok && pc.closed.CompareAndSwap(false, true) {
		close(pc.ch)
	}
}

func (c *bridgeClient) readLoop(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var f proto.Frame
		if err := json.Unmarshal(line, &f); err != nil {
			continue
		}
		c.mu.Lock()
		pc, ok := c.pending[f.ID]
		c.mu.Unlock()
		if !ok {
			continue
		}
		if f.Kind == proto.FrameClose {
			c.closeCall(f.ID)
			continue
		}
		select {
		case pc.ch <- f:
		default:
		}
	}
	c.mu.Lock()
	for id, pc := range c.pending {
		delete(c.pending, id)
		if pc.closed.CompareAndSwap(false, true) {
			close(pc.ch)
		}
	}
	c.mu.Unlock()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "wmsg-bridge: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	sockPath := flag.String("socket", "/run/world/msg.sock", "unix socket path")
	flag.Parse()

	if err := os.MkdirAll(filepath.Dir(*sockPath), 0o755); err != nil {
		return fmt.Errorf("mkdir: %w", err)
	}
	_ = os.Remove(*sockPath)

	ln, err := net.Listen("unix", *sockPath)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *sockPath, err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(*sockPath)
	}()

	if err := os.Chmod(*sockPath, 0o666); err != nil {
		return fmt.Errorf("chmod %s: %w", *sockPath, err)
	}

	bc := newBridgeClient(os.Stdout)
	go bc.readLoop(os.Stdin)

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
			if err != nil {
				http.Error(w, "read body failed", http.StatusBadRequest)
				return
			}
			if len(bytes.TrimSpace(body)) > 0 && !json.Valid(body) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid JSON"}` + "\n"))
				return
			}
			fwdHeaders := make(map[string]string)
			for _, hk := range []string{"X-Agent-ID", "X-Agent-Name", "Content-Type", "Accept"} {
				if hv := r.Header.Get(hk); hv != "" {
					fwdHeaders[hk] = hv
				}
			}
			reqPath := r.URL.RequestURI()
			reqFrame := proto.Frame{
				Method:  r.Method,
				Path:    reqPath,
				Headers: fwdHeaders,
				Body:    json.RawMessage(body),
			}
			id, pc, err := bc.open(reqFrame)
			if err != nil {
				http.Error(w, "bridge disconnected", http.StatusBadGateway)
				return
			}
			defer func() {
				_ = bc.send(proto.Frame{ID: id, Kind: proto.FrameClose})
				bc.closeCall(id)
			}()

			first, ok := <-pc.ch
			if !ok {
				http.Error(w, "bridge closed", http.StatusBadGateway)
				return
			}
			rawBody := first.Headers["X-Raw-Body"] == "1"
			for k, v := range first.Headers {
				if k == "X-Raw-Body" {
					continue
				}
				w.Header().Set(k, v)
			}
			status := first.Status
			if status == 0 {
				status = http.StatusOK
			}

			if w.Header().Get("Content-Type") == "text/event-stream" {
				flusher, canFlush := w.(http.Flusher)
				w.WriteHeader(status)
				if canFlush {
					flusher.Flush()
				}
				for {
					select {
					case <-r.Context().Done():
						return
					case ev, open := <-pc.ch:
						if !open {
							return
						}
						if ev.Kind == proto.FrameEvent {
							fmt.Fprintf(w, "data: %s\n\n", ev.Body)
							if canFlush {
								flusher.Flush()
							}
						}
					}
				}
			}

			w.WriteHeader(status)
			if len(first.Body) > 0 {
				if rawBody {
					var s string
					if err := json.Unmarshal(first.Body, &s); err == nil {
						_, _ = io.WriteString(w, s)
						return
					}
				}
				_, _ = w.Write(first.Body)
				_, _ = w.Write([]byte{'\n'})
			}
		}),
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		_ = srv.Close()
	}()

	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

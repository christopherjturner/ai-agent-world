package sandbox

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"ai-agent-world/core"
	"ai-agent-world/proto"
)

// BridgeHandler dispatches decoded request frames originating from an agent container.
type BridgeHandler func(ctx context.Context, agentID core.AgentID, req proto.Frame, send func(proto.Frame) error)

// BridgeManager supervises per-agent wmsg-bridge stdio processes inside containers.
type BridgeManager struct {
	rt      Runtime
	spec    BridgeSpec
	handler BridgeHandler
	logFn   func(format string, args ...any)

	mu      sync.Mutex
	cancels map[core.AgentID]context.CancelFunc
	wg      sync.WaitGroup
}

// NewBridgeManager constructs a BridgeManager using rt to launch spec inside containers.
func NewBridgeManager(rt Runtime, spec BridgeSpec, handler BridgeHandler) *BridgeManager {
	if len(spec.Command) == 0 {
		spec.Command = []string{"/usr/local/bin/wmsg-bridge"}
	}
	if spec.User == "" {
		spec.User = "999:999"
	}
	return &BridgeManager{
		rt:      rt,
		spec:    spec,
		handler: handler,
		cancels: make(map[core.AgentID]context.CancelFunc),
	}
}

// SetLogger installs an optional log callback for bridge lifecycle diagnostics.
func (m *BridgeManager) SetLogger(fn func(format string, args ...any)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logFn = fn
}

func (m *BridgeManager) logf(format string, args ...any) {
	m.mu.Lock()
	fn := m.logFn
	m.mu.Unlock()
	if fn != nil {
		fn(format, args...)
	}
}

// Start launches (or replaces) the supervised bridge loop for agentID.
func (m *BridgeManager) Start(parentCtx context.Context, agentID core.AgentID, containerID string) {
	m.mu.Lock()
	if prev, ok := m.cancels[agentID]; ok {
		prev()
	}
	ctx, cancel := context.WithCancel(parentCtx)
	m.cancels[agentID] = cancel
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		m.supervise(ctx, agentID, containerID)
	}()
}

// StopAgent cancels the bridge for a single agent.
func (m *BridgeManager) StopAgent(agentID core.AgentID) {
	m.mu.Lock()
	cancel := m.cancels[agentID]
	delete(m.cancels, agentID)
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Close stops all bridges and waits for goroutines to exit.
func (m *BridgeManager) Close() {
	m.mu.Lock()
	for id, cancel := range m.cancels {
		cancel()
		delete(m.cancels, id)
	}
	m.mu.Unlock()
	m.wg.Wait()
}

func (m *BridgeManager) supervise(ctx context.Context, agentID core.AgentID, containerID string) {
	backoff := 250 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		err := m.runOnce(ctx, agentID, containerID)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			m.logf("bridge[%s] exited: %v (retrying in %s)", agentID, err, backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}
}

func (m *BridgeManager) runOnce(ctx context.Context, agentID core.AgentID, containerID string) error {
	conn, err := m.rt.StartBridge(ctx, containerID, m.spec)
	if err != nil {
		return err
	}
	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopDone:
		}
	}()
	defer func() {
		close(stopDone)
		_ = conn.Close()
	}()

	// Drain stderr so the bridge never blocks on a full stderr pipe.
	go func() {
		_, _ = io.Copy(io.Discard, conn.Stderr())
	}()

	var writeMu sync.Mutex
	enc := json.NewEncoder(conn.Stdin())
	send := func(f proto.Frame) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return enc.Encode(f)
	}

	var reqMu sync.Mutex
	active := make(map[uint64]context.CancelFunc)
	var reqWG sync.WaitGroup
	defer func() {
		reqMu.Lock()
		for id, cancel := range active {
			cancel()
			delete(active, id)
		}
		reqMu.Unlock()
		reqWG.Wait()
	}()

	sc := bufio.NewScanner(conn.Stdout())
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var frame proto.Frame
		if err := json.Unmarshal(line, &frame); err != nil {
			return fmt.Errorf("decode bridge frame: %w", err)
		}
		switch frame.Kind {
		case proto.FrameClose:
			reqMu.Lock()
			if cancel, ok := active[frame.ID]; ok {
				cancel()
				delete(active, frame.ID)
			}
			reqMu.Unlock()
		case proto.FrameRequest:
			reqCtx, reqCancel := context.WithCancel(ctx)
			reqMu.Lock()
			active[frame.ID] = reqCancel
			reqMu.Unlock()

			reqWG.Add(1)
			go func(f proto.Frame, rctx context.Context) {
				defer reqWG.Done()
				defer func() {
					reqMu.Lock()
					delete(active, f.ID)
					reqMu.Unlock()
					reqCancel()
				}()
				if m.handler != nil {
					m.handler(rctx, agentID, f, send)
				}
			}(frame, reqCtx)
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("read bridge stdout: %w", err)
	}
	return conn.Wait()
}

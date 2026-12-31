package sandbox

import (
	"context"
	"fmt"
	"io"
	"sync"
)

// FakeRuntime is an in-memory deterministic Runtime for fast unit tests.
type FakeRuntime struct {
	mu         sync.Mutex
	Networks   map[string]NetworkSpec
	Containers map[string]*ContainerInfo
	Specs      map[string]ContainerSpec
	ExecFunc   func(ctx context.Context, containerID string, req ExecRequest) (ExecResult, error)
	BridgeFunc func(ctx context.Context, containerID string, spec BridgeSpec) (BridgeConn, error)
	ExecLog    []ExecLogEntry
	PausedIDs  map[string]bool
	RemovedIDs []string
	nextIP     int
}

// ExecLogEntry records an Exec invocation on FakeRuntime.
type ExecLogEntry struct {
	ContainerID string
	Request     ExecRequest
}

// NewFakeRuntime creates an empty FakeRuntime.
func NewFakeRuntime() *FakeRuntime {
	return &FakeRuntime{
		Networks:   make(map[string]NetworkSpec),
		Containers: make(map[string]*ContainerInfo),
		Specs:      make(map[string]ContainerSpec),
		PausedIDs:  make(map[string]bool),
		nextIP:     2,
	}
}

func (f *FakeRuntime) EnsureNetwork(_ context.Context, spec NetworkSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Networks[spec.Name] = spec
	return nil
}

func (f *FakeRuntime) RemoveNetwork(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.Networks, name)
	return nil
}

func (f *FakeRuntime) EnsureContainer(_ context.Context, spec ContainerSpec) (*ContainerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if info, ok := f.Containers[spec.Name]; ok {
		if !containerNeedsRecreate(info, spec, "") {
			info.Running = true
			info.Paused = false
			info.Status = "running"
			cp := *info
			return &cp, nil
		}
		delete(f.Containers, info.Name)
		delete(f.Containers, info.ID)
	}
	ip := fmt.Sprintf("10.89.0.%d", f.nextIP)
	f.nextIP++
	info := &ContainerInfo{
		ID:       "fake-" + spec.Name,
		Name:     spec.Name,
		Hostname: spec.Hostname,
		Aliases:  append([]string(nil), spec.Aliases...),
		Status:   "running",
		IP:       ip,
		Running:  true,
	}
	f.Containers[spec.Name] = info
	f.Containers[info.ID] = info
	f.Specs[spec.Name] = spec
	cp := *info
	return &cp, nil
}

func (f *FakeRuntime) Exec(ctx context.Context, containerID string, req ExecRequest) (ExecResult, error) {
	f.mu.Lock()
	f.ExecLog = append(f.ExecLog, ExecLogEntry{ContainerID: containerID, Request: req})
	fn := f.ExecFunc
	f.mu.Unlock()

	if fn != nil {
		return fn(ctx, containerID, req)
	}
	return ExecResult{Stdout: "ok\n", ExitCode: 0}, nil
}

func (f *FakeRuntime) StartBridge(ctx context.Context, containerID string, spec BridgeSpec) (BridgeConn, error) {
	f.mu.Lock()
	fn := f.BridgeFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, containerID, spec)
	}
	return newMemoryBridgeConn(), nil
}

func (f *FakeRuntime) Pause(_ context.Context, containerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.PausedIDs[containerID] = true
	if info, ok := f.Containers[containerID]; ok {
		info.Paused = true
		info.Status = "paused"
	}
	return nil
}

func (f *FakeRuntime) Unpause(_ context.Context, containerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.PausedIDs, containerID)
	if info, ok := f.Containers[containerID]; ok {
		info.Paused = false
		info.Status = "running"
	}
	return nil
}

func (f *FakeRuntime) Stats(_ context.Context, containerID string) (ContainerStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.Containers[containerID]; !ok {
		return ContainerStats{}, fmt.Errorf("container %q not found", containerID)
	}
	return ContainerStats{CPUPercent: 1.5, MemUsage: "24MiB / 512MiB", MemPercent: 4.7, PIDs: 3}, nil
}

func (f *FakeRuntime) Stop(_ context.Context, containerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if info, ok := f.Containers[containerID]; ok {
		info.Running = false
		info.Paused = false
		info.Status = "exited"
	}
	return nil
}

func (f *FakeRuntime) Remove(_ context.Context, containerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.RemovedIDs = append(f.RemovedIDs, containerID)
	if info, ok := f.Containers[containerID]; ok {
		delete(f.Containers, info.Name)
		delete(f.Containers, info.ID)
	}
	return nil
}

func (f *FakeRuntime) Inspect(_ context.Context, containerID string) (*ContainerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.Containers[containerID]
	if !ok {
		return nil, fmt.Errorf("container %q not found", containerID)
	}
	cp := *info
	return &cp, nil
}

// MemoryBridgeConn exposes pipe endpoints for testing BridgeManager without Podman.
type MemoryBridgeConn struct {
	HostIn   io.WriteCloser
	HostOut  io.ReadCloser
	PeerIn   io.WriteCloser
	PeerOut  io.ReadCloser
	ErrOut   io.WriteCloser
	ErrIn    io.ReadCloser
	done     chan struct{}
	closeAll sync.Once
}

func newMemoryBridgeConn() *MemoryBridgeConn {
	hr, hw := io.Pipe()
	pr, pw := io.Pipe()
	er, ew := io.Pipe()
	return &MemoryBridgeConn{
		HostIn:  hw,
		HostOut: pr,
		PeerOut: hr,
		PeerIn:  pw,
		ErrIn:   er,
		ErrOut:  ew,
		done:    make(chan struct{}),
	}
}

// NewMemoryBridgeConn creates a paired in-memory BridgeConn for testing.
func NewMemoryBridgeConn() *MemoryBridgeConn { return newMemoryBridgeConn() }

func (c *MemoryBridgeConn) Stdin() io.WriteCloser { return c.HostIn }
func (c *MemoryBridgeConn) Stdout() io.ReadCloser { return c.HostOut }
func (c *MemoryBridgeConn) Stderr() io.ReadCloser { return c.ErrIn }

func (c *MemoryBridgeConn) Wait() error {
	<-c.done
	return nil
}

func (c *MemoryBridgeConn) Close() error {
	c.closeAll.Do(func() {
		_ = c.HostIn.Close()
		_ = c.HostOut.Close()
		_ = c.PeerIn.Close()
		_ = c.PeerOut.Close()
		_ = c.ErrIn.Close()
		_ = c.ErrOut.Close()
		close(c.done)
	})
	return nil
}

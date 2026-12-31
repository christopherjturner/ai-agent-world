package sandbox

import (
	"context"
	"io"
	"time"
)

// NetworkSpec describes an isolated internal network for a world.
type NetworkSpec struct {
	Name   string
	Labels map[string]string
}

// Mount describes a host-to-container bind mount.
type Mount struct {
	HostPath      string
	ContainerPath string
	ReadOnly      bool
	Relabel       string // e.g. "Z" for SELinux private relabel
}

// ContainerSpec describes an agent or service container.
type ContainerSpec struct {
	Name                  string
	Image                 string
	Network               string
	Hostname              string
	Aliases               []string
	Labels                map[string]string
	Mounts                []Mount
	Env                   map[string]string
	MemoryLimit           string
	CPULimit              float64
	PIDsLimit             int
	KeepID                bool // true for agent containers (--userns=keep-id:uid=1000,gid=1000)
	RecreateOnImageChange bool // recreate existing container if local image ID changed
	UID                   int
	GID                   int
	Sysctls               map[string]string
	Command               []string
	WorkDir               string
}

// ContainerInfo captures inspected state of a running or stopped container.
type ContainerInfo struct {
	ID       string
	Name     string
	ImageID  string
	Hostname string
	Aliases  []string
	Status   string // running, paused, exited, created
	IP       string
	Running  bool
	Paused   bool
}

// ExecRequest specifies a command to run inside a container.
type ExecRequest struct {
	Command   string
	WorkDir   string
	User      string
	Timeout   time.Duration
	MaxOutput int
}

// ExecResult captures stdout/stderr output and exit code from Exec.
type ExecResult struct {
	Stdout    string
	Stderr    string
	ExitCode  int
	TimedOut  bool
	Truncated bool
	Duration  time.Duration
}

// ContainerStats holds basic live resource metrics for a container.
type ContainerStats struct {
	CPUPercent float64 `json:"cpu_percent"`
	MemUsage   string  `json:"mem_usage"`
	MemPercent float64 `json:"mem_percent"`
	PIDs       int     `json:"pids"`
}

// BridgeSpec configures an in-container stdio bridge process (e.g. wmsg-bridge).
type BridgeSpec struct {
	User    string
	Command []string
}

// BridgeConn represents a running stdio pipe to an in-container bridge process.
type BridgeConn interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Stderr() io.ReadCloser
	Wait() error
	Close() error
}

// Runtime abstracts container or micro-VM lifecycle management.
// v1 provides PodmanRuntime; future backends (e.g. SSH/Firecracker/QEMU) implement this same interface.
type Runtime interface {
	EnsureNetwork(ctx context.Context, spec NetworkSpec) error
	RemoveNetwork(ctx context.Context, name string) error
	EnsureContainer(ctx context.Context, spec ContainerSpec) (*ContainerInfo, error)
	Exec(ctx context.Context, containerID string, req ExecRequest) (ExecResult, error)
	StartBridge(ctx context.Context, containerID string, spec BridgeSpec) (BridgeConn, error)
	Pause(ctx context.Context, containerID string) error
	Unpause(ctx context.Context, containerID string) error
	Stats(ctx context.Context, containerID string) (ContainerStats, error)
	Stop(ctx context.Context, containerID string) error
	Remove(ctx context.Context, containerID string) error
	Inspect(ctx context.Context, containerID string) (*ContainerInfo, error)
}

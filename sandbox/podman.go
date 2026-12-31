package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultExecTimeout   = 60 * time.Second
	defaultMaxExecOutput = 16384
)

// PodmanRuntime implements Runtime via the rootless podman CLI.
type PodmanRuntime struct {
	Binary string
}

// NewPodmanRuntime returns a PodmanRuntime using the given podman binary path (default "podman").
func NewPodmanRuntime(binary string) *PodmanRuntime {
	if strings.TrimSpace(binary) == "" {
		binary = "podman"
	}
	return &PodmanRuntime{Binary: binary}
}

func (p *PodmanRuntime) EnsureNetwork(ctx context.Context, spec NetworkSpec) error {
	if strings.TrimSpace(spec.Name) == "" {
		return fmt.Errorf("network name is required")
	}
	existsCmd := exec.CommandContext(ctx, p.Binary, "network", "exists", spec.Name)
	if err := existsCmd.Run(); err == nil {
		return nil
	}
	args := buildNetworkCreateArgs(spec)
	if _, err := p.run(ctx, args...); err != nil {
		return fmt.Errorf("podman network create %q: %w", spec.Name, err)
	}
	return nil
}

func buildNetworkCreateArgs(spec NetworkSpec) []string {
	args := []string{"network", "create", "--driver", "bridge", "--internal"}
	keys := sortedKeys(spec.Labels)
	for _, k := range keys {
		args = append(args, "--label", k+"="+spec.Labels[k])
	}
	args = append(args, spec.Name)
	return args
}

func (p *PodmanRuntime) RemoveNetwork(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	_, err := p.run(ctx, "network", "rm", "-f", name)
	return err
}

func (p *PodmanRuntime) EnsureContainer(ctx context.Context, spec ContainerSpec) (*ContainerInfo, error) {
	if strings.TrimSpace(spec.Name) == "" {
		return nil, fmt.Errorf("container name is required")
	}
	for _, m := range spec.Mounts {
		if m.HostPath == "" {
			continue
		}
		abs, err := filepath.Abs(m.HostPath)
		if err != nil {
			return nil, fmt.Errorf("resolve mount path %q: %w", m.HostPath, err)
		}
		if err := os.MkdirAll(abs, 0o755); err != nil {
			return nil, fmt.Errorf("create mount dir %q: %w", abs, err)
		}
	}

	if info, err := p.Inspect(ctx, spec.Name); err == nil && info != nil {
		desiredID := ""
		if spec.RecreateOnImageChange && spec.Image != "" {
			if out, ierr := p.run(ctx, "image", "inspect", "--format", "{{.Id}}", spec.Image); ierr == nil {
				desiredID = strings.TrimSpace(out)
			}
		}
		if containerNeedsRecreate(info, spec, desiredID) {
			if err := p.Remove(ctx, info.ID); err != nil {
				return nil, fmt.Errorf("remove outdated container %q: %w", spec.Name, err)
			}
		} else {
			if info.Paused {
				if err := p.Unpause(ctx, info.ID); err != nil {
					return nil, fmt.Errorf("unpause existing container %q: %w", spec.Name, err)
				}
			} else if !info.Running {
				if _, err := p.run(ctx, "start", info.ID); err != nil {
					return nil, fmt.Errorf("start existing container %q: %w", spec.Name, err)
				}
			}
			return p.Inspect(ctx, info.ID)
		}
	}

	args := buildRunArgs(spec)
	out, err := p.run(ctx, args...)
	if err != nil {
		return nil, fmt.Errorf("podman run %q: %w", spec.Name, err)
	}
	id := strings.TrimSpace(out)
	if id == "" {
		id = spec.Name
	}
	return p.Inspect(ctx, id)
}

func buildRunArgs(spec ContainerSpec) []string {
	args := []string{
		"run", "-d",
		"--name", spec.Name,
		"--no-hosts",
		"--http-proxy=false",
		"--init",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges:true",
		"--ulimit", "nofile=1024:2048",
	}
	if spec.Network != "" {
		args = append(args, "--network", spec.Network)
	}
	if spec.Hostname != "" {
		args = append(args, "--hostname", spec.Hostname)
	}
	for _, alias := range spec.Aliases {
		if strings.TrimSpace(alias) != "" {
			args = append(args, "--network-alias", alias)
		}
	}
	if spec.KeepID {
		uid := spec.UID
		gid := spec.GID
		args = append(args, fmt.Sprintf("--userns=keep-id:uid=%d,gid=%d", uid, gid))
		args = append(args, "--user", fmt.Sprintf("%d:%d", uid, gid))
	} else if spec.UID > 0 || spec.GID > 0 {
		args = append(args, "--user", fmt.Sprintf("%d:%d", spec.UID, spec.GID))
	}
	if spec.MemoryLimit != "" {
		args = append(args, "--memory", spec.MemoryLimit, "--memory-swap", spec.MemoryLimit)
	}
	if spec.CPULimit > 0 {
		args = append(args, "--cpus", strconv.FormatFloat(spec.CPULimit, 'f', -1, 64))
	}
	if spec.PIDsLimit > 0 {
		args = append(args, "--pids-limit", strconv.Itoa(spec.PIDsLimit))
	}
	if spec.WorkDir != "" {
		args = append(args, "--workdir", spec.WorkDir)
	}
	for _, k := range sortedKeys(spec.Sysctls) {
		args = append(args, "--sysctl", k+"="+spec.Sysctls[k])
	}
	for _, k := range sortedKeys(spec.Labels) {
		args = append(args, "--label", k+"="+spec.Labels[k])
	}
	for _, k := range sortedKeys(spec.Env) {
		args = append(args, "--env", k+"="+spec.Env[k])
	}
	for _, m := range spec.Mounts {
		hostAbs, err := filepath.Abs(m.HostPath)
		if err != nil {
			hostAbs = m.HostPath
		}
		var opts []string
		if m.ReadOnly {
			opts = append(opts, "ro")
		}
		if m.Relabel != "" {
			opts = append(opts, m.Relabel)
		}
		specStr := hostAbs + ":" + m.ContainerPath
		if len(opts) > 0 {
			specStr += ":" + strings.Join(opts, ",")
		}
		args = append(args, "-v", specStr)
	}
	args = append(args, spec.Image)
	args = append(args, spec.Command...)
	return args
}

func (p *PodmanRuntime) Exec(ctx context.Context, containerID string, req ExecRequest) (ExecResult, error) {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = defaultExecTimeout
	}
	maxOut := req.MaxOutput
	if maxOut <= 0 {
		maxOut = defaultMaxExecOutput
	}

	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	args := []string{"exec"}
	if strings.TrimSpace(req.User) != "" {
		args = append(args, "-u", req.User)
	}
	if strings.TrimSpace(req.WorkDir) != "" {
		args = append(args, "-w", req.WorkDir)
	}
	args = append(args, containerID, "/bin/bash", "-c", req.Command)

	cmd := exec.CommandContext(execCtx, p.Binary, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}

	stdoutBuf := newCappedBuffer(maxOut)
	stderrBuf := newCappedBuffer(maxOut)
	cmd.Stdout = stdoutBuf
	cmd.Stderr = stderrBuf

	start := time.Now()
	err := cmd.Run()
	dur := time.Since(start)

	res := ExecResult{
		Stdout:    stdoutBuf.String(),
		Stderr:    stderrBuf.String(),
		Truncated: stdoutBuf.truncated || stderrBuf.truncated,
		Duration:  dur,
	}
	if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
		res.TimedOut = true
		res.ExitCode = -1
		return res, nil
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
			return res, nil
		}
		return res, fmt.Errorf("podman exec: %w", err)
	}
	res.ExitCode = 0
	return res, nil
}

func (p *PodmanRuntime) StartBridge(ctx context.Context, containerID string, spec BridgeSpec) (BridgeConn, error) {
	if len(spec.Command) == 0 {
		return nil, fmt.Errorf("bridge command is required")
	}
	args := []string{"exec", "-i"}
	if strings.TrimSpace(spec.User) != "" {
		args = append(args, "-u", spec.User)
	}
	args = append(args, containerID)
	args = append(args, spec.Command...)

	cmd := exec.CommandContext(ctx, p.Binary, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("bridge stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("bridge stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("bridge stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start bridge exec: %w", err)
	}
	return &execBridgeConn{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
	}, nil
}

type execBridgeConn struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr io.ReadCloser
	once   sync.Once
	err    error
}

func (c *execBridgeConn) Stdin() io.WriteCloser { return c.stdin }
func (c *execBridgeConn) Stdout() io.ReadCloser { return c.stdout }
func (c *execBridgeConn) Stderr() io.ReadCloser { return c.stderr }

func (c *execBridgeConn) Wait() error {
	c.once.Do(func() {
		c.err = c.cmd.Wait()
	})
	return c.err
}

func (c *execBridgeConn) Close() error {
	_ = c.stdin.Close()
	if c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
	return c.Wait()
}

func (p *PodmanRuntime) Pause(ctx context.Context, containerID string) error {
	_, err := p.run(ctx, "pause", containerID)
	return err
}

func (p *PodmanRuntime) Unpause(ctx context.Context, containerID string) error {
	_, err := p.run(ctx, "unpause", containerID)
	return err
}

func (p *PodmanRuntime) Stop(ctx context.Context, containerID string) error {
	_, err := p.run(ctx, "stop", "-t", "5", containerID)
	return err
}

func (p *PodmanRuntime) Remove(ctx context.Context, containerID string) error {
	_, err := p.run(ctx, "rm", "-f", containerID)
	return err
}

func (p *PodmanRuntime) Stats(ctx context.Context, containerID string) (ContainerStats, error) {
	out, err := p.run(ctx, "stats", "--no-stream", "--format", "json", containerID)
	if err != nil {
		return ContainerStats{}, err
	}
	var rows []struct {
		CPUPercent string `json:"cpu_percent"`
		MemUsage   string `json:"mem_usage"`
		MemPercent string `json:"mem_percent"`
		PIDs       string `json:"pids"`
	}
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		return ContainerStats{}, fmt.Errorf("decode podman stats: %w", err)
	}
	if len(rows) == 0 {
		return ContainerStats{}, nil
	}
	r := rows[0]
	cpuPct, _ := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(r.CPUPercent), "%"), 64)
	memPct, _ := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(r.MemPercent), "%"), 64)
	pids, _ := strconv.Atoi(strings.TrimSpace(r.PIDs))
	return ContainerStats{
		CPUPercent: cpuPct,
		MemUsage:   strings.TrimSpace(r.MemUsage),
		MemPercent: memPct,
		PIDs:       pids,
	}, nil
}

func (p *PodmanRuntime) Inspect(ctx context.Context, containerID string) (*ContainerInfo, error) {
	out, err := p.run(ctx, "inspect", "--format", "json", containerID)
	if err != nil {
		return nil, err
	}
	info, err := parseInspectJSON(out)
	if err != nil {
		if err.Error() == "container not found" {
			return nil, fmt.Errorf("container %q not found", containerID)
		}
		return nil, err
	}
	return info, nil
}

func parseInspectJSON(out string) (*ContainerInfo, error) {
	var rows []struct {
		ID    string `json:"Id"`
		Name  string `json:"Name"`
		Image string `json:"Image"`
		State struct {
			Status  string `json:"Status"`
			Running bool   `json:"Running"`
			Paused  bool   `json:"Paused"`
		} `json:"State"`
		Config struct {
			Hostname string `json:"Hostname"`
		} `json:"Config"`
		NetworkSettings struct {
			IPAddress string `json:"IPAddress"`
			Networks  map[string]struct {
				IPAddress string   `json:"IPAddress"`
				Aliases   []string `json:"Aliases"`
			} `json:"Networks"`
		} `json:"NetworkSettings"`
	}
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		return nil, fmt.Errorf("decode podman inspect: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("container not found")
	}
	r := rows[0]
	ip := r.NetworkSettings.IPAddress
	aliasSet := make(map[string]struct{})
	for _, netName := range sortedKeys(r.NetworkSettings.Networks) {
		nw := r.NetworkSettings.Networks[netName]
		if ip == "" && nw.IPAddress != "" {
			ip = nw.IPAddress
		}
		for _, a := range nw.Aliases {
			a = strings.TrimSpace(a)
			if a != "" {
				aliasSet[a] = struct{}{}
			}
		}
	}
	var aliases []string
	if len(aliasSet) > 0 {
		aliases = make([]string, 0, len(aliasSet))
		for a := range aliasSet {
			aliases = append(aliases, a)
		}
		sort.Strings(aliases)
	}
	return &ContainerInfo{
		ID:       r.ID,
		Name:     strings.TrimPrefix(r.Name, "/"),
		ImageID:  r.Image,
		Hostname: strings.TrimSpace(r.Config.Hostname),
		Aliases:  aliases,
		Status:   r.State.Status,
		IP:       ip,
		Running:  r.State.Running,
		Paused:   r.State.Paused,
	}, nil
}

func containerNeedsRecreate(info *ContainerInfo, spec ContainerSpec, desiredImageID string) bool {
	if spec.RecreateOnImageChange && desiredImageID != "" && info.ImageID != "" && !strings.EqualFold(desiredImageID, info.ImageID) {
		return true
	}
	if spec.Hostname != "" && !strings.EqualFold(info.Hostname, spec.Hostname) {
		return true
	}
	for _, want := range spec.Aliases {
		want = strings.TrimSpace(want)
		if want == "" {
			continue
		}
		found := false
		for _, got := range info.Aliases {
			if strings.EqualFold(got, want) {
				found = true
				break
			}
		}
		if !found {
			return true
		}
	}
	return false
}

func (p *PodmanRuntime) run(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, p.Binary, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errText := strings.TrimSpace(stderr.String())
		if errText == "" {
			errText = err.Error()
		}
		return "", fmt.Errorf("%s", errText)
	}
	return stdout.String(), nil
}

type cappedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newCappedBuffer(limit int) *cappedBuffer {
	return &cappedBuffer{limit: limit}
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	origLen := len(p)
	remain := b.limit - b.buf.Len()
	if remain <= 0 {
		b.truncated = true
		return origLen, nil
	}
	if len(p) > remain {
		b.buf.Write(p[:remain])
		b.truncated = true
		return origLen, nil
	}
	b.buf.Write(p)
	return origLen, nil
}

func (b *cappedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	if b.truncated {
		s += "\n[output truncated]"
	}
	return s
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

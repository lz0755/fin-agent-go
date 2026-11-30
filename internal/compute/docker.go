package compute

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

var ErrLimits = errors.New("JOB_ISOLATION_UNAVAILABLE")

type Engine struct {
	docker *client.Client
	image  string
}

// OpenEngine binds the trusted worker to an immutable image on its local Docker context.
// The SDK does not inherit proxy settings, registry credentials or container env defaults.
func OpenEngine(ctx context.Context, imageID string) (*Engine, error) {
	digest, ok := strings.CutPrefix(imageID, "sha256:")
	if !ok || !evidence.DigestPattern.MatchString(digest) {
		return nil, errors.New("invalid fixed image ID")
	}
	endpoint, err := exec.CommandContext(ctx, "docker", "context", "inspect", "--format", `{{(index .Endpoints "docker").Host}}`).Output()
	if err != nil {
		return nil, fmt.Errorf("resolve local Docker context: %w", err)
	}
	host := strings.TrimSpace(string(endpoint))
	socket, ok := strings.CutPrefix(host, "unix://")
	if !ok || !filepath.IsAbs(socket) {
		return nil, errors.New("compute requires a local Docker Unix socket")
	}
	docker, err := client.New(client.WithHost(host))
	if err != nil {
		return nil, err
	}
	return &Engine{docker: docker, image: imageID}, nil
}

func InstalledEngine(ctx context.Context) (*Engine, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(exe), "fixed-indicators.iid"))
	if err != nil {
		return nil, fmt.Errorf("prepare the fixed indicator image: %w", err)
	}
	return OpenEngine(ctx, strings.TrimSpace(string(raw)))
}

func (e *Engine) Close() error { return e.docker.Close() }

// Docker may silently discard configured cgroups on a rootless daemon without delegation.
func (e *Engine) CheckLimits(ctx context.Context) error {
	r, err := e.docker.Info(ctx, client.InfoOptions{})
	if err != nil {
		return err
	}
	info := r.Info
	seccomp := false
	for _, opt := range info.SecurityOptions {
		if opt == "name=seccomp,profile=builtin" || opt == "name=seccomp,profile=default" {
			seccomp = true
		}
	}
	if !seccomp || !info.MemoryLimit || !info.SwapLimit || !info.CPUCfsQuota || !info.PidsLimit {
		return ErrLimits
	}
	return nil
}

type inputFile struct {
	path   string
	target string
	args   []string
}

func (e *Engine) options(name, job string, in inputFile) client.ContainerCreateOptions {
	pids := int64(64)
	return client.ContainerCreateOptions{
		Name: name,
		Config: &container.Config{
			Image: e.image, User: "65532:65532", Cmd: in.args, AttachStdout: true, AttachStderr: true,
			Labels: map[string]string{"fin-agent.compute": "v1", "fin-agent.job": job},
		},
		HostConfig: &container.HostConfig{
			NetworkMode: "none", IpcMode: "none", ReadonlyRootfs: true,
			CapDrop: []string{"ALL"}, SecurityOpt: []string{"no-new-privileges"},
			Resources: container.Resources{NanoCPUs: 1_000_000_000, Memory: 1 << 30, MemorySwap: 1 << 30, PidsLimit: &pids},
			LogConfig: container.LogConfig{Type: "none"},
			Tmpfs:     map[string]string{"/tmp": "rw,noexec,nosuid,nodev,size=128m"},
			Mounts:    []mount.Mount{{Type: mount.TypeBind, Source: in.path, Target: in.target, ReadOnly: true}},
		},
	}
}

func (e *Engine) wait(ctx context.Context, id string) (int64, error) {
	w := e.docker.ContainerWait(ctx, id, client.ContainerWaitOptions{Condition: container.WaitConditionNotRunning})
	select {
	case result := <-w.Result:
		if result.Error != nil {
			return 0, ErrExit
		}
		return result.StatusCode, nil
	case err := <-w.Error:
		return 0, err
	}
}

func (e *Engine) cleanup(id string, finished bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if !finished {
		r, err := e.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if errdefs.IsNotFound(err) {
			return nil
		}
		if err == nil && r.Container.State != nil && r.Container.State.Running {
			_, _ = e.docker.ContainerKill(ctx, id, client.ContainerKillOptions{Signal: "KILL"})
			waitCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			_, _ = e.wait(waitCtx, id)
			stop()
		}
	}
	_, removeErr := e.docker.ContainerRemove(ctx, id, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	_, inspectErr := e.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if errdefs.IsNotFound(inspectErr) {
		return nil
	}
	return errors.Join(ErrCleanup, removeErr, inspectErr)
}

func (e *Engine) run(ctx context.Context, job string, in inputFile, formal bool) (out []byte, err error) {
	if formal {
		if err = e.CheckLimits(ctx); err != nil {
			return nil, err
		}
	}
	// A generated name also identifies an accepted create whose response was lost.
	name := "fin-compute-" + strings.ToLower(rand.Text())
	id := name
	finished := false
	defer func() {
		err = errors.Join(err, e.cleanup(id, finished))
		if err != nil {
			out = nil
		}
	}()
	created, err := e.docker.ContainerCreate(ctx, e.options(name, job, in))
	if err != nil {
		return nil, err
	}
	id = created.ID
	if formal && len(created.Warnings) > 0 {
		return nil, ErrLimits
	}

	stream, err := e.docker.ContainerAttach(ctx, id, client.ContainerAttachOptions{Stream: true, Stdout: true, Stderr: true})
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	stopClose := context.AfterFunc(ctx, stream.Close)
	defer stopClose()
	if _, err = e.docker.ContainerStart(ctx, id, client.ContainerStartOptions{}); err != nil {
		return nil, err
	}
	out, err = readOutput(stream.Reader)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	code, err := e.wait(ctx, id)
	if err != nil {
		return nil, err
	}
	finished = true
	if code != 0 {
		return nil, fmt.Errorf("%w: exit %d", ErrExit, code)
	}
	return out, nil
}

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

func (e *Engine) run(ctx context.Context, job string, in inputFile, a *attempt) (out []byte, err error) {
	name := "fin-compute-" + strings.ToLower(rand.Text())
	if a != nil {
		if err = e.CheckLimits(ctx); err != nil {
			return nil, err
		}
		name = "fin-compute-" + a.run
		// Record the stable name before create can reach Docker, including an uncertain reply.
		if err = a.update(ctx, "docker_planned=true"); err != nil {
			return nil, err
		}
		a.planned = true
	}
	opts := e.options(name, job, in)
	id := name
	if a != nil {
		opts.Config.Labels["fin-agent.worker"] = a.service.owner
		opts.Config.Labels["fin-agent.run"] = a.run
	} else {
		defer func() {
			clean, stop := context.WithTimeout(context.Background(), cleanupTimeout)
			defer stop()
			if r := e.stopContainer(clean, id, "", ""); !r.absent {
				err = errors.Join(err, ErrCleanup)
			}
			if err != nil {
				out = nil
			}
		}()
	}
	created, err := e.docker.ContainerCreate(ctx, opts)
	if err != nil {
		return nil, err
	}
	id = created.ID
	if a != nil {
		a.containerID = id
		if err = a.update(ctx, "container_id=$3", id); err != nil {
			return nil, err
		}
		if len(created.Warnings) > 0 {
			return nil, ErrLimits
		}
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
	var counts outputCounts
	if a != nil {
		stopMemory := e.monitorMemory(ctx, id)
		defer func() { a.memory = stopMemory() }()
		if err = a.update(ctx, "state='RUNNING', started_at=clock_timestamp()"); err != nil {
			return nil, err
		}
		a.output = &counts
	}
	out, err = readOutput(stream.Reader, &counts)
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
	if a != nil {
		a.exitCode = &code
		// A signal status alone cannot distinguish an OOM from another exit.
		info, err := e.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if err != nil {
			return nil, err
		}
		if info.Container.State == nil {
			return nil, errors.New("container exit state unavailable")
		}
		a.oomKilled = &info.Container.State.OOMKilled
		if info.Container.State.OOMKilled {
			return nil, ErrMemory
		}
		if code == 124 {
			return nil, ErrDeadline
		}
	}
	if code != 0 {
		return nil, fmt.Errorf("%w: exit %d", ErrExit, code)
	}
	return out, nil
}

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// The A16 probe launches only the pinned numeric fixture program. It accepts an archive ID,
// never a caller-supplied image, host input path, Docker option or numerical parameter.
func probeIndicators(ctx context.Context, configPath, id string, output io.Writer) error {
	if !evidence.DigestPattern.MatchString(id) {
		return evidence.ErrInvalid
	}
	c, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if c.Mode != config.Replay {
		return evidence.ErrScope
	}
	db, err := store.Open(ctx, os.Getenv("FIN_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer db.Close()
	archive := store.Archive{Pool: db, Dir: c.SnapshotDir, Mode: c.Mode}
	meta, input, err := archive.Read(ctx, "dataset", id)
	if err != nil {
		return err
	}
	var d evidence.Dataset
	if err = json.Unmarshal(input, &d); err != nil {
		return evidence.ErrCorrupt
	}

	raw, err := runIndicatorImage(ctx, id, meta.Venue, input)
	if err != nil {
		return err
	}
	result, err := analysis.DecodeIndicators(raw, id, d)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

func runIndicatorImage(ctx context.Context, id, venue string, input []byte) (out []byte, err error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	ref, err := os.ReadFile(filepath.Join(filepath.Dir(exe), "fixed-indicators.iid"))
	if err != nil {
		return nil, fmt.Errorf("fixed indicator image requires make prepare: %w", err)
	}
	digest := strings.TrimSpace(string(ref))
	hash, ok := strings.CutPrefix(digest, "sha256:")
	if !ok || !evidence.DigestPattern.MatchString(hash) {
		return nil, errors.New("invalid fixed indicator image ID")
	}

	// A fixed local parent also makes the --mount argument independent of user path delimiters.
	dir, err := os.MkdirTemp("/tmp", "fin-indicators-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	bars := filepath.Join(dir, "bars.json")
	if err = os.WriteFile(bars, input, 0600); err != nil {
		return nil, err
	}
	if err = os.Chmod(bars, 0444); err != nil {
		return nil, err
	}
	// Resolve the same local context used by make prepare, including rootless Docker.
	endpoint, err := exec.CommandContext(ctx, "docker", "context", "inspect", "--format", `{{(index .Endpoints "docker").Host}}`).Output()
	if err != nil {
		return nil, fmt.Errorf("resolve local Docker context: %w", err)
	}
	host := strings.TrimSpace(string(endpoint))
	socket, ok := strings.CutPrefix(host, "unix://")
	if !ok || !filepath.IsAbs(socket) {
		return nil, errors.New("probe requires a local Docker Unix socket")
	}
	docker := probeDocker{host: host, configDir: dir}
	label := "fin-agent.indicator-probe=" + strings.ToLower(rand.Text())
	out, err = docker.run(ctx, "run", "--rm", "--pull=never", "--network=none", "--user", "65532:65532",
		"--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--log-driver=none",
		"--cpus=1", "--memory=1g", "--memory-swap=1g", "--pids-limit=64", "--tmpfs", "/tmp:rw,noexec,nosuid,size=128m",
		"--mount", "type=bind,source="+bars+",target=/input/bars.json,readonly", "--label", label, digest, id, venue)
	if err != nil {
		return nil, errors.Join(err, docker.cleanup(label))
	}
	return out, nil
}

type probeDocker struct{ host, configDir string }
type probeOutput struct {
	data     bytes.Buffer
	limit    int
	cancel   context.CancelFunc
	exceeded bool
}

func (b *probeOutput) Write(p []byte) (int, error) {
	if remaining := b.limit - b.data.Len(); len(p) > remaining {
		n, _ := b.data.Write(p[:remaining])
		b.exceeded = true
		b.cancel()
		return n, errors.New("indicator output limit exceeded")
	}
	return b.data.Write(p)
}
func (d probeDocker) run(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	args = append([]string{"--host", d.host, "--config", d.configDir}, args...)
	cmd := exec.CommandContext(ctx, "docker", args...)
	// An empty Docker client config avoids inheriting proxy environment defaults in the container.
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	stdout := probeOutput{limit: analysis.MaxResultBytes, cancel: cancel}
	stderr := probeOutput{limit: 64 << 10, cancel: cancel}
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = &stdout, &stderr, time.Second
	err := cmd.Run()
	if stdout.exceeded || stderr.exceeded {
		return nil, errors.New("INDICATOR_OUTPUT_LIMIT")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("indicator probe: %w: %s", err, strings.TrimSpace(stderr.data.String()))
	}
	return stdout.data.Bytes(), nil
}

// --rm handles normal exits. A terminated Docker client may leave its container running.
// Inspect the unique probe label using a fresh deadline and only act on that container.
func (d probeDocker) cleanup(label string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	find := func() ([]byte, error) { return d.run(ctx, "ps", "-aq", "--no-trunc", "--filter", "label="+label) }
	result, err := find()
	if err != nil {
		return fmt.Errorf("PROBE_CLEANUP_FAILED: %w", err)
	}
	id := strings.TrimSpace(string(result))
	if id == "" {
		return nil
	}
	if !evidence.DigestPattern.MatchString(id) {
		return errors.New("PROBE_CLEANUP_FAILED: unexpected container identity")
	}
	_, _ = d.run(ctx, "kill", id)
	// Auto-removal may win this race; final inspection determines the cleanup result.
	waitCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	_, _ = d.run(waitCtx, "wait", id)
	stop()
	_, removeErr := d.run(ctx, "rm", "-fv", id)
	result, err = find()
	if err != nil || len(bytes.TrimSpace(result)) != 0 {
		return errors.Join(errors.New("PROBE_CLEANUP_FAILED"), removeErr, err)
	}
	return nil
}

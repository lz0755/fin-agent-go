//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/moby/moby/api/types/container"
)

func computeEngine(t *testing.T, image string) *compute.Engine {
	t.Helper()
	raw, err := os.ReadFile("../bin/" + image + ".iid")
	if err != nil {
		t.Fatal(err)
	}
	e, err := compute.OpenEngine(t.Context(), strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}
func computeRequest(id string) compute.Request {
	return compute.Request{JobID: "j-" + strings.ToLower(rand.Text()), DatasetID: id, ToolID: compute.ToolID,
		Parameters: map[string]json.RawMessage{}, Deadline: time.Now().Add(time.Minute).UTC()}
}
func computeWorker(t *testing.T, dsn, cfg string) *http.Client {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "fin-job-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	cmd := exec.Command("../bin/compute-executor", "-config", cfg, "-runtime-dir", dir)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "DOCKER_HOST=" + os.Getenv("DOCKER_HOST"), "FIN_DATABASE_URL=" + dsn, "FIN_CONTRACT_CANARY=synthetic", "GORACE=atexit_sleep_ms=0"}
	var diagnostic bytes.Buffer
	cmd.Stderr = &diagnostic
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("executor: %v %s", err, diagnostic.Bytes())
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("executor failed to stop")
		}
	})
	socket := filepath.Join(dir, "executor.sock")
	until := time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("unix", socket, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(until) {
			t.Fatal("executor socket unavailable", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	info, err := os.Stat(socket)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("socket permissions", err)
	}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, Timeout: 70 * time.Second}
}
func postCompute(t *testing.T, c *http.Client, raw []byte, code int, reason string) []byte {
	t.Helper()
	r, err := c.Post("http://compute/v1/jobs", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, err := io.ReadAll(io.LimitReader(r.Body, analysis.MaxResultBytes+4096))
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != code {
		t.Fatalf("HTTP %d, wanted %d: %s", r.StatusCode, code, b)
	}
	if reason != "" {
		var failure map[string]string
		if json.Unmarshal(b, &failure) != nil || len(failure) != 1 || failure["error"] != reason {
			t.Fatalf("unexpected job error %q", b)
		}
	}
	return b
}

func TestComputeContractWorker(t *testing.T) {
	db, dsn := recoveryDatabase(t)
	archive, _, fixture := setupOn(t, db)
	cfg := recoveryConfig(t, "compute-worker", archive.Dir)
	m, err := archive.SaveDataset(t.Context(), fixture.Dataset)
	if err != nil {
		t.Fatal(err)
	}
	c := computeWorker(t, dsn, cfg)
	req := computeRequest(m.ID)
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string][]byte{
		"host path":          bytes.Replace(raw, []byte(m.ID), []byte("../another-job"), 1),
		"uninstalled tool":   bytes.Replace(raw, []byte(compute.ToolID), []byte("contract-invalid"), 1),
		"scope override":     bytes.Replace(raw, []byte(`"parameters":{}`), []byte(`"parameters":{},"venue":"elsewhere"`), 1),
		"unlisted parameter": bytes.Replace(raw, []byte(`"parameters":{}`), []byte(`"parameters":{"input":"peer"}`), 1),
		"untrusted image":    bytes.Replace(raw, []byte(`"parameters":{}`), []byte(`"parameters":{},"image":"contract-isolation"`), 1),
	} {
		t.Run(name, func(t *testing.T) { postCompute(t, c, bad, 400, compute.ErrRequest.Error()) })
	}
	missing := bytes.Replace(raw, []byte(m.ID), bytes.Repeat([]byte("f"), 64), 1)
	postCompute(t, c, missing, 404, evidence.ErrMissing.Error())
	expired := req
	expired.Deadline = time.Now().Add(-time.Second)
	old, _ := json.Marshal(expired)
	postCompute(t, c, old, 408, compute.ErrDeadline.Error())
	// A daemon may accept HostConfig limits while reporting that it cannot apply them.
	probe := computeEngine(t, "fixed-indicators")
	err = probe.CheckLimits(t.Context())
	if errors.Is(err, compute.ErrLimits) {
		postCompute(t, c, raw, 503, compute.ErrLimits.Error())
		t.Log("worker_socket_mode=0600 unavailable_cgroups_or_seccomp=503 numerical_success=false")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	var result compute.Result
	if err = json.Unmarshal(postCompute(t, c, raw, 200, ""), &result); err != nil {
		t.Fatal(err)
	}
	got := result.Indicators
	if result.JobID != req.JobID || got.DatasetID != m.ID || got.InputHash == m.ID || !evidence.DigestPattern.MatchString(got.InputHash) ||
		got.Quality != "OK" || got.Metrics.RSI == nil || *got.Metrics.RSI != 100 || got.Metrics.Bollinger == nil || got.Metrics.Bollinger.Middle != 59990.5 {
		t.Fatal(result)
	}
	again := computeRequest(m.ID)
	repeat, _ := json.Marshal(again)
	var second compute.Result
	if err = json.Unmarshal(postCompute(t, c, repeat, 200, ""), &second); err != nil || second.Indicators.InputHash != got.InputHash {
		t.Fatal(second, err)
	}
	t.Logf("production_socket=0600 archive=%s parquet_sha256=%s repeat_same=true rows=%d RSI=100 middle=59990.5", m.ID, got.InputHash, got.Window.Rows)
}

func dockerContract(t *testing.T, args ...string) []byte {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "docker", args...).Output()
	if err != nil {
		t.Fatalf("docker %s: %v", args[0], err)
	}
	return bytes.TrimSpace(out)
}

func TestComputeContractA19Isolation(t *testing.T) {
	db, _ := recoveryDatabase(t)
	a, _, fixture := setupOn(t, db)
	engine := computeEngine(t, "contract-isolation")
	if err := engine.CheckLimits(t.Context()); err != nil {
		t.Fatalf("A19 requires an enforcing Docker daemon: %v", err)
	}
	service := compute.NewService(a, engine)
	t.Setenv("FIN_CONTRACT_CANARY", "synthetic-only")
	marker, err := os.MkdirTemp("/tmp", "fin-contract-canary-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(marker)
	if err = os.WriteFile(filepath.Join(marker, "test-only.txt"), []byte("synthetic value"), 0600); err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		r   compute.Result
		err error
	}
	var requests []compute.Request
	responses := make(chan outcome, 2)
	ctx, cancel := context.WithCancel(t.Context())
	var jobs sync.WaitGroup
	defer func() { cancel(); jobs.Wait() }()
	for _, symbol := range []string{"BTCUSDT", "ETHUSDT"} {
		d := fixture.Dataset
		d.Symbol = symbol
		m, err := a.SaveDataset(ctx, d)
		if err != nil {
			t.Fatal(err)
		}
		req := computeRequest(m.ID)
		requests = append(requests, req)
		jobs.Go(func() { r, err := service.Run(ctx, req); responses <- outcome{r, err} })
	}
	// Wait for both fixed, short-lived fixture containers to be running at once.
	end := time.Now().Add(20 * time.Second)
	var ids []string
	for len(ids) != 2 {
		select {
		case v := <-responses:
			t.Fatalf("job exited before simultaneous inspection: %v", v.err)
		default:
		}
		ids = nil
		for _, r := range requests {
			p := dockerContract(t, "ps", "--no-trunc", "-q", "--filter", "label=fin-agent.job="+r.JobID)
			if len(p) > 0 {
				ids = append(ids, string(p))
			}
		}
		if time.Now().After(end) {
			t.Fatal("two running containers not observed")
		}
		if len(ids) != 2 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	var inspected []container.InspectResponse
	if err = json.Unmarshal(dockerContract(t, "inspect", ids[0], ids[1]), &inspected); err != nil || len(inspected) != 2 {
		t.Fatal(err)
	}
	hashes := map[string]string{}
	dirs := map[string]bool{}
	for i, c := range inspected {
		r := requests[i]
		h := c.HostConfig
		if c.State == nil || !c.State.Running || c.Config.User != "65532:65532" || h.NetworkMode != "none" || !h.ReadonlyRootfs || h.Privileged ||
			h.PidMode != "" || h.IpcMode != "none" || !slices.Contains(h.CapDrop, "ALL") || !slices.Contains(h.SecurityOpt, "no-new-privileges") ||
			h.NanoCPUs != 1_000_000_000 || h.Memory != 1<<30 || h.MemorySwap != 1<<30 || h.PidsLimit == nil || *h.PidsLimit != 64 ||
			h.LogConfig.Type != "none" || !strings.Contains(h.Tmpfs["/tmp"], "size=128m") || len(h.Mounts) != 1 ||
			c.Config.Labels["fin-agent.job"] != r.JobID {
			t.Fatal("unexpected isolation or resource settings", r.JobID)
		}
		bind := h.Mounts[0]
		if bind.Type != "bind" || !bind.ReadOnly || bind.Target != "/input/bars.parquet" || filepath.Base(bind.Source) != "bars.parquet" {
			t.Fatal("input mount")
		}
		dir := filepath.Dir(bind.Source)
		dirs[dir] = true
		st, err := os.Stat(dir)
		if err != nil || st.Mode().Perm() != 0700 {
			t.Fatal("input directory permissions", err)
		}
		files, err := os.ReadDir(dir)
		if err != nil || len(files) != 1 {
			t.Fatal("unexpected sibling input", err)
		}
		file, err := os.ReadFile(bind.Source)
		if err != nil {
			t.Fatal(err)
		}
		hashes[r.DatasetID] = evidence.Hash(file)
	}
	if len(dirs) != 2 || len(hashes) != 2 || hashes[requests[0].DatasetID] == hashes[requests[1].DatasetID] {
		t.Fatal("inputs were shared")
	}
	if _, err = service.Run(ctx, requests[0]); !errors.Is(err, compute.ErrDuplicate) {
		t.Fatal("active id", err)
	}
	third := computeRequest(requests[0].DatasetID)
	third.Deadline = time.Now().Add(150 * time.Millisecond)
	if _, err = service.Run(ctx, third); !errors.Is(err, compute.ErrQueue) {
		t.Fatal("third job", err)
	}
	for range requests {
		v := <-responses
		if v.err != nil || hashes[v.r.Indicators.DatasetID] != v.r.Indicators.InputHash {
			t.Fatal(v.r, v.err)
		}
		delete(hashes, v.r.Indicators.DatasetID)
	}
	for dir := range dirs {
		if _, err = os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("staging directory remains", err)
		}
	}
	t.Log("concurrent_containers=2 private_inputs=2 visible_files_per_job=1 cpu=1 ram=1GiB extra_swap=0 pids=64 tmpfs=128MiB net=lo seccomp=2 privileges=0 foreign_mounts=0 queue_timeout=true")
}

func TestComputeContractMaximumParquetWindow(t *testing.T) {
	db, _ := recoveryDatabase(t)
	a, _, _ := setupOn(t, db)
	engine := computeEngine(t, "fixed-indicators")
	service := compute.NewService(a, engine)
	prices := make([]string, 10000)
	for i := range prices {
		prices[i] = "100.000000000000000001"
	}
	prices[len(prices)-1] = "100.000000000000000002"
	d := indicatorBars(t, 1735689600000, indicatorSeries{Symbol: "ETHUSDT", Closes: prices}, len(prices))
	m, err := a.SaveDataset(t.Context(), d)
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Run(t.Context(), computeRequest(m.ID))
	if err != nil {
		t.Fatal(err)
	}
	got := result.Indicators
	if got.Window.Rows != 10000 || got.Quality != "OK" || got.InputHash == m.ID || got.Metrics.RSI == nil || *got.Metrics.RSI != 100 ||
		got.Metrics.Volatility == nil || *got.Metrics.Volatility <= 0 {
		t.Fatal(got)
	}
	t.Logf("parquet_rows=10000 last_price_increment=1e-18 RSI=100 volatility=%.17g", *got.Metrics.Volatility)
}

func TestComputeContractA21ZeroExit(t *testing.T) {
	db, _ := recoveryDatabase(t)
	a, _, fixture := setupOn(t, db)
	engine := computeEngine(t, "contract-invalid")
	if err := engine.CheckLimits(t.Context()); err != nil {
		t.Fatalf("A21 requires an enforcing Docker daemon: %v", err)
	}
	service := compute.NewService(a, engine)
	for i, kind := range []string{"truncated-json", "NaN", "overflowing-number", "wrong-physical-hash"} {
		t.Run(kind, func(t *testing.T) {
			d := fixture.Dataset
			d.Bars = d.Bars[:21+i]
			d.AsOf = d.Bars[len(d.Bars)-1].CloseTime + 1
			m, err := a.SaveDataset(t.Context(), d)
			if err != nil {
				t.Fatal(err)
			}
			r, err := service.Run(t.Context(), computeRequest(m.ID))
			if !errors.Is(err, analysis.ErrIndicatorResult) || r.JobID != "" || r.Indicators.Quality != "" {
				t.Fatal(r, err)
			}
			t.Logf("process_exit=0 output=%s error=%s usable_result=false", kind, analysis.ErrIndicatorResult)
		})
	}
}

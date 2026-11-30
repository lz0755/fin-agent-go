//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type computeProcess struct {
	cmd        *exec.Cmd
	done       chan struct{}
	err        error
	diagnostic bytes.Buffer
	once       sync.Once
	client     *http.Client
}

func computeRuntime(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "fin-job-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}
func installedFixture(t *testing.T, image string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "compute-executor")
	src, err := os.Open("../bin/compute-executor")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(dst, src)
	if err = errors.Join(err, dst.Close()); err != nil {
		t.Fatal(err)
	}
	iid, err := os.ReadFile(filepath.Join("../bin", image+".iid"))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "fixed-indicators.iid"), iid, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func (p *computeProcess) stop(t *testing.T, kill bool) {
	t.Helper()
	p.once.Do(func() {
		sig := syscall.SIGTERM
		if kill {
			sig = syscall.SIGKILL
		}
		_ = p.cmd.Process.Signal(sig)
		select {
		case <-p.done:
			if kill {
				var ex *exec.ExitError
				if !errors.As(p.err, &ex) || ex.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Errorf("worker exit: %v", p.err)
				}
			} else if p.err != nil {
				t.Errorf("worker: %v %s", p.err, p.diagnostic.Bytes())
			}
		case <-time.After(18 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
			t.Error("worker failed to stop")
		}
		p.client.CloseIdleConnections()
	})
}
func launchCompute(t *testing.T, dsn, cfg, dir, bin string) *computeProcess {
	t.Helper()
	socket := filepath.Join(dir, "executor.sock")
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	p := &computeProcess{cmd: exec.Command(bin, "-config", cfg, "-runtime-dir", dir), done: make(chan struct{}), client: &http.Client{Transport: tr, Timeout: 75 * time.Second}}
	p.cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "DOCKER_HOST=" + os.Getenv("DOCKER_HOST"), "FIN_DATABASE_URL=" + dsn, "FIN_CONTRACT_CANARY=synthetic", "GORACE=atexit_sleep_ms=0"}
	p.cmd.Stderr = &p.diagnostic
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() { p.stop(t, false) })
	end := time.Now().Add(15 * time.Second)
	for {
		select {
		case <-p.done:
			t.Fatalf("worker exited at startup: %s", p.diagnostic.Bytes())
		default:
		}
		c, err := net.DialTimeout("unix", socket, 80*time.Millisecond)
		if err == nil {
			c.Close()
			break
		}
		if time.Now().After(end) {
			t.Fatal("executor socket unavailable", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	st, err := os.Stat(socket)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("socket permissions", err)
	}
	return p
}

func archivedWindow(t *testing.T, a store.Archive, fx store.Fixture, n int) string {
	t.Helper()
	d := fx.Dataset
	d.Bars = d.Bars[:n]
	d.AsOf = d.Bars[n-1].CloseTime + 1
	m, err := a.SaveDataset(t.Context(), d)
	if err != nil {
		t.Fatal(err)
	}
	return m.ID
}

type computeReply struct {
	status int
	body   []byte
	err    error
}

func requestJob(c *http.Client, ctx context.Context, r compute.Request) <-chan computeReply {
	ch := make(chan computeReply, 1)
	go func() {
		b, err := json.Marshal(r)
		if err != nil {
			ch <- computeReply{err: err}
			return
		}
		req, err := http.NewRequestWithContext(ctx, "POST", "http://compute/v1/jobs", bytes.NewReader(b))
		if err != nil {
			ch <- computeReply{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := c.Do(req)
		if err != nil {
			ch <- computeReply{err: err}
			return
		}
		defer res.Body.Close()
		b, err = io.ReadAll(io.LimitReader(res.Body, 1<<19))
		ch <- computeReply{res.StatusCode, b, err}
	}()
	return ch
}
func wantReply(t *testing.T, ch <-chan computeReply, status int, code string) {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil || r.status != status {
			t.Fatalf("reply=%d %s %v; want %d %s", r.status, r.body, r.err, status, code)
		}
		if code != "" {
			var f map[string]string
			if json.Unmarshal(r.body, &f) != nil || f["error"] != code {
				t.Fatal(string(r.body), code)
			}
		}
	case <-time.After(40 * time.Second):
		t.Fatal("job reply timed out")
	}
}
func statusURL(job, run string) string {
	url := "http://compute/v1/jobs/" + job
	if run != "" {
		url += "/attempts/" + run
	}
	return url
}
func jobStatus(t *testing.T, c *http.Client, method, url string) (compute.JobStatus, int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var j compute.JobStatus
	if res.StatusCode == 200 {
		if err = json.NewDecoder(res.Body).Decode(&j); err != nil {
			t.Fatal(err)
		}
	} else if res.StatusCode != 404 {
		t.Fatal("unexpected status response", res.StatusCode)
	}
	return j, res.StatusCode
}
func awaitJob(t *testing.T, c *http.Client, job, run, state, clean string) compute.JobStatus {
	t.Helper()
	end := time.Now().Add(14 * time.Second)
	for {
		j, code := jobStatus(t, c, "GET", statusURL(job, run))
		if code == 200 && j.State == state && (clean == "" || j.CleanupStatus == clean) {
			return j
		}
		if time.Now().After(end) {
			t.Fatalf("wanted %s/%s, last=%+v", state, clean, j)
		}
		time.Sleep(30 * time.Millisecond)
	}
}
func explicitCancel(t *testing.T, c *http.Client, j compute.JobStatus) compute.JobStatus {
	t.Helper()
	r, code := jobStatus(t, c, "POST", statusURL(j.JobID, j.RunID)+"/cancel")
	if code != 200 {
		t.Fatal(code)
	}
	return r
}
func actualContainer(t *testing.T, run string, running bool) string {
	t.Helper()
	args := []string{"ps", "-aq", "--no-trunc", "--filter", "label=fin-agent.run=" + run}
	if running {
		args = append(args, "--filter", "status=running")
	}
	return string(dockerContract(t, args...))
}
func assertRemoved(t *testing.T, dir string, j compute.JobStatus) {
	t.Helper()
	if id := actualContainer(t, j.RunID, false); id != "" {
		t.Fatal("remaining container", id)
	}
	if _, err := os.Stat(filepath.Join(dir, "inputs", j.RunID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("remaining input", err)
	}
	if !j.ContainerAbsent || j.CleanupStatus != "CLEAN" {
		t.Fatal("unclean", j)
	}
}
func requireLifecycleEngine(t *testing.T) {
	t.Helper()
	e := computeEngine(t, "lifecycle-fixture")
	if err := e.CheckLimits(t.Context()); err != nil {
		t.Fatal(fmt.Errorf("real lifecycle requires an enforcing Docker daemon: %w", err))
	}
}

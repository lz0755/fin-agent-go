//go:build integration

package integration

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

func TestComputeResourceA18(t *testing.T) {
	if err := computeEngine(t, "resource-fixture").CheckLimits(t.Context()); err != nil {
		t.Fatalf("A18 requires enforced cgroup limits: %v", err)
	}
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	dir := computeRuntime(t)
	cfg := recoveryConfig(t, "resource", a.Dir)
	p := launchCompute(t, dsn, cfg, dir, installedFixture(t, "resource-fixture"))
	socket := filepath.Join(dir, "executor.sock")
	goodID := archivedWindow(t, a, fx, 24)
	healthy := func(t *testing.T, job, label string) compute.JobStatus {
		t.Helper()
		cmd := recoveryCommand(t.Context(), dsn, cfg, "compute-indicators", socket, job, goodID)
		cmd.Env = []string{"PATH=/no-docker-cli", "FIN_DATABASE_URL=" + dsn}
		var ok computeclient.Result
		cliJSON(t, cmd, &ok, "")
		j, code := jobStatus(t, p.client, "GET", statusURL(job, ok.RunID))
		x := ok.Indicators
		if code != 200 || j.RunID == "" || ok.JobID != job || j.State != "SUCCEEDED" || j.Indicators == nil ||
			j.InputHash == goodID || j.InputHash != x.InputHash || x.DatasetID != goodID || x.Window.Rows != 24 ||
			x.Quality != "OK" || x.Metrics.RSI == nil || *x.Metrics.RSI != 100 || x.Metrics.Bollinger == nil || x.Metrics.Bollinger.Middle != 59990.5 ||
			j.ExitCode == nil || *j.ExitCode != 0 || j.OOMKilled == nil || *j.OOMKilled || j.StdoutBytes == nil || *j.StdoutBytes <= 0 {
			t.Fatal("healthy receipt", j, x)
		}
		recordPerformanceJob(t, dir, label, j)
		return j
	}
	const job = "resource-series"
	for _, tc := range []struct {
		name         string
		rows         int
		code, stream string
	}{
		{"stdout", 21, compute.ErrOutputLimit.Error(), "stdout"},
		{"stderr", 22, compute.ErrOutputLimit.Error(), "stderr"},
		{"bad-json", 20, analysis.ErrIndicatorResult.Error(), ""},
		{"ordinary-exit-137", 19, compute.ErrExit.Error(), ""},
		{"cgroup-memory", 23, compute.ErrMemory.Error(), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := archivedWindow(t, a, fx, tc.rows)
			fail := make(chan error, 1)
			go func() {
				_, err := computeclient.Calculate(t.Context(), socket, a, job, id)
				fail <- err
			}()
			var peer compute.JobStatus
			if tc.code == compute.ErrMemory.Error() {
				running := awaitJob(t, p.client, job, "", "RUNNING", "")
				if got := actualContainer(t, running.RunID, true); got == "" {
					t.Fatal("memory job did not start")
				}
				peer = healthy(t, "healthy-peer", "a18/cgroup-memory/peer")
			}
			var failure *computeclient.Failure
			if err := <-fail; !errors.As(err, &failure) || failure.HTTPStatus != 422 || failure.Code != tc.code || len(failure.RunID) != 32 {
				t.Fatal("job error/attempt", err)
			}
			j, status := jobStatus(t, p.client, "GET", statusURL(job, failure.RunID))
			if status != 200 || j.RunID != failure.RunID || j.JobID != job || j.DatasetID != id || j.ToolID != compute.ToolID ||
				!strings.HasPrefix(j.ImageDigest, "sha256:") || !evidence.DigestPattern.MatchString(j.InputHash) || j.InputHash == id ||
				j.InputRows == nil || *j.InputRows != tc.rows || j.InputBytes == nil || *j.InputBytes <= 0 ||
				j.PreparingAt == nil || j.StartedAt == nil || j.FinishedAt == nil || j.CleanupAt == nil ||
				j.PreparingAt.Before(j.CreatedAt) || j.StartedAt.Before(*j.PreparingAt) || j.FinishedAt.Before(*j.StartedAt) || j.CleanupAt.Before(*j.FinishedAt) ||
				j.State != "FAILED" || j.Error != tc.code || j.Indicators != nil || !j.ExitObserved || j.CleanupFailures != 0 ||
				j.ExitCode == nil || j.OOMKilled == nil || j.StdoutBytes == nil || j.StderrBytes == nil ||
				*j.StdoutBytes > analysis.MaxResultBytes || *j.StderrBytes > compute.MaxStderrBytes || j.OutputLimitStream != tc.stream {
				t.Fatal("fault receipt", j)
			}
			recordPerformanceJob(t, dir, "a18/"+tc.name+"/fault", j)
			oom := tc.code == compute.ErrMemory.Error()
			if *j.OOMKilled != oom || (oom || tc.rows == 19) && *j.ExitCode != 137 ||
				tc.rows == 20 && (*j.ExitCode != 0 || *j.StdoutBytes == 0) ||
				tc.stream == "stdout" && (*j.StdoutBytes == 0 || *j.StderrBytes != 0) ||
				tc.stream == "stderr" && (*j.StderrBytes == 0 || *j.StdoutBytes != 0) {
				t.Fatal("failed to distinguish cause", j)
			}
			var sampled int64
			if j.MemorySampleMaxBytes != nil {
				sampled = *j.MemorySampleMaxBytes
			}
			if oom && (sampled <= 0 || peer.FinishedAt == nil || !peer.FinishedAt.Before(*j.FinishedAt) || peer.CreatedAt.Before(*j.StartedAt)) {
				t.Fatal("concurrent healthy job or memory sample missing", j, peer)
			}
			later := healthy(t, job, "a18/"+tc.name+"/next")
			old, status := jobStatus(t, p.client, "GET", statusURL(job, failure.RunID))
			if status != 200 || old.RunID != j.RunID || old.Error != tc.code || later.RunID == old.RunID {
				t.Fatal("attempt history", old, later)
			}
			t.Logf("rows=%d code=%s stdout_read=%d stderr_read=%d limit_stream=%q exit=%d oom=%t sample_max_bytes=%d reported_peak_available=%t cleanup=%s remaining_containers=0 remaining_inputs=0 peer_completed_during_fault=%t same_worker_next=SUCCEEDED",
				tc.rows, tc.code, *j.StdoutBytes, *j.StderrBytes, j.OutputLimitStream, *j.ExitCode, *j.OOMKilled, sampled, j.MemoryPeakBytes != nil, j.CleanupStatus, oom)
		})
	}
}

func TestComputeResourceUpgradeAndEarlyFailure(t *testing.T) {
	ctx := t.Context()
	db, dsn := recoveryDatabase(t)
	schemaThrough(t, db, "019_calculation_jobs.sql")
	dir := computeRuntime(t)
	worker := evidence.Hash([]byte("fin-agent/compute/v1:" + dir))
	run := strings.Repeat("1", 32)
	_, err := db.Exec(ctx, `INSERT INTO calculation_jobs(worker_id,run_id,job_id,state,error_code,finished_at,cleanup_status,container_absent)
        VALUES($1,$2,'old-run','FAILED','JOB_PROCESS_FAILED',clock_timestamp(),'CLEAN',true)`, worker, run)
	if err != nil {
		t.Fatal(err)
	}
	a, _, _ := setupOn(t, db)
	cfg := recoveryConfig(t, "upgrade", a.Dir)
	p := launchCompute(t, dsn, cfg, dir, "../bin/compute-executor")
	old, code := jobStatus(t, p.client, "GET", statusURL("old-run", run))
	if code != 200 || old.State != "FAILED" || old.PreparingAt != nil || old.InputHash != "" || old.StdoutBytes != nil ||
		old.ExitCode != nil || old.OOMKilled != nil || old.MemorySampleMaxBytes != nil || old.MemoryPeakBytes != nil {
		t.Fatal("legacy observations", old)
	}
	socket := filepath.Join(dir, "executor.sock")
	_, err = computeclient.Calculate(ctx, socket, a, "missing-snapshot", strings.Repeat("f", 64))
	var failure *computeclient.Failure
	if !errors.As(err, &failure) || failure.HTTPStatus != 404 || failure.Code != evidence.ErrMissing.Error() || failure.RunID == "" {
		t.Fatal(err)
	}
	missing, code := jobStatus(t, p.client, "GET", statusURL("missing-snapshot", failure.RunID))
	if code != 200 || missing.State != "FAILED" || missing.PreparingAt == nil || missing.StartedAt != nil ||
		missing.InputBytes != nil || missing.StdoutBytes != nil || missing.OOMKilled != nil || missing.ExitObserved || missing.Indicators != nil {
		t.Fatal("pre-start evidence", missing)
	}
	assertRemoved(t, dir, missing)
	t.Log("migration_019_to_020=preserved historical_telemetry=null missing_dataset=404 exact_failed_run=true container_started=false")
}

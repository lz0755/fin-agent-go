//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

func TestComputeLifecycleA17TimeoutAndCancel(t *testing.T) {
	requireLifecycleEngine(t)
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	dir := computeRuntime(t)
	cfg, bin := recoveryConfig(t, "lifecycle", a.Dir), installedFixture(t, "lifecycle-fixture")
	p := launchCompute(t, dsn, cfg, dir, bin)
	slow := archivedWindow(t, a, fx, 23)
	fast := archivedWindow(t, a, fx, 24)
	timed := computeRequest(slow)
	timed.Deadline = time.Now().Add(5 * time.Second)
	reply := requestJob(p.client, t.Context(), timed)
	started := awaitJob(t, p.client, timed.JobID, "", "RUNNING", "PENDING")
	if actualContainer(t, started.RunID, true) == "" {
		t.Fatal("timed job never ran")
	}
	wantReply(t, reply, 408, compute.ErrDeadline.Error())
	done := awaitJob(t, p.client, timed.JobID, started.RunID, "TIMED_OUT", "CLEAN")
	recordPerformanceJob(t, dir, "a17/timeout", done)
	if !done.KillSent || !done.ExitObserved || done.Error != compute.ErrDeadline.Error() || done.Indicators != nil {
		t.Fatal(done)
	}

	// Both slots are occupied, so a cancelled queued job never reaches Docker.
	first, second := computeRequest(slow), computeRequest(slow)
	first.JobID = timed.JobID
	clientCtx, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	firstReply := requestJob(p.client, t.Context(), first)
	secondReply := requestJob(p.client, clientCtx, second)
	two := awaitJob(t, p.client, second.JobID, "", "RUNNING", "PENDING")
	one := awaitJob(t, p.client, first.JobID, "", "RUNNING", "PENDING")
	stale := explicitCancel(t, p.client, done)
	if stale.RunID != done.RunID || stale.State != "TIMED_OUT" || stale.CancelRequested || one.RunID == done.RunID {
		t.Fatal(stale, one)
	}
	if actualContainer(t, one.RunID, true) == "" || actualContainer(t, two.RunID, true) == "" {
		t.Fatal("expected two independent running jobs")
	}
	queued := computeRequest(fast)
	qReply := requestJob(p.client, t.Context(), queued)
	q := awaitJob(t, p.client, queued.JobID, "", "QUEUED", "PENDING")
	explicitCancel(t, p.client, q)
	wantReply(t, qReply, 408, compute.ErrCancelled.Error())
	q = awaitJob(t, p.client, q.JobID, q.RunID, "CANCELLED", "CLEAN")
	recordPerformanceJob(t, dir, "a17/queued_cancel", q)
	if q.StartedAt != nil || q.KillSent || !q.CancelRequested {
		t.Fatal(q)
	}

	explicitCancel(t, p.client, one)
	disconnect()
	wantReply(t, firstReply, 408, compute.ErrCancelled.Error())
	select {
	case r := <-secondReply:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatal(r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("disconnect failed")
	}
	for index, x := range []compute.JobStatus{one, two} {
		j := awaitJob(t, p.client, x.JobID, x.RunID, "CANCELLED", "CLEAN")
		if !j.KillSent || !j.ExitObserved || j.Indicators != nil {
			t.Fatal(j)
		}
		recordPerformanceJob(t, dir, []string{"a17/running_cancel", "a17/disconnect"}[index], j)
	}
	shutdown := computeRequest(slow)
	departing := requestJob(p.client, t.Context(), shutdown)
	last := awaitJob(t, p.client, shutdown.JobID, "", "RUNNING", "PENDING")
	p.stop(t, false)
	wantReply(t, departing, 408, compute.ErrCancelled.Error())
	p = launchCompute(t, dsn, cfg, dir, bin)
	last = awaitJob(t, p.client, last.JobID, last.RunID, "CANCELLED", "CLEAN")
	recordPerformanceJob(t, dir, "a17/shutdown", last)
	if !last.KillSent || !last.ExitObserved {
		t.Fatal(last)
	}
	healthy := computeRequest(fast)
	wantReply(t, requestJob(p.client, t.Context(), healthy), 200, "")
	j := awaitJob(t, p.client, healthy.JobID, "", "SUCCEEDED", "CLEAN")
	if j.Indicators == nil || j.Indicators.DatasetID != fast {
		t.Fatal(j)
	}
	recordPerformanceJob(t, dir, "a17/healthy", j)
	t.Log("timeout_running=true explicit_cancel_running=true disconnect_running=true queue_cancel_before_start=true graceful_shutdown=true kill_wait_remove_confirmed=4 stale_cancel_changed_new_attempt=false remaining_containers=0 remaining_input_dirs=0 next_job=SUCCEEDED")
}

func TestComputeLifecycleA17Quarantine(t *testing.T) {
	requireLifecycleEngine(t)
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	dir := computeRuntime(t)
	p := launchCompute(t, dsn, recoveryConfig(t, "quarantine", a.Dir), dir, installedFixture(t, "lifecycle-fixture"))
	r := computeRequest(archivedWindow(t, a, fx, 20))
	out := requestJob(p.client, t.Context(), r)
	j := awaitJob(t, p.client, r.JobID, "", "RUNNING", "PENDING")
	marker := filepath.Join(dir, "inputs", j.RunID, "test-only-hold")
	if err := os.WriteFile(marker, []byte("synthetic"), 0600); err != nil {
		t.Fatal(err)
	}
	wantReply(t, out, 503, compute.ErrCleanup.Error())
	bad := awaitJob(t, p.client, r.JobID, j.RunID, "SUCCEEDED", "QUARANTINED")
	if !bad.ContainerAbsent || !bad.ExitObserved || bad.Indicators != nil || bad.CleanupFailures < 1 || bad.LastCleanupError != "UNEXPECTED_INPUT_ENTRY" {
		t.Fatal(bad)
	}
	recordPerformanceJob(t, dir, "a17/quarantined", bad)
	res, err := p.client.Get("http://compute/v1/quarantine")
	if err != nil {
		t.Fatal(err)
	}
	var entries []compute.JobStatus
	err = json.NewDecoder(res.Body).Decode(&entries)
	res.Body.Close()
	if err != nil || len(entries) != 1 || entries[0].RunID != j.RunID {
		t.Fatal(entries, err)
	}
	good := computeRequest(archivedWindow(t, a, fx, 24))
	wantReply(t, requestJob(p.client, t.Context(), good), 503, compute.ErrQuarantine.Error())
	if err = os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	fixed := awaitJob(t, p.client, r.JobID, j.RunID, "SUCCEEDED", "CLEAN")
	if fixed.CleanupAttempts <= bad.CleanupAttempts || fixed.CleanupFailures < 1 || fixed.LastCleanupError != bad.LastCleanupError || fixed.Indicators == nil {
		t.Fatal(fixed)
	}
	recordPerformanceJob(t, dir, "a17/remediated", fixed)
	// The reaper finishes its pass before restoring admission.
	for i := 0; ; i++ {
		good = computeRequest(good.DatasetID)
		x := <-requestJob(p.client, t.Context(), good)
		if x.status == 200 {
			j := awaitJob(t, p.client, good.JobID, "", "SUCCEEDED", "CLEAN")
			recordPerformanceJob(t, dir, "a17/after_quarantine", j)
			break
		}
		if i >= 20 || x.status != 503 || !strings.Contains(string(x.body), compute.ErrQuarantine.Error()) {
			t.Fatal(x)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("valid_calculation_cleanup_failure=503 saved_state=SUCCEEDED hidden_result=true quarantine_rows=1 cleanup_attempts=%d recorded_failures=%d retained_reason=%s remaining_containers=0 next_job=SUCCEEDED", fixed.CleanupAttempts, fixed.CleanupFailures, fixed.LastCleanupError)
}

func TestComputeLifecycleA20WorkerRestart(t *testing.T) {
	requireLifecycleEngine(t)
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	cfg := recoveryConfig(t, "restart-job", a.Dir)
	dir := computeRuntime(t)
	bin := installedFixture(t, "lifecycle-fixture")
	p := launchCompute(t, dsn, cfg, dir, bin)
	other := launchCompute(t, dsn, cfg, computeRuntime(t), bin)
	source := archivedWindow(t, a, fx, 23)
	r, foreign := computeRequest(source), computeRequest(source)
	response := requestJob(p.client, t.Context(), r)
	otherResponse := requestJob(other.client, t.Context(), foreign)
	live := awaitJob(t, p.client, r.JobID, "", "RUNNING", "PENDING")
	neighbour := awaitJob(t, other.client, foreign.JobID, "", "RUNNING", "PENDING")
	id := actualContainer(t, live.RunID, true)
	if id == "" {
		t.Fatal("running orphan required")
	}
	died := time.Now()
	p.stop(t, true)
	if v := <-response; v.err == nil {
		t.Fatal("killed worker returned a result", v)
	}
	if actualContainer(t, live.RunID, true) != id {
		t.Fatal("did not observe orphan after SIGKILL")
	}
	restarted := launchCompute(t, dsn, cfg, dir, bin)
	final := awaitJob(t, restarted.client, r.JobID, live.RunID, "FAILED", "CLEAN")
	if final.Error != compute.ErrInterrupted.Error() || !final.KillSent || !final.ExitObserved || final.Indicators != nil {
		t.Fatal(final)
	}
	assertRemoved(t, dir, final)
	elapsed := time.Since(died)
	if actualContainer(t, neighbour.RunID, true) == "" {
		t.Fatal("reaped another worker's container")
	}
	explicitCancel(t, other.client, neighbour)
	wantReply(t, otherResponse, 408, compute.ErrCancelled.Error())

	// Remove the old archive with a newer one present. Recovery does not relaunch the old
	// job, and an explicit new request for the lost ID fails without substituting data.
	recent := archivedWindow(t, a, fx, 24)
	if err := os.Remove(filepath.Join(a.Dir, source+".json")); err != nil {
		t.Fatal(err)
	}
	missing := computeRequest(source)
	wantReply(t, requestJob(restarted.client, t.Context(), missing), 404, evidence.ErrMissing.Error())
	m := awaitJob(t, restarted.client, missing.JobID, "", "FAILED", "CLEAN")
	if m.StartedAt != nil || m.Error != evidence.ErrMissing.Error() || m.DatasetID != source {
		t.Fatal(m)
	}
	good := computeRequest(recent)
	wantReply(t, requestJob(restarted.client, t.Context(), good), 200, "")
	var count int
	if err := db.QueryRow(t.Context(), "SELECT count(*) FROM calculation_jobs WHERE job_id=$1", r.JobID).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	t.Logf("worker_signal=SIGKILL live_orphan_after_death=true recovery_ms=%d old_job_attempts=%d kill_wait_remove=true foreign_worker_still_running=true missing_archive=404 fallback_reads=0 next_job=SUCCEEDED", elapsed.Milliseconds(), count)
}

func TestComputeLifecycleA20TrustedTimeout(t *testing.T) {
	requireLifecycleEngine(t)
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	cfg := recoveryConfig(t, "worker-down", a.Dir)
	dir := computeRuntime(t)
	bin := installedFixture(t, "lifecycle-fixture")
	p := launchCompute(t, dsn, cfg, dir, bin)
	r := computeRequest(archivedWindow(t, a, fx, 21))
	ch := requestJob(p.client, t.Context(), r)
	j := awaitJob(t, p.client, r.JobID, "", "RUNNING", "PENDING")
	id := actualContainer(t, j.RunID, true)
	if id == "" {
		t.Fatal("running job required")
	}
	start := time.Now()
	p.stop(t, true)
	if v := <-ch; v.err == nil {
		t.Fatal(v)
	}
	wait, stop := context.WithTimeout(t.Context(), 37*time.Second)
	defer stop()
	output, err := exec.CommandContext(wait, "docker", "wait", id).Output()
	if err != nil || strings.TrimSpace(string(output)) != "124" {
		t.Fatal("trusted timeout exit", string(output), err)
	}
	elapsed := time.Since(start)
	if elapsed > 37*time.Second || elapsed < 22*time.Second {
		t.Fatal("unexpected timeout", elapsed)
	}
	if actualContainer(t, j.RunID, false) != id || actualContainer(t, j.RunID, true) != "" {
		t.Fatal("expected exited container pending restart")
	}
	next := launchCompute(t, dsn, cfg, dir, bin)
	final := awaitJob(t, next.client, j.JobID, j.RunID, "FAILED", "CLEAN")
	assertRemoved(t, dir, final)
	if final.KillSent || !final.ExitObserved || final.Indicators != nil {
		t.Fatal(final)
	}
	t.Logf("worker_down_ms=%d trusted_wrapper_exit=124 startup_observed_exit=true unnecessary_kill=false remaining_resources=0", elapsed.Milliseconds())
}

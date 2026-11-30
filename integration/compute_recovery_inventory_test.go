//go:build integration

package integration

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// A created (never started) disposable container exercises real Docker discovery and
// removal even on a local daemon that cannot enforce cgroups for actual compute jobs.
func TestComputeLifecycleRecoveredInventory(t *testing.T) {
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	cfg := recoveryConfig(t, "inventory", a.Dir)
	dir := computeRuntime(t)
	owner := evidence.Hash([]byte("fin-agent/compute/v1:" + dir))
	disk := "10000000000000000000000000000001"
	containerRun := "10000000000000000000000000000002"
	// Make resource identities unique across independent CI and local runs.
	disk = evidence.Hash([]byte(dir + disk))[:32]
	containerRun = evidence.Hash([]byte(dir + containerRun))[:32]
	input := filepath.Join(dir, "inputs", disk)
	if err := os.MkdirAll(input, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(input, "fixture-hold")
	if err := os.WriteFile(marker, []byte("synthetic"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := os.ReadFile("../bin/fixed-indicators.iid")
	if err != nil {
		t.Fatal(err)
	}
	id := string(dockerContract(t, "create", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL", "--user", "65532:65532",
		"--label", "fin-agent.compute=v1", "--label", "fin-agent.worker="+owner, "--label", "fin-agent.run="+containerRun,
		"--name", "fin-compute-"+containerRun, string(ref)))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })
	source := archivedWindow(t, a, fx, 24)
	insert := func(run, job string, cancel bool) {
		_, err := db.Exec(t.Context(), `INSERT INTO calculation_jobs(worker_id,run_id,job_id,dataset_id,tool_id,image_digest,deadline,state,cancel_requested)
            VALUES ($1,$2,$3,$4,$5,$6,now()+interval '1 minute','QUEUED',$7)`, owner, run, job, source, compute.ToolID, string(ref), cancel)
		if err != nil {
			t.Fatal(err)
		}
	}
	interrupted := evidence.Hash([]byte(dir + "queued"))[:32]
	cancelled := evidence.Hash([]byte(dir + "cancelled"))[:32]
	insert(interrupted, "queued-before-crash", false)
	insert(cancelled, "cancel-before-crash", true)
	stale := evidence.Hash([]byte(dir + "stale-id"))[:32]
	staleID := string(dockerContract(t, "create", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL", "--user", "65532:65532",
		"--label", "fin-agent.compute=v1", "--label", "fin-agent.worker="+owner, "--label", "fin-agent.run="+stale,
		"--name", "fin-compute-"+stale, string(ref)))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", staleID).Run() })
	insert(stale, "stale-container-id", false)
	if _, err = db.Exec(t.Context(), "UPDATE calculation_jobs SET state='PREPARING',docker_planned=true,container_id=$3 WHERE worker_id=$1 AND run_id=$2", owner, stale, strings.Repeat("0", 64)); err != nil {
		t.Fatal(err)
	}
	p := launchCompute(t, dsn, cfg, dir, "../bin/compute-executor")
	prev := awaitJob(t, p.client, "queued-before-crash", interrupted, "FAILED", "CLEAN")
	if prev.Error != compute.ErrInterrupted.Error() || prev.StartedAt != nil {
		t.Fatal(prev)
	}
	prev = awaitJob(t, p.client, "cancel-before-crash", cancelled, "CANCELLED", "CLEAN")
	if !prev.CancelRequested || prev.StartedAt != nil || prev.Error != compute.ErrCancelled.Error() {
		t.Fatal(prev)
	}
	recovered := awaitJob(t, p.client, "stale-container-id", stale, "FAILED", "CLEAN")
	assertRemoved(t, dir, recovered)
	var auditedID string
	err = db.QueryRow(t.Context(), "SELECT container_id FROM calculation_jobs WHERE worker_id=$1 AND run_id=$2", owner, stale).Scan(&auditedID)
	if err != nil || auditedID != staleID {
		t.Fatal("verified container identity", auditedID, err)
	}
	if actualContainer(t, containerRun, false) != "" {
		t.Fatal("orphaned created container still present")
	}
	read := func(run string) (string, string, int) {
		var state, code string
		var failures int
		err := db.QueryRow(t.Context(), "SELECT cleanup_status,last_cleanup_error,cleanup_failures FROM calculation_jobs WHERE worker_id=$1 AND run_id=$2", owner, run).Scan(&state, &code, &failures)
		if err != nil {
			t.Fatal(err)
		}
		return state, code, failures
	}
	if st, _, _ := read(containerRun); st != "CLEAN" {
		t.Fatal(st)
	}
	if st, e, n := read(disk); st != "QUARANTINED" || e != "UNEXPECTED_INPUT_ENTRY" || n < 1 {
		t.Fatal(st, e, n)
	}
	blocked := computeRequest(source)
	wantReply(t, requestJob(p.client, t.Context(), blocked), 503, compute.ErrQuarantine.Error())
	if err = os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	end := time.Now().Add(10 * time.Second)
	for {
		st, e, n := read(disk)
		if st == "CLEAN" && e == "UNEXPECTED_INPUT_ENTRY" && n >= 1 {
			break
		}
		if time.Now().After(end) {
			t.Fatal(st, e, n)
		}
		time.Sleep(40 * time.Millisecond)
	}
	if _, err = os.Stat(input); !os.IsNotExist(err) {
		t.Fatal("orphan directory remains", err)
	}
	t.Log("real_created_orphan_removed=true stale_container_id_resolved_by_name=true orphan_directory_quarantined=true durable_reason_after_retry=UNEXPECTED_INPUT_ENTRY queued_job=FAILED pending_cancel=CANCELLED jobs_reexecuted=0")
}

func TestComputeLifecycleUnavailableDaemonRetainsInputs(t *testing.T) {
	db, _ := recoveryDatabase(t)
	a, _, _ := setupOn(t, db)
	dir := computeRuntime(t)
	owner := evidence.Hash([]byte("fin-agent/compute/v1:" + dir))
	run := evidence.Hash([]byte(dir + "unindexed"))[:32]
	input := filepath.Join(dir, "inputs", run)
	if err := os.MkdirAll(input, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(input, "bars.parquet")
	if err := os.WriteFile(path, []byte("synthetic input still owned by a possible container"), 0400); err != nil {
		t.Fatal(err)
	}
	t.Run("daemon unavailable", func(t *testing.T) {
		t.Setenv("DOCKER_HOST", "unix://"+filepath.Join(dir, "missing.sock"))
		engine := computeEngine(t, "fixed-indicators")
		svc, err := compute.OpenService(t.Context(), a, engine, dir)
		if err != nil {
			t.Fatal(err)
		}
		defer svc.Close()
		var st, reason string
		var absent bool
		err = db.QueryRow(t.Context(), "SELECT cleanup_status,last_cleanup_error,container_absent FROM calculation_jobs WHERE worker_id=$1 AND run_id=$2", owner, run).Scan(&st, &reason, &absent)
		if err != nil || st != "QUARANTINED" || reason != "CONTAINER_INSPECT_FAILED" || absent {
			t.Fatal(st, reason, absent, err)
		}
		if _, err = os.Stat(path); err != nil {
			t.Fatal("unconfirmed mount was discarded", err)
		}
	})
	svc, err := compute.OpenService(t.Context(), a, computeEngine(t, "fixed-indicators"), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	var st, reason string
	var absent bool
	err = db.QueryRow(t.Context(), "SELECT cleanup_status,last_cleanup_error,container_absent FROM calculation_jobs WHERE worker_id=$1 AND run_id=$2", owner, run).Scan(&st, &reason, &absent)
	if err != nil || st != "CLEAN" || reason != "CONTAINER_INSPECT_FAILED" || !absent {
		t.Fatal(st, reason, absent, err)
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	t.Log("daemon_unavailable=QUARANTINED retained_possible_mount=true daemon_restored=CLEAN previous_failure_visible=true")
}

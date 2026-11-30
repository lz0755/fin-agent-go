//go:build integration

package integration

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

// Read both the durable worker receipt and the actual run-labelled resources.
// Keep a quarantined observation even if a subsequent reaper pass succeeds.
func recordPerformanceJob(t *testing.T, dir, label string, j compute.JobStatus) {
	t.Helper()
	remaining := len(strings.Fields(actualContainer(t, j.RunID, false)))
	_, err := os.Lstat(filepath.Join(dir, "inputs", j.RunID))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	present := err == nil
	expected := "CLEAN"
	if label == "a17/quarantined" {
		expected = "QUARANTINED"
	}
	if j.RunID == "" || !j.ContainerAbsent || remaining != 0 || j.CleanupAt == nil || j.FinishedAt == nil ||
		j.CleanupStatus != expected || present != (expected == "QUARANTINED") {
		t.Fatal("worker observation differs from resource inventory", j, remaining, present)
	}
	j.Indicators = nil
	t.Logf("performance_job=%s", rawJSON(t, struct {
		Label        string            `json:"label"`
		Job          compute.JobStatus `json:"job"`
		Remaining    int               `json:"remaining_containers"`
		InputPresent bool              `json:"input_present"`
	}{label, j, remaining, present}))
}

func recordResearchJob(t *testing.T, dir string, c *http.Client, id string, o tools.VerifiedObservation) {
	t.Helper()
	if o.Job == "" || o.Attempt == "" {
		t.Error("missing calculation receipt", id)
		return
	}
	j, code := jobStatus(t, c, "GET", statusURL(o.Job, o.Attempt))
	if code != 200 || j.RunID != o.Attempt || j.JobID != o.Job || j.DatasetID != o.SourceID ||
		j.Indicators == nil || j.Indicators.Quality != o.Quality || j.State != "SUCCEEDED" {
		t.Error("research tool receipt does not match the calculation", o, j, code)
		return
	}
	recordPerformanceJob(t, dir, id, j)
}

func TestPerformanceComputeBurst(t *testing.T) {
	p := readPerformancePlan(t)
	engine := computeEngine(t, "fixed-indicators")
	if err := engine.CheckLimits(t.Context()); err != nil {
		t.Fatal("limited Docker required", err)
	}
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	dir := computeRuntime(t)
	worker := launchCompute(t, dsn, recoveryConfig(t, "burst", a.Dir), dir, "../bin/compute-executor")
	id := archivedWindow(t, a, fx, 24)
	if p.Slots != compute.ConcurrentJobs {
		t.Fatal("worker concurrency differs from the load protocol")
	}
	replies := make([]<-chan computeReply, p.Burst)
	for i := range replies {
		r := computeRequest(id)
		r.JobID = fmt.Sprintf("burst-%d", i+1)
		replies[i] = requestJob(worker.client, t.Context(), r)
	}
	for i, ch := range replies {
		label := fmt.Sprintf("burst-%d", i+1)
		t.Run(label, func(t *testing.T) {
			select {
			case reply := <-ch:
				if reply.err != nil || reply.status != 200 {
					t.Errorf("%s returned HTTP %d: %s %v", label, reply.status, reply.body, reply.err)
				}
			case <-time.After(40 * time.Second):
				t.Fatal("job reply timed out", label)
			}
			j, code := jobStatus(t, worker.client, "GET", statusURL(label, ""))
			if code != 200 {
				t.Fatal("missing burst receipt", label, code)
			}
			recordPerformanceJob(t, dir, label, j)
			if j.State != "SUCCEEDED" || j.DatasetID != id || j.Indicators == nil ||
				j.Indicators.Quality != "OK" || j.Indicators.Window.Rows != 24 {
				t.Fatal("burst result", j)
			}
		})
	}
}

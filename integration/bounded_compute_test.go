//go:build integration && operating_drill

package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/compute"
)

func (w operatingWindow) compute(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}
	requireLifecycleEngine(t)
	f := w.f
	dir, bin := computeRuntime(t), installedFixture(t, w.plan.Compute.Image)
	slow := archivedWindow(t, f.archive, f.data, 23)
	fast := archivedWindow(t, f.archive, f.data, 24)
	p := launchCompute(t, f.dsn, f.cfg, dir, bin)
	request := func(id string) compute.Request {
		t.Helper()
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		r := computeRequest(id)
		r.Deadline, _ = ctx.Deadline()
		return r
	}
	start := func() (compute.JobStatus, <-chan computeReply) {
		t.Helper()
		r := request(slow)
		reply := requestJob(p.client, ctx, r)
		live := awaitJob(t, p.client, r.JobID, "", "RUNNING", "PENDING")
		if actualContainer(t, live.RunID, true) == "" {
			t.Fatal("no running job", live)
		}
		return live, reply
	}
	one, reply := start()
	explicitCancel(t, p.client, one)
	wantReply(t, reply, 408, compute.ErrCancelled.Error())
	one = awaitJob(t, p.client, one.JobID, one.RunID, "CANCELLED", "CLEAN")
	assertRemoved(t, dir, one)
	if !one.CancelRequested || !one.ExitObserved || !one.KillSent {
		t.Fatal(one)
	}
	w.log(t, "compute_cancelled", one)
	two, lost := start()
	id := actualContainer(t, two.RunID, true)
	p.stop(t, true)
	replyAfterKill := <-lost
	orphan := actualContainer(t, two.RunID, true)
	p = launchCompute(t, f.dsn, f.cfg, dir, bin)
	if replyAfterKill.err == nil || id == "" || orphan != id {
		t.Fatal("missing orphan after SIGKILL", replyAfterKill)
	}
	two = awaitJob(t, p.client, two.JobID, two.RunID, "FAILED", "CLEAN")
	assertRemoved(t, dir, two)
	if two.Error != compute.ErrInterrupted.Error() || !two.KillSent || !two.ExitObserved {
		t.Fatal(two)
	}
	w.log(t, "compute_recovered", two)
	last := request(fast)
	wantReply(t, requestJob(p.client, ctx, last), 200, "")
	three := awaitJob(t, p.client, last.JobID, "", "SUCCEEDED", "CLEAN")
	assertRemoved(t, dir, three)
	if three.Indicators == nil || three.Indicators.DatasetID != fast {
		t.Fatal(three)
	}
	p.stop(t, false)
	entries, err := os.ReadDir(filepath.Join(dir, "inputs"))
	if err != nil || len(entries) != 0 {
		t.Fatal("remaining job inputs", entries, err)
	}
	w.log(t, "compute_healthy", three)
}

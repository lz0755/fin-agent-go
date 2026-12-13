//go:build integration

package integration

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

// Each launch owns a real OS process. Only the application process is killed,
// leaving the independent exchange and both databases intact.
func startReviewSender(t *testing.T, f epochFixture) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	proc := f.cmd(ctx, "run-replay-sender", f.socket, f.cfg.RuntimeDir)
	var diag bytes.Buffer
	proc.Stderr = &diag
	if err := proc.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		_ = proc.Wait()
		if diag.Len() > 0 {
			t.Errorf("sender exited: %s", diag.String())
		}
	}
	t.Cleanup(stop)
	return stop
}

func waitForSenderState(t *testing.T, f epochFixture, ready func(senderRows, fakebroker.Counts) bool) {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for {
		r := f.rows(t)
		counts, err := f.exchange.Counts(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if ready(r, counts) {
			t.Logf("local=%+v venue=%+v", r, counts)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("local=%+v venue=%+v", r, counts)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestReplaySenderPersistentRecovery(t *testing.T) {
	f := newEpochFixture(t, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply, HiddenLookups: 1}}})
	f.socket = filepath.Join(t.TempDir(), "resume.sock")
	venue := startExistingVenue(t, f)
	stop := startReviewSender(t, f)
	waitForSenderState(t, f, func(r senderRows, c fakebroker.Counts) bool {
		if r.state != "SUBMISSION_UNKNOWN" || r.holds != 1 || c.LookupReceipts != 1 {
			return false
		}
		var result string
		if err := f.a.book.Pool.QueryRow(t.Context(), "SELECT last_result FROM replay_unknown_schedule WHERE intent_id=$1", f.intent.ID).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result == "NOT_FOUND"
	})
	stop()
	venue()
	f.socket = filepath.Join(t.TempDir(), "reopen.sock")
	startExistingVenue(t, f)
	stop = startReviewSender(t, f)
	waitForSenderState(t, f, func(r senderRows, c fakebroker.Counts) bool {
		return r.state == "ACKNOWLEDGED" && r.intents == 1 && r.claims == 1 && r.holds == 1 && r.mappings == 1 && c.SubmitReceipts == 1 && c.ExternalOrders == 1 && c.LookupReceipts == 2
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	cliJSON(t, f.cmd(ctx, "run-replay-sender", f.socket, f.cfg.RuntimeDir), nil, store.ErrSenderOwned.Error())
	stop()
}

func startExistingVenue(t *testing.T, f epochFixture) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	proc := exec.CommandContext(ctx, "../bin/replay-demo", f.cfgFile, f.socket, "--serve-existing-venue")
	proc.Env = []string{"PATH=" + os.Getenv("PATH"), "FIN_DATABASE_URL=" + f.dsn, "FIN_FAKE_BROKER_DATABASE_URL=" + os.Getenv("FIN_FAKE_BROKER_DATABASE_URL"), "GORACE=atexit_sleep_ms=0"}
	var diag bytes.Buffer
	proc.Stderr = &diag
	if err := proc.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	stop := func() {
		if proc.ProcessState == nil {
			cancel()
			_ = proc.Wait()
			if diag.Len() > 0 {
				t.Error(diag.String())
			}
		}
	}
	t.Cleanup(stop)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if info, err := os.Stat(f.socket); err == nil && info.Mode()&os.ModeSocket != 0 {
			return stop
		}
		if time.Now().After(deadline) {
			t.Fatal("venue failed to restart")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReplaySenderPersistentRejection(t *testing.T) {
	f := newEpochFixture(t, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.Reject}, {Reply: fakebroker.Accept}}})
	if _, err := f.a.create(t, "second", atPar("BUY", "0.2")).confirm(t.Context(), f.a.book); err != nil {
		t.Fatal(err)
	}
	stop := startReviewSender(t, f)
	waitForSenderState(t, f, func(r senderRows, c fakebroker.Counts) bool {
		return r.state == "REJECTED" && r.intents == 2 && r.claims == 2 && r.holds == 1 && r.mappings == 1 && c.SubmitReceipts == 2 && c.ExternalOrders == 1 && c.LookupReceipts == 0
	})
	stop()
}

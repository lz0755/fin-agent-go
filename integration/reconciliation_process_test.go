//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayReconciliationCLIProcessRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	f := newSenderFixtureAt(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply, HiddenLookups: 1}}}, time.Now().UnixMilli()-90000)
	s := f.open(t)
	if i, err := s.Wake(ctx, f.event); !errors.Is(err, broker.ErrOutcomeUnknown) || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(i, err)
	}
	s.Close()
	cfg := filepath.Join(t.TempDir(), "replay.json")
	data, err := json.Marshal(config.Config{AccountID: f.a.b.AccountID, Mode: config.Replay, Listen: "127.0.0.1:8080", SnapshotDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(cfg, data, 0600); err != nil {
		t.Fatal(err)
	}
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "../bin/fin-agent", append([]string{"-config", cfg}, args...)...)
		cmd.Env = []string{"FIN_DATABASE_URL=" + os.Getenv("FIN_TEST_DATABASE_URL"), "PGOPTIONS=-c search_path=" + f.a.book.Pool.Config().ConnConfig.RuntimeParams["search_path"]}
		return cmd
	}
	start := func() (*exec.Cmd, *bytes.Buffer) {
		child := command("reconcile-replay", f.socket, f.cfg.RuntimeDir)
		stderr := new(bytes.Buffer)
		child.Stderr = stderr
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if child.ProcessState == nil {
				_ = child.Process.Kill()
				_ = child.Wait()
			}
		})
		return child, stderr
	}
	waitFor := func(want string) int64 {
		t.Helper()
		for {
			var last int64
			var result string
			err := f.a.book.Pool.QueryRow(ctx, "SELECT COALESCE(last_attempt_at,0),last_result FROM replay_unknown_schedule WHERE intent_id=$1", f.intent.ID).Scan(&last, &result)
			if err != nil {
				t.Fatal(err)
			}
			if result == want {
				return last
			}
			select {
			case <-ctx.Done():
				t.Fatal("waiting for worker", want, result, ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	first, log1 := start()
	at := waitFor("NOT_FOUND")
	if err = first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err = first.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal(err, log1.String())
	}
	// The independent exchange continues to execute while the first real CLI process is dead.
	if _, err = f.exchange.Fill(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "100"); err != nil {
		t.Fatal(err)
	}
	body, err := command("reconciliation").Output()
	var status store.ReconciliationReport
	if err != nil || json.Unmarshal(body, &status) != nil || status.Total != 1 || status.Manual != 1 || len(status.Pending) != 1 || status.Pending[0].Attempts != 1 || status.Pending[0].NextLookupAt < at+2000 || status.Pending[0].Status != "MANUAL_REVIEW_REQUIRED" {
		t.Fatal(status, err)
	}
	second, log2 := start()
	last := waitFor("FOUND")
	if last < status.Pending[0].NextLookupAt {
		t.Fatal("new process queried early", last, status.Pending[0])
	}
	if err = second.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err = second.Wait(); err != nil {
		t.Fatal(err, log2.String())
	}
	body, err = command("reconciliation").Output()
	if err != nil || json.Unmarshal(body, &status) != nil || status.Manual != 0 || status.Total != 0 || len(status.Pending) != 0 || status.Startup == nil {
		t.Fatal(status, err)
	}
	var attempts int
	var executed string
	err = f.a.book.Pool.QueryRow(ctx, `SELECT j.attempts,e.facts->>'executed_qty' FROM replay_unknown_schedule j JOIN replay_dispatch_events e USING(intent_id)
        WHERE j.intent_id=$1 AND e.to_state='ACKNOWLEDGED'`, f.intent.ID).Scan(&attempts, &executed)
	if err != nil || attempts != 2 || executed != "0.2" {
		t.Fatal(attempts, executed, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 2)
	t.Logf("cli_first_exit=SIGKILL cli_restart_exit=SIGTERM lookup_spacing_ms=%d required_minimum_ms=2000 lookups=2 submits=1 receipts=1 orders=1 offline_fill=0.2 manual_count_after_lookup=0 held_usdt=60.06", last-at)
}

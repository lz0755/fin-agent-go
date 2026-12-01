//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/api"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayCancelCLIProcessCrash(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	f := newSenderFixtureAt(t, "BUY", fakebroker.Script{}, time.Now().UnixMilli()-50)
	s := f.open(t)
	fillSubmit(t, f, s)
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "FILLS_RECONCILED")
	s.Close()
	path := filepath.Join(t.TempDir(), "replay.json")
	data, err := json.Marshal(config.Config{Mode: config.Replay, AccountID: f.a.b.AccountID, OwnerID: f.a.b.OwnerID, Listen: "127.0.0.1:8080", SnapshotDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "../bin/fin-agent", append([]string{"-config", path}, args...)...)
		cmd.Env = []string{"FIN_DATABASE_URL=" + os.Getenv("FIN_TEST_DATABASE_URL"), "PGOPTIONS=-c search_path=" + f.a.book.Pool.Config().ConnConfig.RuntimeParams["search_path"]}
		return cmd
	}
	start := func(process bool) *exec.Cmd {
		args := []string{"reconcile-replay", f.socket, f.cfg.RuntimeDir}
		if process {
			args = append(args, "--process-cancels")
		}
		cmd := command(args...)
		log := new(bytes.Buffer)
		cmd.Stderr = log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
			if t.Failed() {
				t.Log(log.String())
			}
		})
		return cmd
	}
	wait := func(what string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatal(what, ctx.Err())
			case <-time.After(15 * time.Millisecond):
			}
		}
	}
	idle := func(c *exec.Cmd) {
		if err := c.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := c.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	req, err := command("request-cancel", strconv.FormatInt(f.intent.ID, 10), "operator-cli").CombinedOutput()
	var q store.CancelRequest
	if err != nil || json.Unmarshal(req, &q) != nil || q.State != "REQUESTED" {
		t.Fatal(q, string(req), err)
	}
	reader := start(false)
	wait("read-only owner consuming both notifications", func() bool { return filledReport(t, f, 1).Cursor >= 2 })
	if q := orderReport(t, f); q.CancelState != "REQUESTED" || q.ReservedAmount != "40.04" {
		t.Fatal(q)
	}
	cancelCounts(t, f, 0, 1)
	idle(reader)

	// Stop the owner's result transaction after the real venue accepted this cancel but before local COMMIT.
	gate, err := f.a.book.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Rollback(ctx)
	var pid int
	if err = gate.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err = gate.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(pid)); err != nil {
		t.Fatal(err)
	}
	_, err = f.a.book.Pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION pause_cancel_ack() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(%d::bigint); RETURN NULL; END; $$;
        CREATE TRIGGER pause_cancel AFTER UPDATE ON replay_cancel_requests FOR EACH ROW WHEN(NEW.reason='CANCEL_ACK') EXECUTE FUNCTION pause_cancel_ack()`, pid))
	if err != nil {
		t.Fatal(err)
	}
	active := start(true)
	wait("external cancellation accepted, local result waiting for database lock", func() bool {
		var blocked bool
		if err := f.a.book.Pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", pid).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		return blocked
	})
	cancelCounts(t, f, 1, 1)
	if o := orderReport(t, f); o.CancelState != "REQUESTED" || o.CancelReason != "CANCEL_CLAIMED" || o.ReservedAmount != "40.04" {
		t.Fatal(o)
	}
	if err = active.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err = active.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal(err)
	}
	if err = gate.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// The second process has write capability but must only read the outcome of the abandoned claim.
	resumed := start(true)
	wait("canceled order recovered", func() bool { return orderReport(t, f).CancelReason == "INVENTORY_CANCELED" })
	if o := orderReport(t, f); o.ReservedAmount != "40.04" || o.ReleasedAmount != "" {
		t.Fatal(o)
	}
	f.clock.Store(time.Now().UnixMilli())
	observeInventory(t, &f)
	wait("remaining hold released", func() bool { return orderReport(t, f).ReleasedAmount == "40.04" })
	idle(resumed)
	raw, err := command("orders").CombinedOutput()
	var r store.OrderReport
	if err != nil || json.Unmarshal(raw, &r) != nil || r.Total != 1 || r.Epoch != f.a.b.Epoch || r.Recent[0] != orderReport(t, f) {
		t.Fatal(r, string(raw), err)
	}
	o := r.Recent[0]
	if o.IntentState != "ACKNOWLEDGED" || o.CancelState != "CONFIRMED" || o.BookedQuantity != "0.2" || o.ReservedAmount != "0" || o.ReleaseAsset != "USDT" {
		t.Fatal(o)
	}
	token := strings.Repeat("x", 32)
	h, err := (api.Server{Accounts: f.a.accounts}).Handler(token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	for _, c := range []struct {
		method, path string
		auth         bool
		status       int
	}{{"GET", "/api/orders", false, 401}, {"GET", "/api/orders?epoch=1", true, 400}, {"POST", "/api/orders", true, 405}, {"GET", "/api/orders", true, 200}} {
		req, err := http.NewRequestWithContext(ctx, c.method, server.URL+c.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if c.auth {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != c.status {
			res.Body.Close()
			t.Fatal(c, res.Status)
		}
		if c.status == 200 {
			var apiReport store.OrderReport
			if err = json.NewDecoder(res.Body).Decode(&apiReport); err != nil || apiReport.Total != 1 || apiReport.Recent[0] != o {
				res.Body.Close()
				t.Fatal(apiReport, err)
			}
		}
		res.Body.Close()
	}
	var history string
	err = f.a.book.Pool.QueryRow(ctx, "SELECT string_agg(reason,',' ORDER BY event_id) FROM replay_cancel_events WHERE request_id=$1", q.ID).Scan(&history)
	if err != nil || history != "OPERATOR_REQUEST,CANCEL_CLAIMED,ABANDONED_CANCEL,INVENTORY_CANCELED" {
		t.Fatal(history, err)
	}
	cancelCounts(t, f, 1, 1)
	t.Logf("binary_requests=1 read_only_cancel_receipts=0 active_cancel_receipts=1 result_commit_interrupted=SIGKILL restart_packets=0 history=%s pre_proof=40.04 released_USDT=40.04 holdings_BTC=0.2 cli_http_agree=true", history)
}

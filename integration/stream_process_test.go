//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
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

func waitStream(t *testing.T, ctx context.Context, what string, test func() bool) {
	t.Helper()
	for !test() {
		select {
		case <-ctx.Done():
			t.Fatal(what, ctx.Err())
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func streamReport(t *testing.T, f senderFixture) store.ReconciliationReport {
	t.Helper()
	r, err := f.a.accounts.Reconciliation(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func streamCursor(t *testing.T, f senderFixture) store.FillReport {
	t.Helper()
	r, err := f.a.accounts.Fills(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestReplayStreamCLIReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	raw, err := os.ReadFile("../evals/fixtures/replay-stream-loss-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var script fakebroker.Script
	if err = config.Decode(raw, &script); err != nil {
		t.Fatal(err)
	}
	f := newSenderFixtureAt(t, "BUY", script, time.Now().UnixMilli()-100)
	s := f.open(t)
	fillSubmit(t, f, s)
	observeInventory(t, &f)
	s.Close()
	cfg := filepath.Join(t.TempDir(), "replay.json")
	data, err := json.Marshal(config.Config{Mode: config.Replay, AccountID: f.a.b.AccountID, Listen: "127.0.0.1:8080", SnapshotDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(cfg, data, 0600); err != nil {
		t.Fatal(err)
	}
	command := func(args ...string) *exec.Cmd {
		c := exec.CommandContext(ctx, "../bin/fin-agent", append([]string{"-config", cfg}, args...)...)
		c.Env = []string{"FIN_DATABASE_URL=" + os.Getenv("FIN_TEST_DATABASE_URL"), "PGOPTIONS=-c search_path=" + f.a.book.Pool.Config().ConnConfig.RuntimeParams["search_path"]}
		return c
	}
	start := func() *exec.Cmd {
		c := command("reconcile-replay", f.socket, f.cfg.RuntimeDir)
		log := new(bytes.Buffer)
		c.Stderr = log
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if c.ProcessState == nil {
				_ = c.Process.Kill()
				_ = c.Wait()
			}
			if t.Failed() {
				t.Log(log.String())
			}
		})
		return c
	}
	fill := func(qty, price, fee, asset string) {
		t.Helper()
		at := time.Now().UnixMilli()
		f.clock.Store(at)
		if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, qty, price, fee, asset, at); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := func() { f.clock.Store(max(time.Now().UnixMilli(), f.clock.Load())); observeInventory(t, &f) }
	app := start()
	waitStream(t, ctx, "first WebSocket subscribed and SQL catch-up complete", func() bool {
		r := streamReport(t, f)
		return r.Stream != nil && r.Stream.State == "CONNECTED" && r.Stream.Connections == 1 && streamCursor(t, f).Cursor == 1 && r.Startup.Result == "CONSISTENT"
	})
	fill("0.2", "99", "0.0198", "USDT")
	snapshot()
	waitStream(t, ctx, "first live fill", func() bool {
		r := streamCursor(t, f)
		return r.Cursor == 2 && r.Total == 1 && r.Recent[0].ReservedAmount == "40.04"
	})
	var via string
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT received_via FROM replay_order_events WHERE epoch=$1 AND event_id=2", f.a.b.Epoch).Scan(&via); err != nil || via != "WEBSOCKET" {
		t.Fatal(via, err)
	}

	f.exchange.SetStreamAvailable(false)
	waitStream(t, ctx, "socket actually disconnected", func() bool {
		r := streamReport(t, f)
		return r.Stream.State == "DISCONNECTED" && r.Stream.Failures >= 1
	})
	fill("0.2", "98", "0.0002", "BTC") // Trade #2 has no delivery in either channel.
	waitStream(t, ctx, "HTTP inventory finds fill without a notification or a new snapshot", func() bool {
		r := streamCursor(t, f)
		return r.Total == 2 && r.Recent[0].BookedQuantity == "0.4"
	})
	r := streamCursor(t, f)
	counts, err := f.exchange.Counts(ctx)
	if err != nil || counts.Events != 3 || counts.Deliveries != 2 || r.Cursor != 2 || r.Events != 2 || r.Recent[0].ReservedAmount != "40.04" ||
		r.Postings[0].Delta != "0.3998" || r.Postings[1].Delta != "-39.4198" || streamReport(t, f).Stream.State != "DISCONNECTED" {
		t.Fatal(counts, r, err)
	}
	snapshot()
	waitStream(t, ctx, "verified partial reserve while socket still down", func() bool { return streamCursor(t, f).Recent[0].ReservedAmount == "20.02" })

	f.exchange.SetInventoryAvailable(false)
	fill("0.2", "100", "0.02", "USDT")
	if err = f.exchange.Redeliver(ctx, 2); err != nil {
		t.Fatal(err)
	}
	f.exchange.SetStreamAvailable(true)
	waitStream(t, ctx, "reconnected with inventory unavailable", func() bool {
		r := streamReport(t, f)
		return r.Stream.State == "CONNECTED" && r.Stream.Connections == 2 && r.Startup.Result == "INVENTORY_UNAVAILABLE" && streamCursor(t, f).Cursor == 4
	})
	r = streamCursor(t, f)
	if r.Total != 2 || r.Recent[0].ReservedAmount != "20.02" {
		t.Fatal(r)
	}
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT received_via FROM replay_order_events WHERE epoch=$1 AND event_id=4", f.a.b.Epoch).Scan(&via); err != nil || via != "HTTP" {
		t.Fatal(via, err)
	}

	// Kill the current owner while the independent read is still failing. Restart with zero new notifications.
	if err = app.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err = app.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal(err)
	}
	f.exchange.SetInventoryAvailable(true)
	snapshot()
	resumed := start()
	waitStream(t, ctx, "restarted process recovers terminal from HTTP", func() bool {
		r := streamCursor(t, f)
		q := streamReport(t, f)
		return r.Total == 3 && r.Recent[0].ReservedAmount == "0" && q.Stream.Connections == 3 && q.Startup.Result == "FILLS_RECONCILED"
	})
	r = streamCursor(t, f)
	if r.Recent[0].BookedQuantity != "0.6" || r.Postings[0].Delta != "0.5998" || r.Postings[1].Delta != "-59.4398" || r.Cursor != 4 {
		t.Fatal(r)
	}
	before, err := f.a.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Deliver the previously absent notification late, followed by duplicates of a terminal and an old NEW.
	for _, id := range []int64{3, 4, 1} {
		if err = f.exchange.Redeliver(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	waitStream(t, ctx, "late and duplicate deliveries reconciled", func() bool {
		return streamCursor(t, f).Cursor == 7 && streamReport(t, f).Startup.Result == "FILLS_RECONCILED"
	})
	if err = resumed.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err = resumed.Wait(); err != nil {
		t.Fatal(err)
	}
	after, err := f.a.accounts.Current(ctx)
	if err != nil || after.Version != before.Version {
		t.Fatal(before.Version, after.Version, err)
	}
	r = streamCursor(t, f)
	if r.Total != 3 || r.Events != 4 || r.Cursor != 7 || r.Recent[0].ReservedAmount != "0" || r.Postings[1].Delta != "-59.4398" {
		t.Fatal(r)
	}
	raw, err = command("reconciliation").CombinedOutput()
	var report store.ReconciliationReport
	if err != nil || json.Unmarshal(raw, &report) != nil || report.Stream == nil || report.Stream.State != "STOPPED" || report.Stream.Connections != 3 || report.Stream.Quarantined != 0 || report.Stream.PersistedCursor != 7 || report.Stream.Cursor == nil || *report.Stream.Cursor != 4 {
		t.Fatal(string(raw), report, err)
	}
	token := strings.Repeat("S", 32)
	handler, err := (api.Server{Accounts: f.a.accounts}).Handler(token)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/api/reconciliation", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	var httpReport store.ReconciliationReport
	if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &httpReport) != nil || httpReport.Stream == nil || httpReport.Stream.Connections != 3 || httpReport.Stream.PersistedCursor != 7 || httpReport.Epoch != report.Epoch {
		t.Fatal(response.Code, httpReport)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 1, 1, "0"}, 1, 1, 1, 0)
	counts, err = f.exchange.Counts(ctx)
	if err != nil || counts.CancelReceipts != 0 || counts.Fills != 3 || counts.Deliveries != 7 {
		t.Fatal(counts, err)
	}
	t.Logf("actual_websocket_connections=3 live_event_2=WEBSOCKET missing_event_3_cursor=2 offline_booked=0.4 hold_before_snapshot=40.04 verified_partial_hold=20.02 reconnect_event_4=HTTP inventory_unavailable_hold=20.02 crash=SIGKILL restart_submits=0 final_fills=3 net_btc=0.5998 net_usdt=-59.4398 final_hold=0 cursor=7 unique_events=4 failed_sessions_or_dials=%d", report.Stream.Failures)
}

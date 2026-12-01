//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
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

func TestReplayFillCrashAfterAcknowledgement(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	crash := senderProcess(t, f, "after_ack")
	if crash.Calls != 1 || f.rows(t).state != "DISPATCHING" {
		t.Fatal(crash, f.rows(t))
	}
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "99", "0.0594", "USDT", capacityAt+500); err != nil {
		t.Fatal(err)
	}
	recover := senderProcess(t, f, "recover")
	r := filledReport(t, f, 1)
	if recover.Calls != 0 || recover.State != "ACKNOWLEDGED" || r.Recent[0].TradeTime != capacityAt+500 || r.Recent[0].SettledQuantity != "0" || r.Recent[0].ReservedAmount != "60.06" || r.Postings[1].Delta != "-59.4594" {
		t.Fatal(recover, r)
	}
	f.clock.Store(capacityAt + 1002)
	observeInventory(t, &f)
	s := f.open(t)
	fillCheck(t, s, "FILLS_RECONCILED")
	r = filledReport(t, f, 1)
	stats, err := f.exchange.Counts(ctx)
	if err != nil || r.Recent[0].SettledQuantity != "0.6" || r.Recent[0].ReservedAmount != "0" || stats.SubmitReceipts != 1 || stats.ExternalOrders != 1 || stats.Fills != 1 || stats.LookupReceipts != 1 {
		t.Fatal(r, stats, err)
	}
	t.Log("crash=after_success_before_local_ack SIGKILL original_submits=1 recovery_submits=0 receipts=1 orders=1 lookups=1 booked=0.6 fee=0.0594_USDT cash_delta=-59.4594 initial_hold=60.06 verified_hold=0")
}

func TestReplayFillRunningCLI(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	f := newSenderFixtureAt(t, "BUY", fakebroker.Script{}, time.Now().UnixMilli()-50)
	s := f.open(t)
	fillSubmit(t, f, s)
	s.Close()
	observeInventory(t, &f)
	cfg := filepath.Join(t.TempDir(), "worker.json")
	data, err := json.Marshal(config.Config{AccountID: f.a.b.AccountID, Mode: config.Replay, Listen: "127.0.0.1:8080", SnapshotDir: t.TempDir()})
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
	launch := func() (*exec.Cmd, *bytes.Buffer) {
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
		})
		return c, log
	}
	wait := func(wantCursor, wantTrades int64, hold string) {
		t.Helper()
		for {
			r, err := f.a.accounts.Fills(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if r.Cursor >= wantCursor && r.Total == wantTrades && (hold == "" || len(r.Recent) > 0 && r.Recent[0].ReservedAmount == hold) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal("worker timeout", r, ctx.Err())
			case <-time.After(15 * time.Millisecond):
			}
		}
	}
	c, log := launch()
	wait(1, 0, "")
	ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
	f.clock.Store(time.Now().UnixMilli())
	if _, err = f.exchange.FillAt(ctx, ref, "0.2", "99", "0.0198", "USDT", f.clock.Load()); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	wait(2, 1, "40.04")
	if err = c.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err = c.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal(err, log.String())
	}
	f.clock.Store(time.Now().UnixMilli())
	if _, err = f.exchange.FillAt(ctx, ref, "0.4", "100", "0.0004", "BTC", f.clock.Load()); err != nil {
		t.Fatal(err)
	}
	if err = f.exchange.Redeliver(ctx, 2); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	c, log = launch()
	wait(4, 2, "0")
	if err = c.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err = c.Wait(); err != nil {
		t.Fatal(err, log.String())
	}
	raw, err := command("fills").Output()
	var report store.FillReport
	if err != nil || json.Unmarshal(raw, &report) != nil || report.Events != 3 || report.Total != 2 || report.Recent[0].BookedQuantity != "0.6" || report.Postings[0].Delta != "0.5996" || report.Postings[1].Delta != "-59.8198" {
		t.Fatal(report, err)
	}
	token := strings.Repeat("t", 32)
	mux, err := (api.Server{Accounts: f.a.accounts, Archive: store.Archive{Mode: config.Replay}}).Handler(token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(mux)
	defer server.Close()
	for _, test := range []struct {
		method, path string
		auth         bool
		code         int
	}{{"GET", "/api/fills", false, 401}, {"POST", "/api/fills", true, 405}, {"GET", "/api/fills?epoch=1", true, 400}, {"GET", "/api/fills", true, 200}} {
		req, err := http.NewRequestWithContext(ctx, test.method, server.URL+test.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if test.auth {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != test.code {
			res.Body.Close()
			t.Fatal(test, res.Status)
		}
		if test.code == 200 {
			var apiReport store.FillReport
			err = json.NewDecoder(res.Body).Decode(&apiReport)
			if err != nil || apiReport.Total != 2 || apiReport.Epoch != report.Epoch || apiReport.Postings[1] != report.Postings[1] {
				res.Body.Close()
				t.Fatal(apiReport, err)
			}
		}
		res.Body.Close()
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 1, 1, "0"}, 1, 1, 1, 0)
	t.Log("live_cli_partial=0.2 held=40.04 exit=SIGKILL offline_fill=0.4 restart_exit=SIGTERM cumulative=0.6 net_btc=0.5996 net_usdt=-59.8198 holds=0 cli_and_http_trades=2 submits=1")
}

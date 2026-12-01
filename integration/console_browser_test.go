//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func consoleListener(t *testing.T, f epochFixture) (string, string) {
	t.Helper()
	return replayListener(t, f.cfgFile)
}
func replayListener(t *testing.T, cfgFile string) (string, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(cfgFile)
	if err != nil {
		t.Fatal(err)
	}
	c.Listen = addr
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(cfgFile, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return "http://" + addr, addr
}
func startConsole(t *testing.T, f epochFixture, url, read, token string) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cmd := f.cmd(ctx, "serve-operator", f.socket, f.cfg.RuntimeDir)
	cmd.Env = append(cmd.Env, "FIN_API_TOKEN="+read, "FIN_OPERATOR_TOKEN="+token)
	var diag bytes.Buffer
	cmd.Stderr = &diag
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			_ = cmd.Wait()
		}
	}
	t.Cleanup(stop)
	deadline := time.Now().Add(6 * time.Second)
	client := http.Client{Timeout: 300 * time.Millisecond}
	for {
		resp, err := client.Get(url + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			stop()
			t.Fatal("operator failed to start", diag.String())
		}
		time.Sleep(15 * time.Millisecond)
	}
	return stop
}

func runConsoleBrowser(t *testing.T, origin, token, scenario string) {
	t.Helper()
	input, err := json.Marshal(map[string]string{"origin": origin, "scenario": scenario, "token": token, "screenshotDir": os.Getenv("FIN_CONSOLE_SCREENSHOT_DIR")})
	if err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	cmd := exec.CommandContext(bounded, "node", "../web/browser-check.mjs")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("Chromium workflow: %v\n%s", err, out)
	}
	t.Log(strings.TrimSpace(string(out)))
}

func TestReplayConsoleBrowser(t *testing.T) {
	ctx := t.Context()
	db, dsn := recoveryDatabase(t)
	account := "console-" + rand.Text()
	dir, venuePath := t.TempDir(), filepath.Join(t.TempDir(), "replay.sock")
	f := epochFixture{dsn: dsn, cfgFile: recoveryConfig(t, account, t.TempDir())}
	f.cfg.RuntimeDir, f.socket = dir, venuePath
	origin, _ := consoleListener(t, f)
	workerCtx, stopWorker := context.WithCancel(ctx)
	worker := exec.CommandContext(workerCtx, "../bin/replay-demo", f.cfgFile, venuePath, dir)
	worker.Env = []string{"PATH=" + os.Getenv("PATH"), "GORACE=atexit_sleep_ms=0", "FIN_DATABASE_URL=" + dsn, "FIN_FAKE_BROKER_DATABASE_URL=" + os.Getenv("FIN_FAKE_BROKER_DATABASE_URL")}
	var diag bytes.Buffer
	worker.Stderr = &diag
	if err := worker.Start(); err != nil {
		stopWorker()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopWorker()
		_ = worker.Wait()
		if t.Failed() {
			t.Log("fixture worker:", diag.String())
		}
	})
	deadline := time.Now().Add(6 * time.Second)
	for {
		if _, err := os.Stat(venuePath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fixture venue did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
	read, token := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	stopHTTP := startConsole(t, f, origin, read, token)
	runConsoleBrowser(t, origin, token, "trading")
	stopHTTP()
	var approvals, intents, holds, cancels, rejected int
	var held string
	var epoch int64
	err := db.QueryRow(ctx, `SELECT epoch,(SELECT count(*) FROM approvals),(SELECT count(*) FROM order_intents),
       (SELECT count(*) FROM reservations),(SELECT amount::text||' '||asset FROM reservations),(SELECT count(*) FROM replay_cancel_requests WHERE state='CONFIRMED'),
       (SELECT count(*) FROM proposal_heads WHERE state='REJECTED') FROM account_epochs WHERE active AND account_id=$1`, account).
		Scan(&epoch, &approvals, &intents, &holds, &held, &cancels, &rejected)
	if err != nil || approvals != 2 || intents != 2 || holds != 1 || held != "0.3 BTC" || cancels != 1 || rejected != 1 {
		t.Fatal(epoch, approvals, intents, holds, held, cancels, rejected, err)
	}
	book, err := fakebroker.Open(ctx, exchangeDB(t), broker.Scope{Venue: config.Replay.Venue(), AccountID: account, Epoch: epoch}, fakebroker.Script{})
	if err != nil {
		t.Fatal(err)
	}
	counts, err := book.Counts(ctx)
	if err != nil || counts.SubmitReceipts != 2 || counts.ExternalOrders != 2 || counts.CancelReceipts != 1 {
		t.Fatal(counts, err)
	}
	t.Log(fmt.Sprintf("postgres approvals=%d intents=%d reservations=%d held=%s independent_receipts=%d external_orders=%d cancel_receipts=%d", approvals, intents, holds, held, counts.SubmitReceipts, counts.ExternalOrders, counts.CancelReceipts))
}

func TestReplayConsoleBrowserDrawdown(t *testing.T) {
	f := recoverableRisk(t)
	origin, _ := consoleListener(t, f)
	token := rand.Text() + rand.Text()
	_ = startConsole(t, f, origin, rand.Text()+rand.Text(), token)
	// Publish identical venue prices with fresh observations throughout the human-facing workflow.
	obsCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(700 * time.Millisecond)
		defer ticker.Stop()
		for {
			at := time.Now().UnixMilli()
			snapshot := drawdownSnapshot(f.a.snapshot, at, "100")
			err := f.archive.SaveQuotes(obsCtx, snapshot.Quotes, at)
			if err == nil {
				_, err = f.a.accounts.ObserveReplay(obsCtx, f.venue)
			}
			if err != nil {
				done <- err
				return
			}
			select {
			case <-obsCtx.Done():
				done <- nil
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() {
		stop()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error("replay observations", err)
		}
	}()
	runConsoleBrowser(t, origin, token, "drawdown")
	state, err := f.a.accounts.Current(t.Context())
	if err != nil || state.Drawdown == nil || state.Drawdown.HaltAt != 0 || state.Baseline.NAV != "1000" {
		t.Fatal(state, err)
	}
	var held, actor string
	err = f.a.book.Pool.QueryRow(t.Context(), "SELECT (SELECT amount::text||' '||asset FROM reservations),actor FROM replay_risk_resumes WHERE epoch=$1", f.a.b.Epoch).Scan(&held, &actor)
	if err != nil || held != "0.2 BTC" || actor != f.a.b.OwnerID {
		t.Fatal(held, actor, err)
	}
	f.check(t, f.rows(t), 0, 0, 0, 0)
	t.Log("halt NAV=950, baseline=1000; explicit resume preserved 0.2 BTC READY sell reservation; submit receipts=0")
}

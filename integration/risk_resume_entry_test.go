//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayRiskResumeOperatorHTTP(t *testing.T) {
	ctx := t.Context()
	f := recoverableRisk(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(f.cfgFile)
	if err != nil {
		t.Fatal(err)
	}
	c.Listen = address
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(f.cfgFile, raw, 0600); err != nil {
		t.Fatal(err)
	}
	read, operator := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	serve := func(cmd string, args ...string) func() {
		child, cancel := context.WithCancel(ctx)
		proc := f.cmd(child, append([]string{cmd}, args...)...)
		proc.Env = append(proc.Env, "FIN_API_TOKEN="+read, "FIN_OPERATOR_TOKEN="+operator)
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
		}
		t.Cleanup(stop)
		deadline := time.Now().Add(4 * time.Second)
		client := http.Client{Timeout: 300 * time.Millisecond}
		for {
			response, err := client.Get("http://" + address + "/healthz")
			if err == nil {
				response.Body.Close()
				if response.StatusCode == 200 {
					break
				}
			}
			if time.Now().After(deadline) {
				stop()
				t.Fatal("HTTP startup", err, diag.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
		return stop
	}
	request := func(method, path, key, media, body, site string, want int, out any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "http://"+address+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		if media != "" {
			req.Header.Set("Content-Type", media)
		}
		if site != "" {
			req.Header.Set("Sec-Fetch-Site", site)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s got %d %s (%v)", method, path, resp.StatusCode, data, err)
		}
		if out != nil {
			if err = json.Unmarshal(data, out); err != nil {
				t.Fatal(err)
			}
		}
	}
	path := "/api/account/resume"
	stop := serve("serve")
	request("POST", path+"/review", read, "application/json", "{}", "", 404, nil)
	stop()
	stop = serve("serve-operator", f.socket, f.cfg.RuntimeDir)
	request("POST", path+"/review", read, "application/json", "{}", "", 401, nil)
	request("POST", path+"/review", "", "application/json", "{}", "", 401, nil)
	request("POST", path+"/review", operator, "application/json", "{}", "cross-site", 403, nil)
	request("POST", path, operator, "text/plain", "{}", "", 415, nil)
	request("POST", path, operator, "application/json", "null", "", 400, nil)
	request("POST", path+"/review", operator, "application/json", `{"account_epoch":3}`, "", 400, nil)
	request("POST", path+"/review?socket=/tmp/other", operator, "application/json", "{}", "", 400, nil)
	request("POST", path, operator, "application/json", strings.Repeat("x", 3000), "", 400, nil)
	request("GET", path+"/absent", operator, "", "", "", 404, nil)
	f.a.mark(t, time.Now().UnixMilli(), "100", false)
	var v store.ResumeReview
	request("POST", path+"/review", operator, "application/json", "{}", "same-origin", 200, &v)
	if len(v.Hash) != 64 || v.Facts.Scope != f.venue.Scope() {
		t.Fatal(v)
	}
	payload, err := json.Marshal(map[string]string{"request_key": "api-confirm", "review_hash": v.Hash})
	if err != nil {
		t.Fatal(err)
	}
	var first, again store.ResumeReceipt
	request("POST", path, operator, "application/json", string(payload), "same-origin", 200, &first)
	stop()
	stop = serve("serve-operator", "/absent-replay.sock", f.cfg.RuntimeDir)
	request("GET", path+"/api-confirm", read, "", "", "", 401, nil)
	request("GET", path+"/api-confirm", operator, "", "", "", 200, &again)
	if first != again || first.Hash != v.Hash || first.Version != v.Facts.Version+1 {
		t.Fatal(first, again)
	}
	request("POST", path, operator, "application/json", string(payload), "", 200, &again)
	if first != again {
		t.Fatal(again)
	}
	stop()
	f.check(t, f.rows(t), 0, 0, 0, 0)
}

func TestReplayRiskResumeLateBaselineCLI(t *testing.T) {
	ctx := t.Context()
	previous := time.Now().UTC().Truncate(24 * time.Hour).Add(-time.Hour).UnixMilli()
	f := epochFixtureAt(t, fakebroker.Script{}, "900", "1", previous)
	f.a.mark(t, previous+1, "50", false)
	f.quotes(t, "100")
	var observed store.AccountState
	cliJSON(t, f.cmd(ctx, "observe-replay", f.socket), &observed, "")
	if observed.Baseline != nil || observed.Drawdown.HaltAt != previous+1 {
		t.Fatal(observed)
	}
	cliJSON(t, f.cmd(ctx, "review-risk-resume", f.socket, f.cfg.RuntimeDir), nil, "DAILY_BASELINE_REQUIRED")
	if err := f.exchange.SetOpeningBalances(ctx, capacityBalances("899", "1")); err != nil {
		t.Fatal(err)
	}
	cliJSON(t, f.cmd(ctx, "reconcile-risk-baseline", f.socket, f.cfg.RuntimeDir), nil, "ACCOUNT_DIFFERENCE")
	if err := f.exchange.SetOpeningBalances(ctx, capacityBalances("900", "1")); err != nil {
		t.Fatal(err)
	}
	var basis, dup, review store.ResumeReview
	cliJSON(t, f.cmd(ctx, "reconcile-risk-baseline", f.socket, f.cfg.RuntimeDir), &basis, "")
	cliJSON(t, f.cmd(ctx, "reconcile-risk-baseline", "/missing-replay.sock", f.cfg.RuntimeDir), &dup, "")
	if basis.Hash != dup.Hash || basis.ObservedAt != observed.Snapshot.ObservedAt || basis.Facts.NAV != "1000" {
		t.Fatal(basis, dup)
	}
	var current store.AccountState
	cliJSON(t, f.cmd(ctx, "account"), &current, "")
	if current.Baseline == nil || current.Baseline.Start != observed.Snapshot.ObservedAt || current.Version != observed.Version+1 || current.Drawdown.HaltAt != previous+1 {
		t.Fatal(current)
	}
	rows := f.audit(t, current.Epoch, "baselines")
	if len(rows) != 2 || rows[1]["late_review_hash"] != basis.Hash || rows[1]["baseline_actor"] != f.a.b.OwnerID || rows[0]["late_review_hash"] != nil {
		t.Fatal(rows)
	}
	cliJSON(t, f.cmd(ctx, "resume-risk", f.socket, f.cfg.RuntimeDir, "late", basis.Hash), nil, "RESUME_REVIEW_REQUIRED")
	cliJSON(t, f.cmd(ctx, "review-risk-resume", f.socket, f.cfg.RuntimeDir), &review, "")
	var receipt store.ResumeReceipt
	cliJSON(t, f.cmd(ctx, "resume-risk", f.socket, f.cfg.RuntimeDir, "late", review.Hash), &receipt, "")
	if receipt.Epoch != current.Epoch || receipt.HaltAt != previous+1 || receipt.Version != current.Version+1 {
		t.Fatal(receipt)
	}
	f.check(t, f.rows(t), 0, 0, 0, 0)
	t.Log("missed UTC boundary: independently verified late baseline=1000 original halt preserved, separate explicit resume, submissions=0")
}

func TestReplayRiskResumeUpgrade015(t *testing.T) {
	p := isolatedPool(t)
	ctx := t.Context()
	schemaThrough(t, p, "015_replay_epoch_reset.sql")
	raw, err := os.ReadFile("../evals/fixtures/replay-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx store.Fixture
	if err = config.Decode(raw, &fx); err != nil {
		t.Fatal(err)
	}
	a := store.Accounts{Pool: p, Mode: config.Replay, AccountID: "legacy-" + rand.Text()}
	at := time.Now().UnixMilli() - 20
	account := seedCapacity(t, a, fx.Account, capacityBalances("900", "1"), at)
	f := senderForAccount(t, account, "BUY", "0.2", fakebroker.Script{})
	tripped := account.mark(t, at+1, "50", false)
	before := account.mark(t, at+2, "100", false)
	for range 2 {
		if err = store.Migrate(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	var haltAt int64
	var released string
	if err = p.QueryRow(ctx, "SELECT halt_at,released_usdt::text FROM replay_drawdown_aborts WHERE intent_id=$1", f.intent.ID).Scan(&haltAt, &released); err != nil || haltAt != tripped.Drawdown.HaltAt || released != "20.02" {
		t.Fatal(haltAt, released, err)
	}
	op := (epochFixture{senderFixture: f}).riskOperator()
	r, err := op.Review(ctx)
	if err != nil || r.Facts.Version != before.Version || r.Facts.Drawdown.HaltAt != at+1 || r.Facts.Drawdown.HaltNAV != "950" {
		t.Fatal(r, err)
	}
	receipt, err := op.Confirm(ctx, "old-halt", r.Hash)
	if err != nil {
		t.Fatal(err)
	}
	old := f.rows(t)
	if old.state != "ABORTED" || old.holds != 0 {
		t.Fatal(old)
	}
	for _, q := range []string{"DELETE FROM replay_risk_resumes WHERE review_hash=$1", "UPDATE replay_risk_reviews SET actor='other' WHERE review_hash=$1", "UPDATE replay_drawdown_halts SET resumed_observation=NULL WHERE epoch=(SELECT epoch FROM replay_risk_resumes WHERE review_hash=$1)"} {
		if _, err = p.Exec(ctx, q, receipt.Hash); err == nil {
			t.Fatal("mutable audit history")
		}
	}
	t.Log("015→016 twice: original trigger=950 baseline=1000 aborted hold=20.02 resume_receipts=1")
}

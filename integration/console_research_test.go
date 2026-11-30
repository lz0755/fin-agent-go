//go:build integration

package integration

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func (f approvalDemo) web(t *testing.T) (string, string) {
	t.Helper()
	stub := epochFixture{senderFixture: senderFixture{socket: f.socket, cfg: store.ReplaySenderConfig{RuntimeDir: f.runtime}}, dsn: f.dsn, cfgFile: f.cfg}
	origin, _ := replayListener(t, f.cfg)
	token := rand.Text() + rand.Text()
	startConsole(t, stub, origin, rand.Text()+rand.Text(), token)
	return origin, token
}

type streamCut struct{ cut, resumed atomic.Int64 }

// Forward a real HTTP stream through the end of its first new event, then close
// that response. Chromium must supply Last-Event-ID on its own next connection.
func (s *streamCut) proxy(t *testing.T, origin string) string {
	upstream, err := url.Parse(origin)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var first atomic.Bool
	proxy.ModifyResponse = func(resp *http.Response) error {
		if !strings.HasSuffix(resp.Request.URL.Path, "/events") || resp.StatusCode != 200 {
			return nil
		}
		if !first.CompareAndSwap(false, true) {
			if raw := resp.Request.Header.Get("Last-Event-ID"); raw != "" {
				v, err := strconv.ParseInt(raw, 10, 64)
				if err == nil {
					s.resumed.CompareAndSwap(0, v)
				}
			}
			return nil
		}
		original := resp.Body
		reader, writer := io.Pipe()
		resp.Body = reader
		go func() {
			defer original.Close()
			defer writer.Close()
			scan := bufio.NewReader(original)
			var id int64
			for {
				line, err := scan.ReadString('\n')
				if strings.HasPrefix(line, "id: ") {
					id, _ = strconv.ParseInt(strings.TrimSpace(line[4:]), 10, 64)
				}
				if _, werr := io.WriteString(writer, line); werr != nil {
					return
				}
				if id > 0 && line == "\n" {
					s.cut.Store(id)
					return
				}
				if err != nil {
					return
				}
			}
		}()
		return nil
	}
	srv := httptest.NewServer(proxy)
	t.Cleanup(srv.Close)
	return srv.URL
}

func checkStreamLogout(t *testing.T, origin, token, id string, cursor int64) {
	t.Helper()
	client := (consoleClient{origin: origin}).login(t, token)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", origin+"/api/operator/research-runs/"+id+"/events?after="+strconv.FormatInt(cursor, 10), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(client.cookie)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
	client.check(t, "POST", "/api/operator/logout", map[string]string{}, 200, nil)
	// Reading through EOF, before the first delayed model result, proves that
	// revoking a session also closes an already-open SSE response.
	body, err := io.ReadAll(resp.Body)
	if err != nil || strings.Contains(string(body), "event:") {
		t.Fatalf("stream after logout %q %v", body, err)
	}
	client.check(t, "GET", "/api/operator/research-runs/"+id, nil, 401, nil)
}
func TestReplayConsoleResearchProgress(t *testing.T) {
	f := newApprovalDemo(t)
	origin, token := f.web(t)
	var cut streamCut
	t.Cleanup(func() { t.Logf("stream_cut=%d resumed_header=%d", cut.cut.Load(), cut.resumed.Load()) })
	browserURL := cut.proxy(t, origin)
	f.scope.Tools = []string{"market.get_quote", "account.get_snapshot"}
	a := roleTerminal(t, "NO_ACTION", "shared-quote", "shared-account")
	b := a
	a.DelayMS = 4800
	b.DelayMS = 15500
	const id = "browser-progress"
	p := startResearch(t, f.researchFixture, dualArgs(t, f.researchFixture, id, loopBudget(t), roleFixture([]research.ModelTurn{a}, []research.ModelTurn{b}), "/unused"))
	active := waitDual(t, f.researchFixture, id, func(r research.Run) bool { return len(r.Calls) == 4 })
	checkStreamLogout(t, origin, token, id, active.EventCursor)
	runConsoleBrowser(t, browserURL, token, "study-progress")
	<-p.done
	if p.err != nil {
		t.Fatal(p.err, p.stderr.String())
	}
	v := fetchReport(t, f.researchFixture, id)
	if v.Totals.Models != 2 || v.Totals.Tools != 2 || v.Totals.Tokens != 200 || v.Totals.Cost != 280000 || cut.cut.Load() < 1 || cut.resumed.Load() != cut.cut.Load() {
		t.Fatal(v.Totals, cut.cut.Load(), cut.resumed.Load())
	}
	f.counts(t, [7]int{})
	stats, err := f.book.Counts(t.Context())
	if err != nil || stats.ExternalOrders != 0 || stats.SubmitReceipts != 0 {
		t.Fatal(stats, err)
	}
	t.Logf("browser_sse_cut=%d native_last_event_id=%d terminal_cursor=%d models=2 tools=2 tokens=200 approvals=0 intents=0 holds=0 receipts=0 external_orders=0", cut.cut.Load(), cut.resumed.Load(), v.EventCursor)

	client := (consoleClient{origin: origin}).login(t, token)
	path := "/api/operator/research-runs"
	var list []record.RunSummary
	client.check(t, "GET", path, nil, 200, &list)
	if len(list) != 1 || list[0].ID != id {
		t.Fatal(list)
	}
	(consoleClient{origin: origin}).check(t, "GET", path+"/"+id, nil, 401, nil)
	client.check(t, "GET", "/api/research-runs/"+id, nil, 401, nil)
	for _, suffix := range []string{"?account_id=other", "/" + id + "/events?after=-1", "/" + id + "/events?after=0&after=1", "/" + id + "/events?after=000"} {
		client.check(t, "GET", path+suffix, nil, 400, nil)
	}
	client.check(t, "GET", path+"/"+id+"/events?after=500000", nil, 409, nil)
	// Historical records exist in the same account and in another account.
	// Their details and stream must both stay outside this session.
	_, err = f.archive.Pool.Exec(t.Context(), `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,finished_at,status)
        SELECT name,CASE WHEN name='other-account' THEN 'foreign' ELSE account_id END,binding_hash,
        CASE WHEN name='old-epoch' THEN jsonb_set(spec,'{bindings,account_epoch}','99') ELSE spec END,
        slot,started_at,deadline_at,finished_at,status FROM research_runs CROSS JOIN (VALUES('old-epoch'),('other-account')) other(name) WHERE run_id=$1`, id)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"old-epoch", "other-account"} {
		for _, suffix := range []string{"", "/events"} {
			client.check(t, "GET", path+"/"+name+suffix, nil, 404, nil)
		}
	}
	client.check(t, "GET", path, nil, 200, &list)
	if len(list) != 1 {
		t.Fatal(list)
	}
	reader := record.Reader{Pool: f.archive.Pool, Account: f.binding.AccountID}
	if at := reader.ConsoleAsOf(t.Context(), f.binding.Epoch, id); at != v.Spec.Scope.AsOf {
		t.Fatal(at)
	}
	if _, err = f.archive.Pool.Exec(t.Context(), `UPDATE research_runs SET spec=jsonb_set(spec,'{bindings,as_of}',to_jsonb($2::bigint)) WHERE run_id=$1`, id, v.Spec.Scope.AsOf+1); err != nil {
		t.Fatal(err)
	}
	if reader.ConsoleAsOf(t.Context(), f.binding.Epoch, id) != 0 {
		t.Fatal("altered timestamp displayed as verified")
	}
}

func TestReplayConsoleResearchFixedApproval(t *testing.T) {
	ctx := t.Context()
	f := newApprovalDemo(t)
	dir := computeRuntime(t)
	service := launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	socket := filepath.Join(dir, "executor.sock")
	for _, id := range []string{"browser-expired", "browser-rejected", "browser-buy"} {
		f.eligible(t, id, socket, "BUY")
	}
	const dispute = "browser-disagreement"
	args := dualArgs(t, f.researchFixture, dispute, loopBudget(t), dualQuoteScript(t), socket)
	args[3] = "../evals/fixtures/dual-agent-disagreement-v1.json"
	runArgs(t, f.researchFixture, args, "")
	service.stop(t, false)
	past := time.Now().Add(-3 * time.Minute)
	if err := f.observeAt(ctx, past.UnixMilli()-1); err != nil {
		t.Fatal(err)
	}
	w := research.ApprovalWorkflow{Archive: f.archive, Operator: store.RiskResumer{Accounts: f.accounts, Owner: f.binding.OwnerID, RuntimeDir: f.runtime, Now: func() time.Time { return past }}}
	if _, err := w.Prepare(ctx, "browser-expired", "75"); err != nil {
		t.Fatal(err)
	}
	f.fresh(t)
	origin, token := f.web(t)
	observeCtx, cancel := context.WithCancel(ctx)
	obs := make(chan error, 1)
	go func() {
		tick := time.NewTicker(475 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-observeCtx.Done():
				obs <- nil
				return
			case at := <-tick.C:
				if err := f.observeAt(observeCtx, at.Add(-time.Millisecond).UnixMilli()); err != nil {
					obs <- err
					return
				}
			}
		}
	}()
	defer func() {
		cancel()
		if err := <-obs; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	sendCtx, stopSender := context.WithTimeout(ctx, 65*time.Second)
	defer stopSender()
	sent := make(chan error, 1)
	go func() { sent <- f.submitFirstReview(sendCtx) }()
	runConsoleBrowser(t, origin, token, "study-approval")
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	f.counts(t, [7]int{3, 3, 3, 1, 1, 1, 1})
	stats, err := f.book.Counts(ctx)
	if err != nil || stats.ExternalOrders != 1 || stats.SubmitReceipts != 1 || f.venue.submits.Load() != 1 {
		t.Fatal(stats, err)
	}
	for _, id := range []string{"browser-expired", "browser-rejected", "browser-buy"} {
		h := f.cli(t, "", "research-approval", id)
		p := fetchReport(t, f.researchFixture, id)
		if h.Stage != "RESUMED" || p.Totals.Models != 2 || p.Totals.Tools != 4 || p.Totals.Tokens != 200 {
			t.Fatal(h, p.Totals)
		}
		switch id {
		case "browser-expired":
			if h.Resolution != "EXPIRED" || h.Intent != nil {
				t.Fatal(h)
			}
		case "browser-rejected":
			if h.Resolution != "REJECTED" || h.Intent != nil {
				t.Fatal(h)
			}
		case "browser-buy":
			if h.Resolution != "APPROVED" || h.Initial.Version != 1 || h.Resolved == nil || h.Resolved.Version != 2 || h.Intent == nil || h.Intent.State != "SUBMISSION_UNKNOWN" {
				t.Fatal(h)
			}
		}
	}
	report := fetchReport(t, f.researchFixture, dispute)
	if report.Totals.Models != 4 || report.Totals.Tools != 6 || report.Synthesis == nil || report.Synthesis.Eligible {
		t.Fatal(report.Totals, report.Synthesis)
	}
	prior := f.cli(t, "", "research-approval", "browser-buy")
	if _, err = f.archive.Pool.Exec(ctx, `UPDATE research_runs SET spec=jsonb_set(spec,'{bindings,as_of}','"damaged"') WHERE run_id='browser-buy'`); err != nil {
		t.Fatal(err)
	}
	client := (consoleClient{origin: origin}).login(t, token)
	var card store.ProposalCard
	client.check(t, "GET", "/api/proposals/"+prior.Current.ProposalID, nil, 200, &card)
	if card.ResearchAsOf != 0 || card.ResearchRunID != "browser-buy" || card.State != "APPROVED" || card.Reference() != prior.Current {
		t.Fatal(card)
	}
	client.check(t, "GET", "/api/proposals/"+prior.Current.ProposalID+"/research", nil, 200, &prior)
	if prior.Intent == nil || prior.Intent.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(prior)
	}
	t.Log("damaged_research_time_omitted=true committed_card_and_intent_readable=true")
	t.Log("A03 A04 A24 version=2 live_intents=1 holds=1 outbox=1 active_submits=1 broker_receipts=1 external_orders=1 SUBMISSION_UNKNOWN rejected_intents=0 expired_intents=0 replayed_model_calls=0")
}

// The independent sender takes one durable outbox event. The broker accepts the
// order and loses its reply. Later browser reads must leave both systems intact.
func (f approvalDemo) submitFirstReview(ctx context.Context) error {
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	var event int64
	for event == 0 {
		if err := f.archive.Pool.QueryRow(ctx, "SELECT COALESCE(max(event_id),0) FROM outbox").Scan(&event); err != nil {
			return err
		}
		if event == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
		}
	}
	sender, err := store.OpenReplaySender(ctx, store.ReplaySenderConfig{Accounts: f.accounts, RuntimeDir: f.runtime, Rules: proposal.ReplayRules}, f.venue)
	if err != nil {
		return err
	}
	defer sender.Close()
	got, err := sender.Wake(ctx, event)
	if !errors.Is(err, broker.ErrOutcomeUnknown) || got.State != "SUBMISSION_UNKNOWN" {
		return errors.New("accepted order did not leave sender in SUBMISSION_UNKNOWN: " + got.State)
	}
	return nil
}

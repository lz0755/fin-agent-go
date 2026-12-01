//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

const (
	businessBid = "60049"
	businessAsk = "60051"
)

type approvalDemo struct {
	researchFixture
	runtime, socket string
	binding         proposal.Binding
	book            *fakebroker.Book
	venue           *countedVenue
}

func newApprovalDemo(t *testing.T) approvalDemo {
	t.Helper()
	f := researchDemo(t)
	f.accounts.AccountID = "hitl-" + rand.Text()
	if _, err := f.archive.Import(t.Context(), f.accounts, f.data); err != nil {
		t.Fatal(err)
	}
	acc, err := f.accounts.Current(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f.scope.AccountEpoch = acc.Epoch
	f.cfg = recoveryConfig(t, f.accounts.AccountID, f.archive.Dir)
	b := proposal.Binding{OwnerID: "operator-1", AccountID: f.accounts.AccountID, Epoch: acc.Epoch, Environment: config.Replay}
	scope := broker.Scope{Venue: config.Replay.Venue(), AccountID: b.AccountID, Epoch: b.Epoch}
	book, err := fakebroker.Open(t.Context(), exchangeDB(t), scope, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply, HiddenLookups: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	balances := capacityBalances("50000", "0.1")
	if err = book.SetOpeningBalances(t.Context(), balances); err != nil {
		t.Fatal(err)
	}
	client, socket, _ := listenBook(t, book, scope)
	return approvalDemo{f, t.TempDir(), socket, b, book, &countedVenue{Client: client}}
}
func (f approvalDemo) fresh(t *testing.T) {
	t.Helper()
	if err := f.observeAt(t.Context(), time.Now().Add(-time.Millisecond).UnixMilli()); err != nil {
		t.Fatal(err)
	}
}
func (f approvalDemo) observeAt(ctx context.Context, at int64) error {
	s := f.data.Account
	s.Quotes = append([]evidence.Quote{}, s.Quotes...)
	s.ObservedAt = at
	s.Balances = capacityBalances("50000", "0.1")
	s.OpenOrders = []ledger.Order{}
	for i := range s.Quotes {
		q := &s.Quotes[i]
		if q.Symbol == "BTCUSDT" {
			q.Bid, q.Ask = businessBid, businessAsk
		}
		q.SourceTime, q.ReceivedAt = s.ObservedAt-1, s.ObservedAt
	}
	return f.accounts.Record(ctx, s, s.ObservedAt, true)
}
func (f approvalDemo) cmd(ctx context.Context, args ...string) *exec.Cmd {
	c := recoveryCommand(ctx, f.dsn, f.cfg, args...)
	c.Env = append(c.Env, "GORACE=atexit_sleep_ms=0")
	return c
}
func (f approvalDemo) cli(t *testing.T, want string, args ...string) store.ResearchHandoff {
	t.Helper()
	var out store.ResearchHandoff
	cmd := f.cmd(t.Context(), args...)
	if want != "" {
		cliJSON(t, cmd, nil, want)
	} else {
		cliJSON(t, cmd, &out, "")
	}
	return out
}
func (f approvalDemo) counts(t *testing.T, want [7]int) {
	t.Helper()
	var n [7]int
	err := f.archive.Pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM proposal_heads),(SELECT count(*) FROM research_approval_handoffs),(SELECT count(*) FROM research_checkpoints WHERE workflow_version='research-approval/v1'),(SELECT count(*) FROM approvals),(SELECT count(*) FROM order_intents),(SELECT count(*) FROM reservations),(SELECT count(*) FROM outbox)`).Scan(&n[0], &n[1], &n[2], &n[3], &n[4], &n[5], &n[6])
	if err != nil || n != want {
		t.Fatalf("business and workflow rows=%v wanted=%v err=%v", n, want, err)
	}
}
func (f approvalDemo) console(t *testing.T) (consoleClient, func()) {
	t.Helper()
	stub := epochFixture{senderFixture: senderFixture{socket: f.socket, cfg: store.ReplaySenderConfig{RuntimeDir: f.runtime}}, dsn: f.dsn, cfgFile: f.cfg}
	origin, _ := replayListener(t, f.cfg)
	token := rand.Text() + rand.Text()
	stop := startConsole(t, stub, origin, rand.Text()+rand.Text(), token)
	return (consoleClient{origin: origin}).login(t, token), stop
}
func (f approvalDemo) eligible(t *testing.T, id, socket, side string) {
	t.Helper()
	terminal := roleTerminal(t, side, "shared-quote", "shared-bars", "shared-account", "shared-indicators")
	args := dualArgs(t, f.researchFixture, id, loopBudget(t), roleFixture([]research.ModelTurn{terminal}, []research.ModelTurn{terminal}), socket)
	if side == "BUY" {
		args[3] = "../evals/fixtures/dual-agent-approval-v1.json"
	}
	runArgs(t, f.researchFixture, args, "")
	p := fetchReport(t, f.researchFixture, id)
	reportGate(t, p, true, "ELIGIBLE_FOR_PRECHECK")
	if p.Decision.Action != side {
		t.Fatal(p.Decision)
	}
}
func TestResearchApprovalIneligible(t *testing.T) {
	f := newApprovalDemo(t)
	s := dualQuoteScript(t)
	f.scope.Tools = []string{"market.get_quote", "account.get_snapshot"}
	runArgs(t, f.researchFixture, dualArgs(t, f.researchFixture, "partial", loopBudget(t), s, "/unused"), "")
	f.cli(t, store.ErrResearchIneligible.Error(), "prepare-research-approval", "partial", "25", f.runtime)
	f.cli(t, "RESEARCH_NOT_FOUND", "prepare-research-approval", "absent", "25", f.runtime)
	f.cli(t, evidence.ErrInvalid.Error(), "prepare-research-approval", "partial", "0", f.runtime)
	f.counts(t, [7]int{})
}
func processDiagnostics(err error) string {
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return string(exit.Stderr)
	}
	return ""
}

func dualQuoteScript(t *testing.T) roleScript {
	done := roleTerminal(t, "NO_ACTION", "shared-quote", "shared-account")
	return roleFixture([]research.ModelTurn{done}, []research.ModelTurn{done})
}

func TestResearchApprovalFixedLifecycle(t *testing.T) {
	ctx := t.Context()
	f := newApprovalDemo(t)
	const id = "review-approved"
	dir := computeRuntime(t)
	executor := launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	f.eligible(t, id, filepath.Join(dir, "executor.sock"), "BUY")
	executor.stop(t, false)
	prepare := []string{"prepare-research-approval", id, "75", f.runtime}
	f.cli(t, "ACCOUNT_NOT_FRESH", prepare...)
	f.fresh(t)
	f.cli(t, "SINGLE_BUY_LIMIT", "prepare-research-approval", id, "20000", f.runtime)
	f.counts(t, [7]int{})
	f.fresh(t)
	// Six separate workers compete on the same underlying account and research run.
	var group sync.WaitGroup
	results := make([]store.ResearchHandoff, 6)
	for i := range results {
		group.Go(func() {
			out, err := f.cmd(ctx, prepare...).Output()
			if err != nil {
				t.Errorf("prepare: %v %s", err, processDiagnostics(err))
				return
			}
			if err = json.Unmarshal(out, &results[i]); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	link := results[0]
	if link.Stage != "WAITING" || link.Initial != link.Current || link.Intent != nil || link.State != "PENDING_APPROVAL" {
		t.Fatal(link)
	}
	for _, res := range results {
		if !reflect.DeepEqual(res, link) {
			t.Fatal(res, link)
		}
	}
	f.counts(t, [7]int{1, 1, 1, 0, 0, 0, 0})
	f.cli(t, evidence.ErrConflict.Error(), "prepare-research-approval", id, "80", f.runtime)
	pid := link.Initial.ProposalID
	if got := f.cli(t, "", "resume-research-approval", pid, "1", f.runtime); !reflect.DeepEqual(got, link) {
		t.Fatal(got)
	}
	c, stop := f.console(t)
	url := "/api/proposals/" + pid
	var view map[string]any
	c.check(t, "GET", url+"/research", nil, 200, &view)
	for _, k := range []string{"checkpoint_id", "interrupt_id", "checkpoint_hash"} {
		if _, ok := view[k]; ok {
			t.Fatal(k)
		}
	}
	var card store.ProposalCard
	c.check(t, "GET", url, nil, 200, &card)
	if card.Payload.Side != "BUY" || card.Payload.LimitPrice != businessAsk || card.Payload.Quantity != "0.001" || card.Preview == nil || card.Reference() != link.Initial {
		t.Fatal(card)
	}
	f.fresh(t)
	c.check(t, "POST", url+"/revisions", store.ConsoleAction{Key: "revise", Number: 1, Hash: link.Initial.PayloadHash, Amount: "60"}, 200, nil)
	f.cli(t, proposal.ErrReference.Error(), "resume-research-approval", pid, "1", f.runtime)
	c.check(t, "GET", url, nil, 200, &card)
	gross, err := card.Payload.GrossNotional()
	if err != nil || card.Payload.Version != 2 || card.PayloadHash == link.Initial.PayloadHash || card.Payload.Quantity != "0.00075" || gross != "45.03825" {
		t.Fatal(card)
	}
	f.fresh(t)
	c.check(t, "POST", url+"/approve", store.ConsoleAction{Key: "old", Number: 1, Hash: link.Initial.PayloadHash}, 409, nil)
	approval := store.ConsoleAction{Key: "confirm", Number: 2, Hash: card.PayloadHash}
	var receipt store.ConsoleReceipt
	c.check(t, "POST", url+"/approve", approval, 200, &receipt)
	stop()
	if receipt.Intent == nil || receipt.Intent.State != "READY" {
		t.Fatal(receipt)
	}
	f.counts(t, [7]int{1, 1, 1, 1, 1, 1, 1})
	var event int64
	if err := f.archive.Pool.QueryRow(ctx, "SELECT event_id FROM outbox WHERE intent_id=$1", receipt.Intent.ID).Scan(&event); err != nil {
		t.Fatal(err)
	}
	f.fresh(t)
	sender, err := store.OpenReplaySender(ctx, store.ReplaySenderConfig{Accounts: f.accounts, RuntimeDir: f.runtime, Rules: proposal.ReplayRules}, f.venue)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	outcome, err := sender.Wake(ctx, event)
	if !errors.Is(err, broker.ErrOutcomeUnknown) || outcome.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(outcome, err)
	}
	var resumed store.ResearchHandoff
	for range 6 {
		group.Go(func() {
			out, err := f.cmd(ctx, "resume-research-approval", pid, "2", f.runtime).Output()
			if err != nil {
				t.Errorf("resume: %v %s", err, processDiagnostics(err))
				return
			}
			var v store.ResearchHandoff
			if json.Unmarshal(out, &v) != nil || v.Stage != "RESUMED" || v.Resolution != "APPROVED" || v.Intent == nil || v.Intent.State != "SUBMISSION_UNKNOWN" || v.Resolved == nil || *v.Resolved != card.Reference() {
				t.Errorf("bad resume %s", out)
			}
		})
	}
	group.Wait()
	resumed = f.cli(t, "", "research-approval", id)
	if resumed.Initial != link.Initial || resumed.ResumedAt == nil || resumed.Intent == nil || resumed.Intent.ID != receipt.Intent.ID {
		t.Fatal(resumed)
	}
	c, stop = f.console(t)
	defer stop()
	var repeated store.ConsoleReceipt
	c.check(t, "POST", url+"/approve", approval, 200, &repeated)
	if !reflect.DeepEqual(repeated, receipt) {
		t.Fatal(repeated, receipt)
	}
	got := f.cli(t, "", prepare...)
	if !reflect.DeepEqual(got, resumed) {
		t.Fatal(got, resumed)
	}
	stats, err := f.book.Counts(ctx)
	if err != nil || stats.SubmitReceipts != 1 || stats.ExternalOrders != 1 || f.venue.submits.Load() != 1 {
		t.Fatal(stats, err)
	}
	f.counts(t, [7]int{1, 1, 1, 1, 1, 1, 1})
	usage := fetchReport(t, f.researchFixture, id).Totals
	if usage.Models != 2 || usage.Tools != 4 || usage.Tokens != 200 || usage.Cost != 280000 || usage.Unreported != 0 {
		t.Fatal(usage)
	}
	t.Logf("after_wakes_model_calls=%d tool_calls=%d tokens=%d synthetic_nusd=%d original_receipt_replayed=true", usage.Models, usage.Tools, usage.Tokens, usage.Cost)
	t.Logf("concurrent_prepares=6 side=BUY current_ask=60051 v2_quantity=0.00075 v2_gross_usdt=45.03825 proposal_versions=2 workflow_checkpoints=1 concurrent_resumes=6 state=%s intent=%s active_submits=%d receipts=%d external_orders=%d intents=1 reservations=1", resumed.Resolution, resumed.Intent.State, f.venue.submits.Load(), stats.SubmitReceipts, stats.ExternalOrders)
}

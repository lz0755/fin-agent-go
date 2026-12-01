//go:build integration

package integration

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func (f epochFixture) riskOperator() store.RiskResumer {
	return store.RiskResumer{Accounts: f.a.accounts, Owner: f.a.b.OwnerID, RuntimeDir: f.cfg.RuntimeDir, Reader: func(scope broker.Scope) (store.ReplayInventoryReader, error) {
		if scope != f.venue.Scope() {
			return nil, evidence.ErrScope
		}
		return f.venue, nil
	}}
}

func recoverableRisk(t *testing.T) epochFixture {
	t.Helper()
	f := epochFixtureWithFunds(t, fakebroker.Script{}, "900", "1")
	at := f.a.snapshot.ObservedAt
	f.a.mark(t, at+1, "50", false)
	f.a.mark(t, at+2, "100", false)
	return f
}

func requireResumeIssue(t *testing.T, err error, want string) {
	t.Helper()
	if !errors.Is(err, store.ResumeIssue(want)) {
		t.Fatalf("got %v, want %s", err, want)
	}
}

func TestReplayRiskResumeA13AcrossProcesses(t *testing.T) {
	ctx := t.Context()
	f := epochFixtureWithFunds(t, fakebroker.Script{}, "900", "1")
	epoch, at := f.a.b.Epoch, f.a.snapshot.ObservedAt
	op := f.riskOperator()
	_, err := op.Review(ctx)
	requireResumeIssue(t, err, "NO_ACTIVE_DRAWDOWN")
	atTrip := f.a.mark(t, at+1, "50", false)
	cliJSON(t, f.cmd(ctx, "review-risk-resume", f.socket, f.cfg.RuntimeDir), nil, "DRAWDOWN_STILL_BREACHED")
	rebounded := f.a.mark(t, at+2, "100", false)
	if atTrip.Drawdown.HaltAt != at+1 || rebounded.Drawdown.HaltAt != at+1 {
		t.Fatal(atTrip, rebounded)
	}
	f.a.expectDecision(t, f.a.create(t, "at-rebound", etherBuy()), risk.DrawdownHalt)
	before := f.rows(t)
	f.cfg.Now = time.Now
	worker := f.open(t) // The risk-only operator may work while the normal sender owns its directory.
	var review store.ResumeReview
	cliJSON(t, f.cmd(ctx, "review-risk-resume", f.socket, f.cfg.RuntimeDir), &review, "")
	if review.Facts.NAV != "1000" || review.Facts.Drawdown.HaltNAV != "950" || review.Facts.Drawdown.HaltBaselineNAV != "1000" || review.Facts.Scope != f.venue.Scope() || len(review.Hash) != 64 || review.Facts.OpenSells+review.Facts.ReadySells+review.Facts.Fills != 0 {
		t.Fatal(review)
	}
	bad := op
	bad.Owner = "other-operator"
	_, err = bad.Confirm(ctx, "permit", review.Hash)
	requireResumeIssue(t, err, "RESUME_REVIEW_REQUIRED")
	var receipt store.ResumeReceipt
	cliJSON(t, f.cmd(ctx, "resume-risk", f.socket, f.cfg.RuntimeDir, "permit", review.Hash), &receipt, "")
	if receipt.Epoch != epoch || receipt.HaltAt != at+1 || receipt.Hash != review.Hash || receipt.Version != review.Facts.Version+1 || receipt.ObservedAt != at+2 || receipt.CheckedAt < review.CheckedAt {
		t.Fatal(review, receipt)
	}
	var persisted store.ResumeReceipt
	cliJSON(t, f.cmd(ctx, "risk-resume-status", "permit"), &persisted, "")
	if persisted != receipt || f.rows(t) != before || before.state != "ABORTED" {
		t.Fatal(persisted, before, f.rows(t))
	}
	f.check(t, before, 0, 0, 0, 0)
	var current store.AccountState
	cliJSON(t, f.cmd(ctx, "account"), &current, "")
	if current.Drawdown.HaltAt != 0 || current.Baseline.Start != at || current.Version != receipt.Version || current.Epoch != epoch {
		t.Fatal(current)
	}
	// The original approval is still aborted. Only a new approval produces an external receipt.
	f.a.book.Now = time.Now
	i, err := f.a.create(t, "post-resume", etherBuy()).confirm(ctx, f.a.book)
	if err != nil {
		t.Fatal(err)
	}
	sent, err := worker.NextReady(ctx)
	if err != nil || sent.ID != i.ID || sent.State != "ACKNOWLEDGED" {
		t.Fatal(sent, err)
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil || f.venue.submits.Load() != 1 || stats.SubmitReceipts != 1 || stats.ExternalOrders != 1 {
		t.Fatal(stats, err)
	}
	var cancels int
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT count(*) FROM replay_cancel_requests WHERE epoch=$1", epoch).Scan(&cancels); err != nil || cancels != 0 {
		t.Fatal("old halt queued a new buy", cancels, err)
	}
	// An old successful key can report its receipt even with no venue; it cannot release another episode.
	f.quotes(t, "49")
	second, err := f.a.accounts.ObserveReplay(ctx, f.venue)
	if err != nil || second.Drawdown.HaltAt <= receipt.ObservedAt || second.Drawdown.HaltBaselineAt != at {
		t.Fatal(second, err)
	}
	cliJSON(t, f.cmd(ctx, "resume-risk", "/missing-replay.sock", f.cfg.RuntimeDir, "permit", review.Hash), &persisted, "")
	if persisted != receipt {
		t.Fatal(persisted)
	}
	rows := f.audit(t, epoch, "halts")
	if len(rows) != 2 || rows[0]["review_hash"] != review.Hash || rows[0]["actor"] != op.Owner || rows[1]["resumed_at"] != nil || rows[1]["baseline_nav"] != "1000" {
		t.Fatal(rows)
	}
	if err := f.a.book.Pool.QueryRow(ctx, "SELECT count(*) FROM replay_cancel_requests WHERE epoch=$1 AND state='REQUESTED'", epoch).Scan(&cancels); err != nil || cancels != 1 {
		t.Fatal(cancels, err)
	}
	t.Logf("epoch=%d baseline=1000 threshold_NAV=950 first_rebound=1000 receipt_version=%d historical_halts=2 original_intent=ABORTED recovery_submits=0 separately_approved_buy_receipts=1 second_halt_cancel_requests=1", epoch, receipt.Version)
}

func TestReplayRiskResumeChangedReviewAndConcurrentConfirm(t *testing.T) {
	f := recoverableRisk(t)
	ctx, op := t.Context(), f.riskOperator()
	initial, err := op.Review(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f.a.mark(t, time.Now().UnixMilli(), "99", false)
	_, err = op.Confirm(ctx, "stale-proof", initial.Hash)
	requireResumeIssue(t, err, "RESUME_REVIEW_CHANGED")
	newReview, err := op.Review(ctx)
	if err != nil || newReview.Hash == initial.Hash {
		t.Fatal(newReview, err)
	}
	same, err := op.Review(ctx)
	if err != nil || same.Hash != newReview.Hash || same.CheckedAt != newReview.CheckedAt {
		t.Fatal(same, err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	type result struct {
		receipt store.ResumeReceipt
		err     error
	}
	results := make(chan result, 4)
	for range 4 {
		wg.Go(func() { <-start; v, err := op.Confirm(ctx, "race", newReview.Hash); results <- result{v, err} })
	}
	close(start)
	wg.Wait()
	close(results)
	var first store.ResumeReceipt
	for r := range results {
		if r.err != nil || first.Hash != "" && r.receipt != first {
			t.Fatal(r)
		}
		first = r.receipt
	}
	if first.Version != newReview.Facts.Version+1 {
		t.Fatal(first)
	}
	_, err = op.Confirm(ctx, "race", initial.Hash)
	if !errors.Is(err, evidence.ErrConflict) {
		t.Fatal(err)
	}
	f.a.mark(t, time.Now().UnixMilli(), "49", false)
	f.a.mark(t, time.Now().UnixMilli()+1, "100", false)
	// Wait only until the test observation itself is no longer in the future.
	for time.Now().UnixMilli() < f.a.snapshot.ObservedAt {
		time.Sleep(time.Millisecond)
	}
	_, err = op.Confirm(ctx, "different-key", newReview.Hash)
	requireResumeIssue(t, err, "RESUME_REVIEW_CHANGED")
	if rows := f.audit(t, f.a.b.Epoch, "halts"); len(rows) != 2 || rows[1]["resumed_at"] != nil {
		t.Fatal(rows)
	}
}

func TestReplayRiskResumeRollbackAndFreshConfirmation(t *testing.T) {
	f := recoverableRisk(t)
	op, ctx := f.riskOperator(), t.Context()
	at := f.a.snapshot.ObservedAt
	op.Now = replayClock(at)
	v, err := op.Review(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Keeping the same economic facts is insufficient if there is no fresh account observation.
	op.Now = replayClock(at + evidence.FreshMillis + 1)
	_, err = op.Confirm(ctx, "refresh", v.Hash)
	requireResumeIssue(t, err, "ACCOUNT_NOT_FRESH")
	freshAt := at + evidence.FreshMillis + 1
	f.a.mark(t, freshAt, "100", false)
	refreshed, err := op.Review(ctx)
	if err != nil || refreshed.Hash == v.Hash || refreshed.ObservedAt != freshAt {
		t.Fatal(refreshed, err)
	}
	// Inject a deferred failure after all business writes, at the real PostgreSQL commit boundary.
	_, err = f.a.book.Pool.Exec(ctx, `CREATE FUNCTION fail_risk_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected resume commit failure'; END; $$;
        CREATE CONSTRAINT TRIGGER fail_risk_receipt AFTER INSERT ON replay_risk_resumes DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION fail_risk_receipt()`)
	if err != nil {
		t.Fatal(err)
	}
	lost, err := op.Confirm(ctx, "refresh", v.Hash)
	if err == nil || !strings.Contains(err.Error(), "injected resume commit failure") || lost.Hash != "" {
		t.Fatal(lost, err)
	}
	state, err := f.a.accounts.Current(ctx)
	if err != nil || state.Version != v.Facts.Version || state.Drawdown.HaltAt == 0 {
		t.Fatal(state, err)
	}
	if _, err = op.Status(ctx, "refresh"); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal(err)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "DROP TRIGGER fail_risk_receipt ON replay_risk_resumes"); err != nil {
		t.Fatal(err)
	}
	done, err := op.Confirm(ctx, "refresh", v.Hash)
	if err != nil || done.ObservedAt != freshAt || done.Hash != v.Hash || done.Version != v.Facts.Version+1 {
		t.Fatal(done, err)
	}
}

func TestReplayRiskResumeLostCommitReply(t *testing.T) {
	f := recoverableRisk(t)
	op := f.riskOperator()
	v, err := op.Review(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var fault commitReplyLoss
	op.Accounts.Pool = commitFaultPool(t, f.senderFixture, &fault)
	fault.armed.Store(true)
	receipt, err := op.Confirm(t.Context(), "lost-commit", v.Hash)
	if err == nil || receipt.Hash != "" || fault.discarded.Load() == 0 {
		t.Fatal(receipt, err)
	}
	op.Reader = func(broker.Scope) (store.ReplayInventoryReader, error) {
		t.Fatal("retry accessed venue")
		return nil, evidence.ErrMissing
	}
	retry, err := op.Confirm(t.Context(), "lost-commit", v.Hash)
	if err != nil || retry.Version != v.Facts.Version+1 || retry.Hash != v.Hash {
		t.Fatal(retry, err)
	}
	status, err := op.Status(t.Context(), "lost-commit")
	if err != nil || status != retry {
		t.Fatal(status, err)
	}
	f.check(t, f.rows(t), 0, 0, 0, 0)
}

func TestReplayRiskResumeHoldingAndAccountFences(t *testing.T) {
	f := recoverableRisk(t)
	op, ctx := f.riskOperator(), t.Context()
	v, err := op.Review(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before := f.rows(t)
	if err = f.exchange.SetOpeningBalances(ctx, capacityBalances("899", "1")); err != nil {
		t.Fatal(err)
	}
	_, err = op.Confirm(ctx, "difference", v.Hash)
	requireResumeIssue(t, err, "ACCOUNT_DIFFERENCE")
	if err = f.exchange.SetOpeningBalances(ctx, capacityBalances("900", "1")); err != nil {
		t.Fatal(err)
	}
	f.quotes(t, "90")
	_, err = op.Confirm(ctx, "quotes", v.Hash)
	requireResumeIssue(t, err, "ACCOUNT_PREDATES_QUOTE")
	f.quotes(t, "100")
	marker := filepath.Join(f.cfg.RuntimeDir, "RECOVERY_REQUIRED")
	if err = os.WriteFile(marker, []byte(strings.Repeat("0", 64)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = op.Confirm(ctx, "backup", v.Hash)
	if !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if err = os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	f.begin(t)
	_, err = op.Confirm(ctx, "reset", v.Hash)
	if !errors.Is(err, store.ErrEpochPaused) {
		t.Fatal(err)
	}
	if got := f.rows(t); got != before {
		t.Fatal(before, got)
	}
	state, err := f.a.accounts.Current(ctx)
	if err != nil || !state.ResetPaused || state.Drawdown.HaltAt == 0 {
		t.Fatal(state, err)
	}
}

func TestReplayRiskResumeFreshnessAndUTCBaseline(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 3, 17, 12, 0, 0, 0, time.UTC)
	previous := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Add(-time.Hour).UnixMilli()
	f := epochFixtureAt(t, fakebroker.Script{}, "900", "1", previous)
	f.a.mark(t, previous+1, "50", false)
	f.a.mark(t, previous+2, "100", false)
	op := f.riskOperator()
	op.Now = func() time.Time { return now }
	_, err := op.Review(ctx)
	requireResumeIssue(t, err, "ACCOUNT_NOT_FRESH")
	stale := now.UnixMilli() - 10000
	f.a.mark(t, stale, "100", false)
	_, err = op.Review(ctx)
	requireResumeIssue(t, err, "DAILY_BASELINE_REQUIRED")
	f.a.mark(t, stale+1, "100", true)
	_, err = op.Review(ctx)
	requireResumeIssue(t, err, "ACCOUNT_NOT_FRESH")
	f.a.mark(t, now.UnixMilli(), "101", false)
	review, err := op.Review(ctx)
	if err != nil || review.Facts.Drawdown.HaltBaselineAt != previous || review.Facts.Drawdown.BaselineAt != stale+1 {
		t.Fatal(review, err)
	}
	s, err := op.Confirm(ctx, "cross-day", review.Hash)
	if err != nil || s.HaltAt != previous+1 || s.Epoch != f.a.b.Epoch {
		t.Fatal(s, err)
	}
	if rows := f.audit(t, s.Epoch, "baselines"); len(rows) != 2 {
		t.Fatal(rows)
	}
}

func TestReplayRiskResumeUnresolvedOrders(t *testing.T) {
	for _, reply := range []string{fakebroker.Accept, fakebroker.DropReply} {
		t.Run(reply, func(t *testing.T) {
			f := epochFixtureWithFunds(t, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: reply}}}, "900", "1")
			f.cfg.Now = time.Now
			s := f.open(t)
			ctx := t.Context()
			_, err := s.NextReady(ctx)
			if reply == fakebroker.DropReply && !errors.Is(err, broker.ErrOutcomeUnknown) || reply == fakebroker.Accept && err != nil {
				t.Fatal(err)
			}
			f.a.mark(t, time.Now().UnixMilli()-2, "50", false)
			f.a.mark(t, time.Now().UnixMilli(), "100", false)
			before := f.rows(t)
			_, err = f.riskOperator().Review(ctx)
			want := "CANCEL_UNRESOLVED"
			if reply == fakebroker.DropReply {
				want = "UNRESOLVED_SUBMISSION"
			}
			requireResumeIssue(t, err, want)
			if after := f.rows(t); after != before || after.holds != 1 {
				t.Fatal(before, after)
			}
			if f.venue.cancels.Load() != 0 || f.venue.submits.Load() != 1 {
				t.Fatal("unexpected outbound effect")
			}
			if reply == fakebroker.Accept {
				if _, err = s.NextCancel(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = f.riskOperator().Review(ctx); err == nil {
					t.Fatal("cancel reply released risk before terminal reconciliation")
				}
				if f.rows(t).holds != 1 {
					t.Fatal("review released open reservation")
				}
				f.quotes(t, "100")
				if _, err = f.a.accounts.ObserveReplay(ctx, f.venue); err != nil {
					t.Fatal(err)
				}
				reconciled, err := s.ReconcileStartup(ctx)
				if err != nil || reconciled.Result != "ORDERS_RECONCILED" {
					t.Fatal(reconciled, err)
				}
				op := f.riskOperator()
				v, err := op.Review(ctx)
				if err != nil || v.Facts.ClosedOrders != 1 {
					t.Fatal(v, err)
				}
				if _, err = op.Confirm(ctx, "canceled-buy", v.Hash); err != nil {
					t.Fatal(err)
				}
				if f.rows(t).holds != 0 || f.venue.cancels.Load() != 1 || f.venue.submits.Load() != 1 {
					t.Fatal("unexpected order effects")
				}
			}
		})
	}
}

func TestReplayRiskResumeRetainsVerifiedSells(t *testing.T) {
	f := recoverableRisk(t)
	ctx, op := t.Context(), f.riskOperator()
	first, err := f.a.create(t, "manual-reduce", atPar("SELL", "0.3")).confirm(ctx, f.a.book)
	if err != nil {
		t.Fatal(err)
	}
	v, err := op.Review(ctx)
	if err != nil || v.Facts.ReadySells != 1 {
		t.Fatal(v, err)
	}
	f.cfg.Now = time.Now
	s := f.open(t)
	i, err := s.NextReady(ctx)
	if err != nil || i.ID != first.ID {
		t.Fatal(i, err)
	}
	f.quotes(t, "100")
	if _, err = f.a.accounts.ObserveReplay(ctx, f.venue); err != nil {
		t.Fatal(err)
	}
	_, err = op.Confirm(ctx, "changed-order", v.Hash)
	requireResumeIssue(t, err, "RESUME_REVIEW_CHANGED")
	open, err := op.Review(ctx)
	if err != nil || open.Facts.OpenSells != 1 || open.Facts.ReadySells != 0 {
		t.Fatal(open, err)
	}
	var orderID int64
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT external_order_id FROM intent_order_mappings WHERE intent_id=$1", i.ID).Scan(&orderID); err != nil {
		t.Fatal(err)
	}
	ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: orderID}
	if _, err = f.exchange.FillAt(ctx, ref, "0.1", "100", "0", "USDT", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	f.quotes(t, "100")
	if _, err = f.a.accounts.ObserveReplay(ctx, f.venue); err != nil {
		t.Fatal(err)
	}
	_, err = op.Confirm(ctx, "unbooked", open.Hash)
	requireResumeIssue(t, err, "UNBOOKED_TRADE")
	reconciled, err := s.ReconcileStartup(ctx)
	if err != nil || reconciled.Result != "FILLS_RECONCILED" {
		t.Fatal(reconciled, err)
	}
	partial, err := op.Review(ctx)
	if err != nil || partial.Facts.OpenSells != 1 || partial.Facts.Fills != 1 || partial.Hash == open.Hash {
		t.Fatal(partial, err)
	}
	if _, err = op.Confirm(ctx, "verified-sell", partial.Hash); err != nil {
		t.Fatal(err)
	}
	var amount string
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT amount::text FROM reservations WHERE intent_id=$1", i.ID).Scan(&amount); err != nil || amount != "0.2" {
		t.Fatal(amount, err)
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil || stats.SubmitReceipts != 1 || f.venue.cancels.Load() != 0 {
		t.Fatal(stats, err)
	}
	t.Log("ready_sell=0.3 partial_fill=0.1 verified_remaining_hold=0.2 resume_cancel_calls=0")
}

type gatedRiskInventory struct {
	store.ReplayInventoryReader
	entered, release chan struct{}
}

func (g gatedRiskInventory) Inventory(ctx context.Context) (broker.ReplayInventory, error) {
	close(g.entered)
	select {
	case <-g.release:
		return g.ReplayInventoryReader.Inventory(ctx)
	case <-ctx.Done():
		return broker.ReplayInventory{}, ctx.Err()
	}
}

func TestReplayRiskResumeBackupIsolation(t *testing.T) {
	f := recoverableRisk(t)
	ctx, op := t.Context(), f.riskOperator()
	bundle := filepath.Join(t.TempDir(), "bundle")
	if _, err := f.archive.BackupReplay(ctx, op.Accounts.AccountID, bundle); err != nil {
		t.Fatal(err)
	}
	db, _ := recoveryDatabase(t)
	target := store.Archive{Pool: db, Mode: op.Accounts.Mode, Dir: t.TempDir()}
	f.a.mark(t, time.Now().UnixMilli(), "100", false)
	gate := gatedRiskInventory{f.venue, make(chan struct{}), make(chan struct{})}
	op.Reader = func(broker.Scope) (store.ReplayInventoryReader, error) { return gate, nil }
	done := make(chan error, 1)
	go func() { _, err := op.Review(ctx); done <- err }()
	select {
	case <-gate.entered:
	case err := <-done:
		t.Fatal("review failed before reading", err)
	case <-time.After(5 * time.Second):
		t.Fatal("inventory not entered")
	}
	_, err := target.RestoreReplay(ctx, op.Accounts.AccountID, bundle, f.cfg.RuntimeDir)
	close(gate.release)
	if !errors.Is(err, store.ErrSenderOwned) {
		t.Fatal("overlapping restore", err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	state, err := target.RestoreReplay(ctx, op.Accounts.AccountID, bundle, f.cfg.RuntimeDir)
	if err != nil || !state.Required {
		t.Fatal(state, err)
	}
	op = f.riskOperator()
	_, err = op.Review(ctx)
	if !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal("ordinary source shared runtime", err)
	}
	op.Accounts.Pool = db
	op.RuntimeDir = t.TempDir()
	_, err = op.Review(ctx)
	if !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal("isolated database alternate runtime", err)
	}
}

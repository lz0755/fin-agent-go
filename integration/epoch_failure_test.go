//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type alteredInventory struct {
	*countedVenue
	change func(*broker.ReplayInventory)
}

func (v alteredInventory) Inventory(ctx context.Context) (broker.ReplayInventory, error) {
	data, err := v.countedVenue.Inventory(ctx)
	if err == nil {
		v.change(&data)
	}
	return data, err
}

func TestReplayEpochMissingOrderAndPurgedHistory(t *testing.T) {
	ctx := t.Context()
	f := newEpochFixture(t, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply, HiddenLookups: 5}}})
	s := f.open(t)
	if _, err := s.NextReady(ctx); !errors.Is(err, broker.ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	f.clock.Add(1000)
	if _, err := s.LookupUnknown(ctx, f.event); !errors.Is(err, broker.ErrOrderNotFound) {
		t.Fatal(err)
	}
	s.Close()
	account, err := f.a.accounts.Current(ctx)
	if err != nil || account.ResetPaused || account.Epoch != f.a.b.Epoch {
		t.Fatal(account, err)
	}
	var n int
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT count(*) FROM replay_epoch_resets").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	r := f.begin(t)
	scope := f.venue.Scope()
	scope.Epoch = r.Next
	book, err := f.exchange.ResetPurgingHistory(ctx, scope, capacityBalances("70", "0"))
	if err != nil {
		t.Fatal(err)
	}
	next, path, _ := listenBook(t, book, scope)
	if _, err = f.venue.Inventory(ctx); err == nil {
		t.Fatal("purged exchange returned an inventory")
	}
	oldCounts, err := f.exchange.Counts(ctx)
	if err != nil || oldCounts.LookupReceipts != 1 || oldCounts.SubmitReceipts != 1 || oldCounts.ExternalOrders != 0 || oldCounts.Events != 0 {
		t.Fatal(oldCounts, err)
	}
	cliJSON(t, f.cmd(ctx, "review-epoch-reset", f.cfg.RuntimeDir, "reset-1", "-", path), &r, "")
	if r.Evidence.Archived != nil || r.Evidence.Opening.OpenedBy.History != "PURGED" || len(r.Evidence.Findings) != 1 || r.Evidence.Findings[0].Reason != "VENUE_HISTORY_PURGED" ||
		r.Evidence.Findings[0].IntentID != f.intent.ID {
		t.Fatal(r)
	}
	cliJSON(t, f.cmd(ctx, "confirm-epoch-reset", f.cfg.RuntimeDir, "reset-1", "-", path, r.ReviewHash), &r, "")
	old := f.audit(t, r.Previous, "orders")
	if old[0]["state"] != "SUBMISSION_UNKNOWN" || old[0]["held_amount"] != "20.02" || old[0]["lookup_state"] != "NOT_FOUND" || len(f.audit(t, r.Next, "orders")) != 0 {
		t.Fatal(old)
	}
	v, err := next.Inventory(ctx)
	if err != nil || len(v.Fills)+len(v.OpenOrders) != 0 {
		t.Fatal(v, err)
	}
	// One more genuine reset binds its receipt to the preceding opening receipt.
	r2, err := f.a.accounts.BeginEpochReset(ctx, f.cfg.RuntimeDir, f.a.b.OwnerID, "reset-2")
	if err != nil || r2.Previous != r.Next || r2.Next <= r.Next {
		t.Fatal(r2, err)
	}
	finalScope := scope
	finalScope.Epoch = r2.Next
	last, err := book.ResetPurgingHistory(ctx, finalScope, capacityBalances("90", "0"))
	if err != nil {
		t.Fatal(err)
	}
	third, _, _ := listenBook(t, last, finalScope)
	r2, err = f.a.accounts.ReviewEpochReset(ctx, f.cfg.RuntimeDir, f.a.b.OwnerID, "reset-2", nil, third)
	if err != nil || r2.Evidence.Opening.OpenedBy.PreviousOpeningID != v.OpenedBy.ID {
		t.Fatal(r2, err)
	}
	if _, err = f.a.accounts.ConfirmEpochReset(ctx, f.cfg.RuntimeDir, f.a.b.OwnerID, "reset-2", r2.ReviewHash, nil, third); err != nil {
		t.Fatal(err)
	}
	t.Log("one_NOT_FOUND=0_rotations venue_purged_orders=0 old_local_unknowns=1 archived_USDT=20.02 new_intents=0 successive_rotations=2 prior_receipts_matched=true")
}

func TestReplayEpochRejectsIncompleteOrChangedEvidence(t *testing.T) {
	ctx := t.Context()
	f := newEpochFixture(t, fakebroker.Script{})
	r := f.begin(t)
	_, next, path := f.replacement(t, r, capacityBalances("1000", "0.1"))
	// A nonzero initial managed position requires an independently archived fresh price.
	if _, err := f.a.accounts.ReviewEpochReset(ctx, f.cfg.RuntimeDir, r.Actor, r.Key, f.venue, next); err == nil {
		t.Fatal("unpriced opening")
	}
	stale := drawdownSnapshot(f.a.snapshot, time.Now().UnixMilli()-10000, "100")
	if err := f.archive.SaveQuotes(ctx, stale.Quotes, stale.ObservedAt); err != nil {
		t.Fatal(err)
	}
	if _, err := f.a.accounts.ReviewEpochReset(ctx, f.cfg.RuntimeDir, r.Actor, r.Key, f.venue, next); err == nil {
		t.Fatal("stale opening")
	}
	f.quotes(t, "100")
	for _, tc := range []struct {
		name string
		edit func(*broker.ReplayInventory)
	}{
		{"missing_receipt", func(v *broker.ReplayInventory) { v.OpenedBy = nil }},
		{"incorrect_predecessor", func(v *broker.ReplayInventory) { v.OpenedBy.Previous.Epoch++ }},
		{"wrong_prior_receipt", func(v *broker.ReplayInventory) { v.OpenedBy.PreviousOpeningID = "different" }},
		{"receipt_in_future", func(v *broker.ReplayInventory) { v.OpenedBy.At = time.Now().Add(time.Hour).UnixMilli() }},
		{"candidate_already_retired", func(v *broker.ReplayInventory) { v.RetiredBy = v.OpenedBy }},
		{"opening_cash_locked", func(v *broker.ReplayInventory) { v.Balances[0].Locked = "0.1" }},
		{"incomplete_trades", func(v *broker.ReplayInventory) { v.Fills = nil }},
		{"opening_has_trades", func(v *broker.ReplayInventory) { v.Fills = []broker.Fill{{Scope: v.Scope, TradeID: 1}} }},
		{"independent_empty_book", func(v *broker.ReplayInventory) { v.OpenedBy.ID = "anotherReceipt" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.a.accounts.ReviewEpochReset(ctx, f.cfg.RuntimeDir, r.Actor, r.Key, f.venue, alteredInventory{next, tc.edit})
			if err == nil {
				t.Fatal("accepted fixture")
			}
		})
	}
	r = f.review(t, path)
	if r.Evidence.NAV != "1010" {
		t.Fatal(r)
	}
	f.quotes(t, "110")
	cliJSON(t, f.cmd(ctx, "confirm-epoch-reset", f.cfg.RuntimeDir, r.Key, f.socket, path, r.ReviewHash), nil, store.ErrEpochReview.Error())
	oldHash := r.ReviewHash
	r = f.review(t, path)
	if oldHash == r.ReviewHash || r.Evidence.NAV != "1011" || len(f.audit(t, r.Previous, "reviews")) != 2 {
		t.Fatal(r)
	}
	cliJSON(t, f.cmd(ctx, "confirm-epoch-reset", f.cfg.RuntimeDir, r.Key, f.socket, path, oldHash), nil, store.ErrEpochReview.Error())
	f.confirm(t, path, r.ReviewHash)
	blank := alteredInventory{next, func(v *broker.ReplayInventory) { v.OpenedBy = nil }}
	if _, err := f.a.accounts.ObserveReplay(ctx, blank); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if sender, err := store.OpenReplaySender(ctx, f.cfg, blank); sender != nil || !errors.Is(err, evidence.ErrScope) {
		t.Fatal(sender, err)
	}
	other := f.a.accounts
	other.AccountID = "other-account"
	if _, err := other.EpochAudit(ctx, r.Actor, r.Previous, "fills", 0); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if _, err := f.a.accounts.EpochStatus(ctx, "other-user", r.Key); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal(err)
	}
	t.Log("missing_or_stale_prices_blocked=true opening_price_change=1010_to_1011 immutable_reviews=2 unauthenticated_book_rejected=true")
}

func TestReplayEpochAtomicConfirmationAndLostCommit(t *testing.T) {
	ctx := t.Context()
	f := newEpochFixture(t, fakebroker.Script{})
	pending := f.a.create(t, "before", atPar("BUY", "0.1"))
	r := f.begin(t)
	_, next, path := f.replacement(t, r, capacityBalances("1000", "0"))
	r = f.review(t, path)
	_, err := f.a.book.Pool.Exec(ctx, `CREATE FUNCTION epoch_fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected epoch commit failure'; END; $$;
		CREATE CONSTRAINT TRIGGER epoch_fault AFTER UPDATE ON replay_epoch_resets DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW WHEN(NEW.confirmed_at IS NOT NULL) EXECUTE FUNCTION epoch_fail_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	failed, err := f.a.accounts.ConfirmEpochReset(ctx, f.cfg.RuntimeDir, r.Actor, r.Key, r.ReviewHash, f.venue, next)
	if err == nil || !strings.Contains(err.Error(), "injected epoch commit failure") || failed.ConfirmedAt != 0 {
		t.Fatal(failed, err)
	}
	previous, err := f.a.accounts.Current(ctx)
	if err != nil || !previous.ResetPaused || previous.Epoch != r.Previous {
		t.Fatal(previous, err)
	}
	if h, err := f.a.book.Current(ctx, f.a.b, pending.v.Payload.ProposalID); err != nil || h.State != "PENDING_APPROVAL" {
		t.Fatal(h, err)
	}
	orders := f.audit(t, r.Previous, "orders")
	if orders[0]["state"] != "READY" || orders[0]["held_amount"] != "20.02" || len(f.audit(t, r.Next, "baselines")) != 0 {
		t.Fatal(orders)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "DROP TRIGGER epoch_fault ON replay_epoch_resets"); err != nil {
		t.Fatal(err)
	}
	var loss commitReplyLoss
	a := f.a.accounts
	a.Pool = commitFaultPool(t, f.senderFixture, &loss)
	loss.armed.Store(true)
	ambiguous, err := a.ConfirmEpochReset(ctx, f.cfg.RuntimeDir, r.Actor, r.Key, r.ReviewHash, f.venue, next)
	if err == nil || loss.discarded.Load() == 0 || ambiguous.ConfirmedAt != 0 {
		t.Fatal(ambiguous, loss.discarded.Load(), err)
	}
	// Restart and retry the exact immutable selection. Offline readers cannot make another effect.
	f.exchange.SetInventoryAvailable(false)
	if again := f.confirm(t, path, r.ReviewHash); again.Next != r.Next {
		t.Fatal(again)
	}
	orders = f.audit(t, r.Previous, "orders")
	if orders[0]["state"] != "ABORTED" || len(f.audit(t, r.Next, "baselines")) != 1 || len(f.audit(t, r.Previous, "dispatch")) != 1 ||
		len(f.audit(t, r.Previous, "reviews")) != 1 {
		t.Fatal(orders)
	}
	t.Logf("injected_COMMIT_failure=all_writes_rolled_back lost_COMMIT_reply_bytes=%d persisted_rotations=1 baseline_rows=1 ready_abort_rows=1 submit_receipts=0", loss.discarded.Load())
}

func TestReplayEpochContradictedReadyStaysPaused(t *testing.T) {
	ctx := t.Context()
	f := newEpochFixture(t, fakebroker.Script{})
	// Inject an independently received order with the local READY's ID. It is not provably unsent.
	o, err := f.venue.Client.Submit(ctx, broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: f.intent.ClientOrderID, Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "100", Quantity: "0.2"})
	if err != nil || o.ID != 1 {
		t.Fatal(o, err)
	}
	r := f.begin(t)
	_, next, _ := f.replacement(t, r, capacityBalances("2000", "0"))
	if _, err = f.a.accounts.ReviewEpochReset(ctx, f.cfg.RuntimeDir, r.Actor, r.Key, f.venue, next); !errors.Is(err, store.ErrEpochReview) {
		t.Fatal(err)
	}
	r, err = f.a.accounts.EpochStatus(ctx, r.Actor, r.Key)
	if err != nil || r.Phase != "PAUSED" || r.ReviewHash != "" {
		t.Fatal(r, err)
	}
	old := f.audit(t, r.Previous, "orders")
	if old[0]["state"] != "READY" || old[0]["held_amount"] != "20.02" || len(f.audit(t, r.Next, "baselines")) != 0 {
		t.Fatal(old)
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil || f.venue.submits.Load() != 0 || stats.SubmitReceipts != 1 {
		t.Fatal(stats, err)
	}
	t.Log("contradicted_READY=1 venue_fixture_injections=1 application_submits=0 old_reserved_USDT=20.02 candidate_baselines=0")
}

func TestReplayEpochArchivedHaltAndLegacyFixture(t *testing.T) {
	ctx := t.Context()
	f := epochFixtureWithFunds(t, fakebroker.Script{}, "900", "1")
	tripped := f.a.mark(t, f.clock.Add(1), "50", false)
	if tripped.Drawdown.HaltAt == 0 || tripped.Valuation.NAV != "950" {
		t.Fatal(tripped)
	}
	r := f.begin(t)
	_, _, path := f.replacement(t, r, capacityBalances("2000", "0"))
	r = f.review(t, path)
	f.confirm(t, path, r.ReviewHash)
	baselines := f.audit(t, r.Previous, "baselines")
	if len(baselines) != 1 || baselines[0]["halt_nav"] != "950" || baselines[0]["nav"] != "1000" {
		t.Fatal(baselines)
	}
	if state, err := f.a.accounts.Current(ctx); err != nil || state.Drawdown.HaltAt != 0 || state.Baseline.NAV != "2000" || *state.DayPnL != "0" {
		t.Fatal(state, err)
	}
	cliJSON(t, f.cmd(ctx, "import-fixture", "../evals/fixtures/replay-v1.json"), nil, evidence.ErrScope.Error())
	var quotes, opening int
	if err := f.a.book.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM market_quotes),(SELECT count(*) FROM account_snapshots WHERE epoch=$1)`, r.Next).Scan(&quotes, &opening); err != nil || quotes != 0 || opening != 1 {
		t.Fatal(quotes, opening, err)
	}
	t.Log("old_drawdown_NAV=950 old_baseline=1000 old_trip_archived=true new_baseline=2000 new_PnL=0 unscoped_import_quotes=0")
}

func TestReplayEpochUpgradeAndRestoreFences(t *testing.T) {
	ctx := t.Context()
	p, _ := recoveryDatabase(t)
	schemaThrough(t, p, "014_replay_restore.sql")
	a := store.Accounts{Pool: p, Mode: config.Replay, AccountID: "upgrade-" + rand.Text()}
	old := historicalAccount(t, a)
	i, err := approveOld(t, old, "approved-014", "BUY", "0.2", "0.02")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.Migrate(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	if err = os.WriteFile(filepath.Join(dir, "RECOVERY_REQUIRED"), []byte("isolated"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginEpochReset(ctx, dir, old.b.OwnerID, "k"); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if _, err = p.Exec(ctx, "CREATE SCHEMA finagent_restore; CREATE TABLE finagent_restore.control(singleton boolean)"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginEpochReset(ctx, t.TempDir(), old.b.OwnerID, "k"); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	// This schema is a fault injector in a private test database. Inspect the existing row without taking off its fence.
	orders, err := a.EpochAudit(ctx, old.b.OwnerID, old.b.Epoch, "orders", 0)
	if err != nil || len(orders.Records) != 1 || !strings.Contains(string(orders.Records[0]), i.ClientOrderID) || !strings.Contains(string(orders.Records[0]), "20.02") {
		t.Fatal(orders, err)
	}
	var count int
	if err = p.QueryRow(ctx, "SELECT count(*) FROM replay_epoch_resets").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
	t.Log("migration_014_twice_to_015 old_approval_and_hold_preserved=20.02 recovery_marker_and_separate_database_fence=blocked reset_rows=0")
}

//go:build integration

package integration

import (
	"crypto/rand"
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func historicalAccount(t *testing.T, a store.Accounts) capacityAccount {
	t.Helper()
	ctx, pool := t.Context(), a.Pool
	snapshot := ledger.Snapshot{Venue: config.Replay.Venue(), Schema: "account/v1", ObservedAt: capacityAt, Balances: capacityBalances("900", "1"),
		OpenOrders: []ledger.Order{}, Quotes: []evidence.Quote{{Venue: config.Replay.Venue(), Symbol: "BTCUSDT", Bid: "100", Ask: "100", BidQty: "2", AskQty: "2", SourceTime: capacityAt, ReceivedAt: capacityAt}}}
	_, rules := manualTerms(t)
	if err := a.Record(ctx, snapshot, capacityAt, false); err != nil {
		t.Fatal(err)
	}
	state, err := a.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return capacityAccount{book: store.Proposals{Pool: pool, Now: replayClock(capacityAt)}, accounts: a,
		b: proposal.Binding{Environment: config.Replay, AccountID: a.AccountID, Epoch: state.Epoch, OwnerID: "operator"}, snapshot: snapshot, rules: rules}
}

// These are already-approved 008 records. Supply their frozen 008 review inputs
// before installing the current admission policy and its later schema.
func approveOld(t *testing.T, a capacityAccount, id, side, qty, fee string) (store.Intent, error) {
	t.Helper()
	ctx := t.Context()
	p := a.create(t, id, atPar(side, qty))
	state, err := a.accounts.Current(ctx)
	if err != nil {
		return store.Intent{}, err
	}
	r := store.ReviewedRisk{Binding: a.b, Reference: p.v.Reference(), PortfolioVersion: state.Version,
		PolicyVersion: "replay-spot-capacity/v2", AccountAsOf: capacityAt, QuoteAsOf: capacityAt, FeeBufferUSDT: fee}
	return a.book.Confirm(ctx, a.b, p.v.Reference(), p.rules, fixedReview(r))
}

func TestReplaySenderReadsOlderOutbox(t *testing.T) {
	ctx, pool := t.Context(), isolatedPool(t)
	schemaThrough(t, pool, "008_replay_drawdown.sql")
	accounts := store.Accounts{Pool: pool, AccountID: "old-" + rand.Text(), Mode: config.Replay}
	// A different account has the earliest event in the same application database.
	other := accounts
	other.AccountID = "other-" + rand.Text()
	oa := historicalAccount(t, other)
	if _, err := approveOld(t, oa, "elsewhere", "BUY", "0.2", "0.02"); err != nil {
		t.Fatal(err)
	}
	a := historicalAccount(t, accounts)
	i, err := approveOld(t, a, "existing-claim", "BUY", "0.2", "0.02")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE order_intents SET state='DISPATCHING' WHERE intent_id=$1", i.ID); err != nil {
		t.Fatal(err)
	}
	sell, err := approveOld(t, a, "existing-ready", "SELL", "0.4", "0")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	scope := broker.Scope{Venue: config.Replay.Venue(), AccountID: a.b.AccountID, Epoch: a.b.Epoch}
	exchange, err := fakebroker.Open(ctx, exchangeDB(t), scope, fakebroker.Script{})
	if err != nil {
		t.Fatal(err)
	}
	if err = exchange.SetOpeningBalances(ctx, a.snapshot.Balances); err != nil {
		t.Fatal(err)
	}
	client, _, _ := listenBook(t, exchange, scope)
	venue := &countedVenue{ReplayOrderClient: client}
	cfg := store.ReplaySenderConfig{Accounts: accounts, RuntimeDir: t.TempDir(), Now: replayClock(capacityAt + 1), Rules: replayRules(a.rules)}
	s, err := store.OpenReplaySender(ctx, cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Wake(ctx, 1); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("foreign outbox event", err)
	}
	got, err := s.NextReady(ctx)
	if err != nil || got.State != "ACKNOWLEDGED" || got.ID != sell.ID || got.ClientOrderID != sell.ClientOrderID {
		t.Fatal(got, err)
	}
	if _, err = s.NextReady(ctx); !errors.Is(err, store.ErrOutboxEmpty) {
		t.Fatal(err)
	}
	var ok bool
	err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM order_intents WHERE state='READY')=1
		AND (SELECT count(*) FROM order_intents WHERE intent_id=$1 AND state='SUBMISSION_UNKNOWN')=1
		AND (SELECT count(*) FROM reservations)=3 AND (SELECT count(*) FROM outbox)=3
		AND (SELECT count(*) FROM replay_dispatch_events WHERE to_state='DISPATCHING')=1`, i.ID).Scan(&ok)
	stats, e2 := exchange.Counts(ctx)
	if err != nil || e2 != nil || !ok || venue.submits.Load() != 1 || stats.SubmitReceipts != 1 || stats.ExternalOrders != 1 {
		t.Fatal(ok, stats, err, e2)
	}
	t.Log("upgrade=008 orphan=SUBMISSION_UNKNOWN older_ready_sell=ACKNOWLEDGED foreign_ready_untouched=1 active_submits=1 receipts=1 external_orders=1 holds=3")
}

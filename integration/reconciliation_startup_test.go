//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/replayclient"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type inventoryObservation struct {
	*countedVenue
	seen func(broker.ReplayInventory) (broker.ReplayInventory, error)
}

func (v inventoryObservation) Inventory(ctx context.Context) (broker.ReplayInventory, error) {
	o, err := v.countedVenue.Inventory(ctx)
	if err != nil {
		return o, err
	}
	return v.seen(o)
}
func startupResult(t *testing.T, f senderFixture, want string) {
	t.Helper()
	report, err := f.a.accounts.Reconciliation(t.Context())
	if err != nil || report.Startup == nil || report.Startup.Result != want {
		t.Fatal("startup", want, report.Startup, err)
	}
}
func TestReplayReconciliationUnmappedAtStartup(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "SELL", fakebroker.Script{})
	control, err := replayclient.Dial(f.socket, f.venue.Scope())
	if err != nil {
		t.Fatal(err)
	}
	order, err := control.Submit(ctx, broker.LimitOrder{ClientOrderID: "unmapped-fixture", Symbol: "BTCUSDT", Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Quantity: "0.1", Price: "100"})
	if err != nil {
		t.Fatal(err)
	}
	s := f.open(t)
	startupResult(t, f, "UNMAPPED_OPEN_ORDER")
	newBuy := f.a.create(t, "blocked-at-startup", atPar("BUY", "0.1"))
	f.a.expectDecision(t, newBuy, risk.ReconciliationRequired)
	decision, _, _ := decisionFor(t, f.a, newBuy)
	if decision.StartupCheckID < 1 || decision.StartupResult != "UNMAPPED_OPEN_ORDER" {
		t.Fatal(decision)
	}
	if _, err = s.NextReady(ctx); !errors.Is(err, store.ErrStartupReconciliation) {
		t.Fatal(err)
	}
	f.check(t, senderRows{"READY", 1, 1, 0, 0, "1"}, 0, 1, 1, 0)
	if _, err = control.Cancel(ctx, broker.OrderRef{Symbol: order.Symbol, OrderID: order.ID}); err != nil {
		t.Fatal(err)
	}
	report, err := s.ReconcileStartup(ctx)
	if err != nil || report.Result != "CONSISTENT" {
		t.Fatal(report, err)
	}
	i, err := s.NextReady(ctx)
	if err != nil || i.ID != f.intent.ID || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "1"}, 1, 2, 2, 0)
	t.Log("startup=UNMAPPED_OPEN_ORDER blocked_approval_and_dispatch=true initial_app_submits=0 external_existing=1 corrected_inventory=CONSISTENT resumed_app_submits=1")
}

func TestReplayReconciliationChangedDuringRead(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "SELL", fakebroker.Script{})
	changed := false
	venue := inventoryObservation{f.venue, func(o broker.ReplayInventory) (broker.ReplayInventory, error) {
		if !changed {
			startupResult(t, f, "CHECKING")
			f.a.expectDecision(t, f.a.create(t, "during-check", atPar("BUY", "0.1")), risk.ReconciliationRequired)
			f.a.mark(t, f.clock.Load(), "100", false)
			changed = true
		}
		return o, nil
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startupResult(t, f, "LOCAL_OBSERVATION_CHANGED")
	if _, err = s.NextReady(ctx); !errors.Is(err, store.ErrStartupReconciliation) {
		t.Fatal(err)
	}
	r, err := s.ReconcileStartup(ctx)
	if err != nil || r.Result != "CONSISTENT" {
		t.Fatal(r, err)
	}
	f.check(t, senderRows{"READY", 1, 1, 0, 0, "1"}, 0, 0, 0, 0)
}

func TestReplayReconciliationStartupEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, result string
		change       func(broker.ReplayInventory) (broker.ReplayInventory, error)
	}{
		{"wrong_epoch", "INVENTORY_SCOPE_MISMATCH", func(v broker.ReplayInventory) (broker.ReplayInventory, error) { v.Scope.Epoch++; return v, nil }},
		{"unavailable", "INVENTORY_UNAVAILABLE", func(v broker.ReplayInventory) (broker.ReplayInventory, error) { return v, broker.ErrUnavailable }},
		{"balance_difference", "ACCOUNT_DIFFERENCE", func(v broker.ReplayInventory) (broker.ReplayInventory, error) {
			v.Balances[0].Free = "0"
			return v, nil
		}},
		{"absent_order_list", "INVALID_INVENTORY", func(v broker.ReplayInventory) (broker.ReplayInventory, error) { v.OpenOrders = nil; return v, nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			s, err := store.OpenReplaySender(t.Context(), f.cfg, inventoryObservation{f.venue, tc.change})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			startupResult(t, f, tc.result)
			if _, err = s.Wake(t.Context(), f.event); !errors.Is(err, store.ErrStartupReconciliation) {
				t.Fatal(err)
			}
			f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
		})
	}
}

// Record the fixture's actual balances and open orders as a new local observation.
func observeInventory(t *testing.T, f *senderFixture) broker.ReplayInventory {
	t.Helper()
	inv, err := f.venue.Inventory(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	at := f.clock.Add(1)
	snap := drawdownSnapshot(f.a.snapshot, at, "100")
	snap.Balances, snap.OpenOrders = inv.Balances, []ledger.Order{}
	for _, o := range inv.OpenOrders {
		snap.OpenOrders = append(snap.OpenOrders, o.Order)
	}
	if err = f.a.accounts.Record(t.Context(), snap, at, false); err != nil {
		t.Fatal(err)
	}
	f.a.snapshot = snap
	return inv
}
func TestReplayReconciliationMappedAndFilled(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	if _, err := s.NextReady(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()
	v := observeInventory(t, &f)
	if len(v.OpenOrders) != 1 || len(v.Fills) != 0 {
		t.Fatal(v)
	}
	s = f.open(t)
	startupResult(t, f, "CONSISTENT")
	if _, err := f.exchange.Fill(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99"); err != nil {
		t.Fatal(err)
	}
	v = observeInventory(t, &f)
	var cash, position ledger.Balance
	for _, b := range v.Balances {
		if b.Asset == "USDT" {
			cash = b
		}
		if b.Asset == "BTC" {
			position = b
		}
	}
	if cash.Free != "0.26" || cash.Locked != "40" || position.Free != "0.2" || len(v.OpenOrders) != 1 || v.OpenOrders[0].Executed != "0.2" || len(v.Fills) != 1 || v.Fills[0].Price != "99" {
		t.Fatal(v)
	}
	r, err := s.ReconcileStartup(ctx)
	if err != nil || r.Result != "TRADES_AWAITING_LEDGER" {
		t.Fatal(r, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 0)
	// Current independent balances and the outstanding buy are both verified. A
	// manual reduction may sell 0.1 of the observed 0.2 BTC while settlement is pending.
	f.a.book.Now = f.cfg.Now
	sell := f.a.expectDecision(t, f.a.create(t, "verified-reduction", atPar("SELL", "0.1")), risk.Allow)
	// Even a newer local observation needs its own proof before use during pending settlement.
	observeInventory(t, &f)
	if _, err = s.NextReady(ctx); !errors.Is(err, store.ErrStartupReconciliation) {
		t.Fatal("used obsolete balance proof", err)
	}
	r, err = s.ReconcileStartup(ctx)
	if err != nil || r.Result != "TRADES_AWAITING_LEDGER" {
		t.Fatal(r, err)
	}
	sent, err := s.NextReady(ctx)
	if err != nil || sent.ID != sell.ID || sent.State != "ACKNOWLEDGED" {
		t.Fatal(sent, err)
	}
	t.Log("inventory_open=1 mapped=true fill_qty=0.2 fill_price=99 actual_free_usdt=0.26 actual_locked_usdt=40 base_btc=0.2 trade_evidence_preserved=true local_hold=60.06")
}

func TestReplayReconciliationResolvedNeedsAccountProof(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "SELL", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply}}})
	s := f.open(t)
	if _, err := s.NextReady(ctx); !errors.Is(err, broker.ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	f.clock.Add(1000)
	if i, err := s.NextLookup(ctx); err != nil || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	startupResult(t, f, "ACCOUNT_DIFFERENCE")
	f.a.book.Now = f.cfg.Now
	buy := f.a.create(t, "after-id-found", atPar("BUY", "0.1"))
	f.a.expectDecision(t, buy, risk.ReconciliationRequired)
	observeInventory(t, &f)
	r, err := s.ReconcileStartup(ctx)
	if err != nil || r.Result != "CONSISTENT" {
		t.Fatal(r, err)
	}
	f.a.expectDecision(t, buy, risk.Allow)
	f.check(t, senderRows{"ACKNOWLEDGED", 2, 2, 1, 1, "1"}, 1, 1, 1, 1)
}

func TestReplayReconciliationMissingKnownTrade(t *testing.T) {
	ctx := t.Context()
	f, s := lostOrder(t, 0)
	if _, err := f.exchange.Fill(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "100"); err != nil {
		t.Fatal(err)
	}
	f.clock.Add(1000)
	if _, err := s.NextLookup(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()
	// The second source now claims the pre-order balances and no trades, contradicting the durable FILLED receipt.
	venue := inventoryObservation{f.venue, func(v broker.ReplayInventory) (broker.ReplayInventory, error) {
		v.Balances = f.a.snapshot.Balances
		v.Fills = []broker.Fill{}
		return v, nil
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startupResult(t, f, "MISSING_TRADE_EVIDENCE")
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 1)
}

func TestReplayReconciliationBlockedWakePreservesAlert(t *testing.T) {
	ctx := t.Context()
	f, s := lostOrder(t, 0)
	s.Close()
	s = f.open(t)
	startupResult(t, f, "UNMAPPED_OPEN_ORDER")
	f.a.mark(t, f.clock.Add(60001), "100", false)
	sell := f.a.expectDecision(t, f.a.create(t, "unverified-at-startup", proposal.Draft{Symbol: "ETHUSDT", Side: "SELL", LimitPrice: "100", Quantity: "0.1"}), risk.Allow)
	var event int64
	if err := f.a.book.Pool.QueryRow(ctx, "SELECT event_id FROM outbox WHERE intent_id=$1", sell.ID).Scan(&event); err != nil {
		t.Fatal(err)
	}
	ready, err := s.Wake(ctx, event)
	if !errors.Is(err, store.ErrStartupReconciliation) {
		t.Fatal(ready, err)
	}
	r, err := f.a.accounts.Reconciliation(ctx)
	if err != nil || r.Manual != 1 || ready != sell {
		t.Fatal("blocked delivery lost independent escalation", r.Manual, ready, err)
	}
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 2, 2, 1, 0, "60.06"}, 1, 1, 1, 0)
}

//go:build integration

package integration

import (
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func tripKnownBuy(t *testing.T, f *senderFixture) {
	t.Helper()
	for n := range f.a.snapshot.Quotes {
		if q := &f.a.snapshot.Quotes[n]; q.Symbol == "ETHUSDT" {
			q.Bid, q.Ask = "90", "90"
		}
	}
	a := f.a.mark(t, f.clock.Add(1), "100", false)
	if a.Drawdown.HaltAt == 0 {
		t.Fatal(a)
	}
}

func TestReplayCancelHaltWhileOtherSubmitUnknown(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.Accept}, {Reply: fakebroker.DropReply}}})
	s := f.open(t)
	fillSubmit(t, f, s)
	observeInventory(t, &f)
	fillCheck(t, s, "CONSISTENT")
	f.a.book.Now = f.cfg.Now
	reduce := proposal.Draft{Symbol: "ETHUSDT", Side: "SELL", Quantity: "0.2", LimitPrice: "100"}
	sell := f.a.expectDecision(t, f.a.create(t, "human-sale", reduce), risk.Allow)
	i, err := s.NextReady(ctx)
	if !errors.Is(err, broker.ErrOutcomeUnknown) || i.ID != sell.ID {
		t.Fatal(i, err)
	}
	tripKnownBuy(t, &f)
	if _, err = f.a.book.RequestReplayCancel(ctx, f.a.b, sell.ID, "unknown-sale"); !errors.Is(err, store.ErrOrderNotOpen) {
		t.Fatal(err)
	}
	q := orderReport(t, f)
	if q.Origin != "DRAWDOWN" || q.CancelState != "REQUESTED" || q.ReservedAmount != "60.06" {
		t.Fatal(q)
	}
	r, err := s.NextCancel(ctx)
	if err != nil || r.ID != q.RequestID || r.State != "CONFIRMED" {
		t.Fatal(r, err)
	}
	fillCheck(t, s, "UNMAPPED_OPEN_ORDER")
	if o := orderReport(t, f); o.ReleasedAmount != "" || o.ReservedAmount != "60.06" {
		t.Fatal(o)
	}
	f.clock.Add(1000)
	i, err = s.NextLookup(ctx)
	if err != nil || i.State != "ACKNOWLEDGED" || i.ID != sell.ID {
		t.Fatal(i, err)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "ORDERS_RECONCILED")
	if _, err = s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
		t.Fatal(err)
	}
	rpts, err := f.a.accounts.Orders(ctx)
	if err != nil || rpts.Total != 2 || rpts.Recent[0].IntentID != sell.ID || rpts.Recent[0].CancelState != "NONE" || rpts.Recent[0].ExternalStatus != "NEW" || rpts.Recent[0].ReservedAmount != "0.2" {
		t.Fatal(rpts, err)
	}
	// A verified human reduction is still allowed during the active halt, and the sender actually submits it.
	f.a.book.Now = f.cfg.Now
	f.a.expectDecision(t, f.a.create(t, "buy-after-halt", atPar("BUY", "0.1")), risk.DrawdownHalt)
	reduce.Quantity = "0.1"
	reduce.LimitPrice = "90"
	manual := f.a.expectDecision(t, f.a.create(t, "post-halt-sale", reduce), risk.Allow)
	i, err = s.NextReady(ctx)
	if err != nil || i.ID != manual.ID || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	inv, err := f.venue.Inventory(ctx)
	if err != nil || len(inv.ClosedOrders) != 1 || inv.ClosedOrders[0].Side != "BUY" || len(inv.OpenOrders) != 2 || inv.OpenOrders[0].Side != "SELL" || inv.OpenOrders[1].Side != "SELL" {
		t.Fatal(inv, err)
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil || stats.CancelReceipts != 1 || stats.LookupReceipts != 1 || stats.SubmitReceipts != 3 || stats.Fills != 0 {
		t.Fatal(stats, err)
	}
	t.Log("halt=active known_buy_cancels=1 unrelated_unknown_sell_lookup=1 buy_release=60.06 existing_sell_cancel=NONE new_buy=DAILY_DRAWDOWN_HALT explicit_new_sell=ACKNOWLEDGED automatic_sells=0")
}

func TestReplayCancelHaltBeforeBuyMapping(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply}}})
	s := f.open(t)
	if i, err := s.NextReady(ctx); !errors.Is(err, broker.ErrOutcomeUnknown) || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(i, err)
	}
	tripKnownBuy(t, &f)
	if o := orderReport(t, f); o.CancelState != "NONE" || o.ExternalOrderID != 0 || o.ReservedAmount != "60.06" {
		t.Fatal(o)
	}
	if _, err := s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
		t.Fatal(err)
	}
	cancelCounts(t, f, 0, 0)
	f.clock.Add(1000)
	i, err := s.NextLookup(ctx)
	if err != nil || i.ID != f.intent.ID || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	q := orderReport(t, f)
	if q.Origin != "DRAWDOWN" || q.ExternalOrderID != 1 || q.CancelState != "REQUESTED" {
		t.Fatal(q)
	}
	if _, err = s.NextCancel(ctx); err != nil {
		t.Fatal(err)
	}
	fillCheck(t, s, "ACCOUNT_PREDATES_TERMINAL")
	observeInventory(t, &f)
	fillCheck(t, s, "ORDERS_RECONCILED")
	if o := orderReport(t, f); o.ReleasedAmount != "60.06" || o.ReservedAmount != "0" {
		t.Fatal(o)
	}
	cancelCounts(t, f, 1, 0)
	t.Log("unknown_buy=0_cancel_packets lookup_found=1 newly_mapped_buy_auto_queued=1 cancel_receipts=1 pretrade_snapshot_held=60.06 reconciled_release=60.06")
}

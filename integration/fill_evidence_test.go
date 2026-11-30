//go:build integration

package integration

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type eventObservation struct {
	*countedVenue
	apply func([]broker.Delivery)
}

func (v eventObservation) Events(ctx context.Context, after int64, limit int) ([]broker.Delivery, error) {
	p, err := v.countedVenue.Events(ctx, after, limit)
	if err == nil {
		v.apply(p)
	}
	return p, err
}

func TestReplayFillOutOfOrderDelivery(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
	for _, q := range []string{"0.2", "0.4"} {
		if _, err := f.exchange.FillAt(ctx, ref, q, "100", "0", "USDT", f.clock.Add(1)); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []int64{2, 1, 3, 2} {
		if err := f.exchange.Redeliver(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	// First-time events arrive FILLED, NEW, PARTIALLY_FILLED. Keep independent delivery cursors in wire order.
	s.Close()
	observeInventory(t, &f)
	var order []int64
	venue := eventObservation{f.venue, func(page []broker.Delivery) {
		if len(page) != 7 {
			return
		}
		page[0].Event, page[1].Event, page[2].Event = page[2].Event, page[0].Event, page[1].Event
		for _, d := range page {
			order = append(order, d.Event.ID)
		}
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n, err := s.SyncDeliveries(ctx); err != nil || n != 7 {
		t.Fatal(n, err)
	}
	r := filledReport(t, f, 2)
	if !reflect.DeepEqual(order, []int64{3, 1, 2, 2, 1, 3, 2}) || r.Cursor != 7 || r.Events != 3 || r.Recent[0].BookedQuantity != "0.6" || r.Recent[0].ReservedAmount != "0" {
		t.Fatal(order, r)
	}
	if n, err := s.SyncDeliveries(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 1, 1, "0"}, 1, 1, 1, 0)
	t.Log("event_ids=[3,1,2,2,1,3,2] distinct_events=3 cursor=7 trades=2 cumulative=0.6 remaining_hold=0 orders=1")
}

func TestReplayFillConflictingEvidence(t *testing.T) {
	cases := []struct {
		name, result string
		change       func(*broker.ReplayInventory)
	}{
		{"same_trade_different_fee", "TRADE_ID_CONFLICT", func(v *broker.ReplayInventory) { v.Fills[0].Commission = "0.04" }},
		{"substituted_trade_id", "MISSING_TRADE_EVIDENCE", func(v *broker.ReplayInventory) { v.Fills[0].TradeID++ }},
		{"duplicate_conflicting", "TRADE_ID_CONFLICT", func(v *broker.ReplayInventory) {
			copy := v.Fills[0]
			copy.Price = "98"
			v.Fills = append(v.Fills, copy)
		}},
		{"future_trade", "INVALID_TRADE_EVIDENCE", func(v *broker.ReplayInventory) { v.Fills[0].TradeTime = capacityAt + 100000 }},
		{"wrong_epoch", "INVENTORY_SCOPE_MISMATCH", func(v *broker.ReplayInventory) { v.Fills[0].Scope.Epoch++ }},
		{"bad_fee_asset", "INVALID_TRADE_EVIDENCE", func(v *broker.ReplayInventory) { v.Fills[0].CommissionAsset = "bad fee!" }},
		{"above_buy_limit", "TRADE_PRICE_CONFLICT", func(v *broker.ReplayInventory) { v.Fills[0].Price = "100.01" }},
		{"omitted_trade", "MISSING_TRADE_EVIDENCE", func(v *broker.ReplayInventory) { v.Fills = []broker.Fill{} }},
		{"regressed_order_and_trades", "MISSING_TRADE_EVIDENCE", func(v *broker.ReplayInventory) {
			v.Fills = []broker.Fill{}
			v.OpenOrders[0].Executed = "0"
			v.OpenOrders[0].Status = "NEW"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			s := f.open(t)
			fillSubmit(t, f, s)
			if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.01", "USDT", f.clock.Add(1)); err != nil {
				t.Fatal(err)
			}
			observeInventory(t, &f)
			fillCheck(t, s, "FILLS_RECONCILED")
			s.Close()
			before := filledReport(t, f, 1)
			v := inventoryObservation{f.venue, func(v broker.ReplayInventory) (broker.ReplayInventory, error) { tc.change(&v); return v, nil }}
			s, err := store.OpenReplaySender(ctx, f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			startupResult(t, f, tc.result)
			after := filledReport(t, f, 1)
			if !reflect.DeepEqual(before, after) || after.Recent[0].ReservedAmount != "40.04" {
				t.Fatal(before, after)
			}
			f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "40.04"}, 1, 1, 1, 0)
		})
	}
}

func TestReplayFillDuplicateDecimalsAndAtomicConflict(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	s.Close()
	ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
	if _, err := f.exchange.FillAt(ctx, ref, "0.2", "99", "0.002", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	corrupt := false
	venue := inventoryObservation{f.venue, func(v broker.ReplayInventory) (broker.ReplayInventory, error) {
		dup := v.Fills[0]
		dup.Price = "99.000"
		dup.Quantity = "0.2000"
		dup.Commission = "0.0020"
		v.Fills = append(v.Fills, dup)
		if corrupt {
			v.Fills[0].Commission = "0.033"
			v.Fills[len(v.Fills)-1].Commission = "0.033"
		}
		return v, nil
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startupResult(t, f, "FILLS_RECONCILED")
	original := filledReport(t, f, 1)
	if _, err = f.exchange.FillAt(ctx, ref, "0.1", "99", "0.001", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	corrupt = true
	fillCheck(t, s, "TRADE_ID_CONFLICT")
	after := filledReport(t, f, 1)
	if !reflect.DeepEqual(original, after) {
		t.Fatal(original, after)
	}
	corrupt = false
	fillCheck(t, s, "FILLS_RECONCILED")
	if r := filledReport(t, f, 2); r.Recent[0].ReservedAmount != "30.03" {
		t.Fatal(r)
	}
}

func TestReplayFillEventConflictAndEpoch(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	if _, err := s.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if err := f.exchange.Redeliver(ctx, 1); err != nil {
		t.Fatal(err)
	}
	kind := "changed"
	venue := eventObservation{f.venue, func(p []broker.Delivery) {
		for i := range p {
			switch kind {
			case "changed":
				p[i].Event.Order.Price = "1"
			case "foreign":
				p[i].Event.Order.Scope.Epoch++
			}
		}
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, k := range []string{"changed", "foreign"} {
		kind = k
		if n, err := s.SyncDeliveries(ctx); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		startupResult(t, f, "EVENT_EVIDENCE_CONFLICT")
		r := filledReport(t, f, 0)
		if r.Cursor != 1 || r.Events != 1 {
			t.Fatal(r)
		}
	}
	var quarantined int
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT count(*) FROM replay_stream_quarantine WHERE receiver_epoch=$1 AND reason='HTTP_DELIVERY_CONFLICT'", f.a.b.Epoch).Scan(&quarantined); err != nil || quarantined != 2 {
		t.Fatal(quarantined, err)
	}
	kind = "valid"
	if n, err := s.SyncDeliveries(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	r := filledReport(t, f, 0)
	if r.Cursor != 2 || r.Events != 1 {
		t.Fatal(r)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", f.a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SyncDeliveries(ctx); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
}

func TestReplayFillSymbolScopedIDs(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	p := f.a.create(t, "second-symbol", proposal.Draft{Symbol: "ETHUSDT", Side: "SELL", LimitPrice: "100", Quantity: "0.1"})
	i := f.a.expectDecision(t, p, risk.Allow)
	if got, err := s.NextReady(ctx); err != nil || got.ID != i.ID {
		t.Fatal(got, err)
	}
	for n, symbol := range []string{"BTCUSDT", "ETHUSDT"} {
		fill, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: symbol, OrderID: int64(n + 1)}, "0.1", "100", "0", "USDT", f.clock.Add(1))
		if err != nil || fill.TradeID != 1 {
			t.Fatal(fill, err)
		}
	}
	observeInventory(t, &f)
	fillCheck(t, s, "FILLS_RECONCILED")
	r := filledReport(t, f, 2)
	if r.Recent[0].TradeID != 1 || r.Recent[1].TradeID != 1 || r.Recent[0].Symbol == r.Recent[1].Symbol || r.Recent[0].IntentID == r.Recent[1].IntentID {
		t.Fatal(r)
	}
	t.Log("trade_id=1 symbols=[BTCUSDT,ETHUSDT] mapped_intents=2 booked=2")
}

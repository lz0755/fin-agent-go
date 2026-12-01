//go:build integration

package integration

import (
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayFillProofTiming(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", capacityAt+10); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f) // Same balances, but this snapshot is timestamped before the actual trade.
	f.clock.Store(capacityAt + 11)
	fillCheck(t, s, "ACCOUNT_PREDATES_TRADE")
	r := filledReport(t, f, 1)
	if r.Recent[0].TradeTime <= f.a.snapshot.ObservedAt || r.Recent[0].ReservedAmount != "60.06" || r.Recent[0].SettledQuantity != "0" {
		t.Fatal(r)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "FILLS_RECONCILED")
	if r = filledReport(t, f, 1); r.Recent[0].ReservedAmount != "40.04" {
		t.Fatal(r)
	}
}

func TestReplayFillManagedCommissionNeedsQuote(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "SELL", fakebroker.Script{})
	balances := append(append([]ledger.Balance{}, f.a.snapshot.Balances...), ledger.Balance{Asset: "ETH", Free: "0.05", Locked: "0"})
	if err := f.exchange.SetOpeningBalances(ctx, balances); err != nil {
		t.Fatal(err)
	}
	f.a.snapshot.Balances = balances
	f.a.mark(t, f.clock.Add(1), "100", false)
	s := f.open(t)
	fillSubmit(t, f, s)
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.4", "101", "0.05", "ETH", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	quotes := append([]evidence.Quote{}, f.a.snapshot.Quotes...)
	f.a.snapshot.Quotes = nil
	for _, q := range quotes {
		if q.Symbol != "ETHUSDT" {
			f.a.snapshot.Quotes = append(f.a.snapshot.Quotes, q)
		}
	}
	f.a.mark(t, f.clock.Add(1), "100", false)
	fillCheck(t, s, "FEE_RECONCILIATION_REQUIRED")
	if r := filledReport(t, f, 1); r.Recent[0].ReservedAmount != "1" || r.Recent[0].CommissionAsset != "ETH" {
		t.Fatal(r)
	}
	f.a.snapshot.Quotes = quotes
	f.a.mark(t, f.clock.Add(1), "100", false)
	fillCheck(t, s, "FILLS_RECONCILED")
	if r := filledReport(t, f, 1); r.Recent[0].ReservedAmount != "0.6" {
		t.Fatal(r)
	}
}

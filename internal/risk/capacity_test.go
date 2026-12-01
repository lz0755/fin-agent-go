package risk_test

import (
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/shopspring/decimal"
)

const at int64 = 1795168801000

func quote(symbol string) evidence.Quote {
	return evidence.Quote{Symbol: symbol, Venue: config.Replay.Venue(), Bid: "99.5", Ask: "100.5", BidQty: "1", AskQty: "1", SourceTime: at - 20, ReceivedAt: at}
}

func snapshot(cash, btc string) ledger.Snapshot {
	return ledger.Snapshot{Schema: "account/v1", Venue: config.Replay.Venue(), ObservedAt: at, OpenOrders: []ledger.Order{},
		Balances: []ledger.Balance{{Asset: "USDT", Free: cash, Locked: "0"}, {Asset: "BTC", Free: btc, Locked: "0"}, {Asset: "BNB", Free: "1000000", Locked: "0"}},
		Quotes:   []evidence.Quote{quote("BTCUSDT"), quote("ETHUSDT")}}
}

func terms(side, price, qty string) proposal.Payload {
	return proposal.Payload{Binding: proposal.Binding{Environment: config.Replay}, Symbol: "BTCUSDT", Side: side, OrderType: "LIMIT", TimeInForce: "GTC", LimitPrice: price, Quantity: qty}
}

func check(t *testing.T, p proposal.Payload, s ledger.Snapshot, holds []risk.Hold, want risk.Reason) risk.Decision {
	t.Helper()
	d, err := risk.ReplayCapacity(p, s, holds, at)
	if err != nil || d.Reason != want {
		t.Fatalf("want %s, decision=%+v err=%v", want, d, err)
	}
	return d
}

func TestCapacityExactBoundaries(t *testing.T) {
	s := snapshot("1001", "0")
	d := check(t, terms("BUY", "100", "1"), s, nil, risk.Allow)
	if d.RequiredCash.String() != "100.1" || !d.RequiredCash.Equal(d.SingleCeiling) || d.ManagedNAV.String() != "1001" {
		t.Fatal(d)
	}
	check(t, terms("BUY", "100", "1.000000000000000001"), s, nil, risk.SingleBuyLimit)
	check(t, terms("BUY", "102", "0.1"), s, nil, risk.Allow)
	check(t, terms("BUY", "102.000000000000000001", "0.1"), s, nil, risk.PriceDeviation)
	check(t, terms("BUY", "98", "0.1"), s, nil, risk.Allow)
	check(t, terms("BUY", "97.999999999999999999", "0.1"), s, nil, risk.PriceDeviation)
	s.Quotes[0].Bid, s.Quotes[0].Ask = "99.499999999999999999", "100.500000000000000001"
	check(t, terms("BUY", "100", "0.1"), s, nil, risk.WideSpread)
	s = snapshot("1001", "0")
	d = check(t, terms("BUY", "100.000000000000000001", "0.1"), s, nil, risk.Allow)
	if d.Fee.String() != "0.010000000000000001" || d.RequiredCash.String() != "10.0100000000000000011" {
		t.Fatal("fee was rounded down or gross lost precision", d)
	}
	// Buying below mid does not reduce the admission value of the incoming asset.
	s = snapshot("849", "1.51")
	d = check(t, terms("BUY", "98", "1.01"), s, nil, risk.SymbolExposureLimit)
	if d.Gross.String() != "98.98" || d.Projected.String() != "252" || d.SymbolCeiling.String() != "250" {
		t.Fatal(d)
	}
	s = snapshot("500", "5")
	check(t, terms("BUY", "100", "0.1"), s, nil, risk.SymbolExposureLimit)
	check(t, terms("SELL", "100", "5"), s, nil, risk.Allow)
	check(t, terms("SELL", "100", "5.000000000000000001"), s, nil, risk.InsufficientAsset)
}

func TestCapacityClockAndScope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*proposal.Payload, *ledger.Snapshot)
		want   error
	}{
		{"testnet terms", func(p *proposal.Payload, _ *ledger.Snapshot) { p.Environment = config.Testnet }, evidence.ErrScope},
		{"testnet observation", func(_ *proposal.Payload, s *ledger.Snapshot) { s.Venue = config.Testnet.Venue() }, evidence.ErrScope},
		{"bad price", func(p *proposal.Payload, _ *ledger.Snapshot) { p.LimitPrice = "1e2" }, proposal.ErrTerms},
		{"unmanaged symbol", func(p *proposal.Payload, _ *ledger.Snapshot) { p.Symbol = "BNBUSDT" }, proposal.ErrTerms},
		{"missing target quote", func(_ *proposal.Payload, s *ledger.Snapshot) { s.Quotes = s.Quotes[1:] }, evidence.ErrMissing},
		{"stale valuation quote", func(_ *proposal.Payload, s *ledger.Snapshot) { s.Quotes[1].SourceTime = at - 5001 }, evidence.ErrStale},
		{"future account", func(_ *proposal.Payload, s *ledger.Snapshot) { s.ObservedAt++ }, evidence.ErrInvalid},
		{"empty order snapshot", func(_ *proposal.Payload, s *ledger.Snapshot) { s.OpenOrders = nil }, evidence.ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := snapshot("1001", "0"), terms("BUY", "100", "0.1")
			tc.change(&p, &s)
			_, err := risk.ReplayCapacity(p, s, nil, at)
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
	s := snapshot("1001", "0")
	s.Quotes[1].SourceTime = at - 5000
	d := check(t, terms("BUY", "100", "0.1"), s, nil, risk.Allow)
	if d.QuoteAsOf != at-5000 {
		t.Fatal("oldest valuation input lost", d.QuoteAsOf)
	}
}

func buyHold() risk.Hold {
	return risk.Hold{State: "ACKNOWLEDGED", Symbol: "BTCUSDT", Side: "BUY", Asset: "USDT", Price: decimal.NewFromInt(100),
		OriginalQuantity: decimal.New(8, -1), Amount: decimal.New(8008, -2), Fee: decimal.New(8, -2), NominalExposure: decimal.NewFromInt(80),
		ExternalOrderID: 17, Reflected: true, ReflectedAt: at}
}

func partialBuy() ledger.Snapshot {
	s := snapshot("820", "1.3")
	s.Balances[0].Locked = "50"
	s.OpenOrders = []ledger.Order{{Symbol: "BTCUSDT", ID: 17, Side: "BUY", Type: "LIMIT", Status: "PARTIALLY_FILLED", Price: "100", Quantity: "0.8", Executed: "0.3"}}
	return s
}

func TestCapacityOutstandingEffects(t *testing.T) {
	p := terms("BUY", "100", "0.7")
	for _, tc := range []struct {
		name        string
		change      func(*risk.Hold, *ledger.Snapshot)
		want        risk.Reason
		cash, local string
	}{
		{"same observation", func(*risk.Hold, *ledger.Snapshot) {}, risk.Allow, "819.92", "0"},
		{"mapping only", func(h *risk.Hold, _ *ledger.Snapshot) { h.Reflected = false; h.ReflectedAt = 0 }, risk.SymbolExposureLimit, "739.92", "30"},
		{"old observation", func(h *risk.Hold, _ *ledger.Snapshot) { h.ReflectedAt-- }, risk.SymbolExposureLimit, "739.92", "30"},
		{"bare reflected flag", func(h *risk.Hold, _ *ledger.Snapshot) { h.ReflectedAt, h.ExternalOrderID = 0, 0 }, risk.ReconciliationRequired, "739.92", "80"},
		{"unknown submission", func(h *risk.Hold, _ *ledger.Snapshot) { h.Reflected = false; h.State = "SUBMISSION_UNKNOWN" }, risk.UnknownSubmission, "739.92", "30"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h := partialBuy(), buyHold()
			tc.change(&h, &s)
			d := check(t, p, s, []risk.Hold{h}, tc.want)
			if d.AvailableCash.String() != tc.cash || d.LocalBuys.String() != tc.local || d.OpenBuys.String() != "50" || d.Position.String() != "130" {
				t.Fatal(d)
			}
		})
	}
	for _, change := range []func(*risk.Hold, *ledger.Snapshot){
		func(_ *risk.Hold, s *ledger.Snapshot) { s.Balances[0].Locked = "49.99" },
		func(_ *risk.Hold, s *ledger.Snapshot) { s.OpenOrders = []ledger.Order{} },
		func(h *risk.Hold, _ *ledger.Snapshot) { h.ReflectedAt++ },
		func(h *risk.Hold, _ *ledger.Snapshot) { h.State = "READY" },
		func(_ *risk.Hold, s *ledger.Snapshot) { s.OpenOrders[0].Price = "99" },
	} {
		h, s := buyHold(), partialBuy()
		change(&h, &s)
		check(t, p, s, []risk.Hold{h}, risk.ReconciliationRequired)
	}
	h := buyHold()
	h.Amount = decimal.NewFromInt(1000)
	if _, err := risk.ReplayCapacity(p, partialBuy(), []risk.Hold{h}, at); !errors.Is(err, evidence.ErrCorrupt) {
		t.Fatal("inconsistent nominal and cash reserve", err)
	}
}

func TestMappedOpenOrderCountsOnceBeforeBalanceReflection(t *testing.T) {
	s, h := snapshot("820", "1"), buyHold()
	s.Balances[0].Locked = "80"
	s.OpenOrders = []ledger.Order{{Symbol: "BTCUSDT", ID: 17, Side: "BUY", Type: "LIMIT", Status: "NEW", Price: "100", Quantity: "0.8", Executed: "0"}}
	h.Reflected, h.ReflectedAt = false, 0
	d := check(t, terms("BUY", "100", "0.7"), s, []risk.Hold{h}, risk.Allow)
	if d.Projected.String() != "250" || d.OpenBuys.String() != "80" || !d.LocalBuys.IsZero() || d.HeldCash.String() != "80.08" {
		t.Fatal("one mapped acquisition at the exposure limit, full local cash hold pending reconciliation", d)
	}
}

func TestCapacityKeepsFeeOnlyHold(t *testing.T) {
	h := buyHold()
	h.Amount, h.NominalExposure = h.Fee, decimal.Zero
	h.Reflected, h.ReflectedAt = false, 0
	d := check(t, terms("BUY", "100", "0.1"), snapshot("900", "1"), []risk.Hold{h}, risk.Allow)
	if d.HeldCash.String() != "0.08" || !d.LocalBuys.IsZero() || d.AvailableCash.String() != "899.92" {
		t.Fatal(d)
	}
}

func TestCapacityUnknownSellAndLockedInventory(t *testing.T) {
	s := snapshot("800", "1.2")
	s.Balances[1].Locked = "0.8"
	s.OpenOrders = []ledger.Order{{Symbol: "BTCUSDT", ID: 9, Side: "SELL", Type: "LIMIT", Status: "NEW", Price: "100", Quantity: "0.8", Executed: "0"}}
	h := risk.Hold{State: "SUBMISSION_UNKNOWN", Symbol: "BTCUSDT", Side: "SELL", Asset: "BTC", Price: decimal.NewFromInt(100), OriginalQuantity: decimal.New(5, -1), Amount: decimal.New(5, -1)}
	d := check(t, terms("SELL", "100", "0.7"), s, []risk.Hold{h}, risk.Allow)
	if d.AvailableBase.String() != "0.7" || d.UnmappedOrders != 1 || d.UnknownIntents != 1 {
		t.Fatal(d)
	}
	check(t, terms("SELL", "100", "0.700000000000000001"), s, []risk.Hold{h}, risk.InsufficientAsset)
	check(t, terms("BUY", "100", "0.1"), s, []risk.Hold{h}, risk.UnknownSubmission)
	s.Balances[1].Locked = "0.79"
	check(t, terms("SELL", "100", "0.1"), s, []risk.Hold{h}, risk.ReconciliationRequired)
	s.Balances[1].Locked = "0.8"
	h.State, h.ExternalOrderID, h.ReflectedAt, h.Reflected = "ACKNOWLEDGED", 9, at, true
	h.OriginalQuantity, h.Amount = decimal.New(8, -1), decimal.New(8, -1)
	d = check(t, terms("SELL", "100", "1.2"), s, []risk.Hold{h}, risk.Allow)
	if !d.HeldBase.IsZero() {
		t.Fatal("broker-locked sell deducted twice", d)
	}
}

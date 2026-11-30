package proposal_test

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

const issued int64 = 1795168801000

func binding() proposal.Binding {
	return proposal.Binding{OwnerID: "owner", AccountID: "demo", Epoch: 7, Environment: config.Replay}
}

func market() proposal.RuleSnapshot {
	return proposal.RuleSnapshot{Venue: config.Replay.Venue(), Market: broker.Market{
		Symbol: "BTCUSDT", Status: "TRADING", Base: "BTC", Quote: "USDT", Spot: true, OrderTypes: []string{"LIMIT"},
		Filters: []broker.Filter{
			{Type: "PRICE_FILTER", MinPrice: "0.125", MaxPrice: "1000", Tick: "0.125"},
			{Type: "LOT_SIZE", MinQty: "0.025", MaxQty: "100", Step: "0.025"},
			{Type: "MIN_NOTIONAL", MinNotional: "5"},
		},
	}}
}

func draft() proposal.Draft {
	return proposal.Draft{Symbol: "BTCUSDT", Side: "BUY", LimitPrice: "10.125", Quantity: "1.125"}
}

func initial(t *testing.T) proposal.Version {
	t.Helper()
	v, err := proposal.New("manual-1", binding(), issued, draft(), market())
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestNormalizeLimitTerms(t *testing.T) {
	for _, tc := range []struct {
		name, side, price, quantity, amount string
		wantPrice, wantQuantity, wantGross  string
	}{
		{"buy down", "BUY", "10.124999", "1.12999", "", "10", "1.125", "11.25"},
		{"sell up", "SELL", "10.124999", "1.12999", "", "10.125", "1.125", "11.390625"},
		{"sell exact", "SELL", "10.125000000", "1.1250", "", "10.125", "1.125", "11.390625"},
		{"quote just below lot", "BUY", "10.125", "", "10.124999999999999999", "10.125", "0.975", "9.871875"},
		{"quote on lot", "BUY", "10.125", "", "10.125", "10.125", "1", "10.125"},
		{"quote at sell limit", "SELL", "10.126", "", "10.249999999999999999", "10.25", "0.975", "9.99375"},
		{"min notional inclusive", "BUY", "10", "0.5", "", "10", "0.5", "5"},
		{"max price and min lot", "BUY", "1000", "0.025", "", "1000", "0.025", "25"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := proposal.Draft{Symbol: "BTCUSDT", Side: tc.side, LimitPrice: tc.price, Quantity: tc.quantity, QuoteAmount: tc.amount}
			v, err := proposal.New("p", binding(), issued, d, market())
			if err != nil {
				t.Fatal(err)
			}
			gross, err := v.Payload.GrossNotional()
			if err != nil || v.Payload.LimitPrice != tc.wantPrice || v.Payload.Quantity != tc.wantQuantity || gross != tc.wantGross {
				t.Fatal(v.Payload, gross, err)
			}
		})
	}
	v := initial(t)
	d := draft()
	d.LimitPrice, d.Quantity = "10.125000", "1.125000"
	equivalent, err := proposal.New("manual-1", binding(), issued, d, market())
	if err != nil || equivalent != v {
		t.Fatal("equivalent decimal inputs changed the version", equivalent, err)
	}
	// Preserve the last supported decimal place in both quantity and product.
	s := market()
	s.Market.Filters[1] = broker.Filter{Type: "LOT_SIZE", MinQty: "0.000000000000000001", MaxQty: "100", Step: "0.000000000000000001"}
	d.Quantity = "1.125000000000000001"
	fine, err := proposal.New("manual-1", binding(), issued, d, s)
	if err != nil {
		t.Fatal(err)
	}
	gross, err := fine.Payload.GrossNotional()
	if err != nil || fine.PayloadHash == v.PayloadHash || fine.Payload.Quantity != d.Quantity || gross != "11.390625000000000010125" {
		t.Fatal(fine, gross, err)
	}
}

func TestRejectInvalidDraft(t *testing.T) {
	for name, change := range map[string]func(*proposal.Draft){
		"no amount":                 func(d *proposal.Draft) { d.Quantity = "" },
		"two amounts":               func(d *proposal.Draft) { d.QuoteAmount = "15" },
		"negative amount":           func(d *proposal.Draft) { d.QuoteAmount, d.Quantity = "-15", "" },
		"exponent":                  func(d *proposal.Draft) { d.LimitPrice = "1e2" },
		"zero":                      func(d *proposal.Draft) { d.Quantity = "0" },
		"too many decimals":         func(d *proposal.Draft) { d.Quantity = "1.0000000000000000001" },
		"trailing whitespace":       func(d *proposal.Draft) { d.Quantity = "1 " },
		"zero after rounding":       func(d *proposal.Draft) { d.Quantity = "0.001" },
		"zero price after rounding": func(d *proposal.Draft) { d.LimitPrice = "0.001" },
		"too small for one lot":     func(d *proposal.Draft) { d.Quantity, d.QuoteAmount = "", "0.001" },
		"above max price":           func(d *proposal.Draft) { d.LimitPrice = "1001" },
		"above max qty":             func(d *proposal.Draft) { d.Quantity = "101" },
		"below min notional":        func(d *proposal.Draft) { d.Quantity = "0.025" },
		"wrong side":                func(d *proposal.Draft) { d.Side = "SHORT" },
		"unsupported market":        func(d *proposal.Draft) { d.Symbol = "BNBUSDT" },
	} {
		t.Run(name, func(t *testing.T) {
			d := draft()
			change(&d)
			if v, err := proposal.New("p", binding(), issued, d, market()); err == nil || v != (proposal.Version{}) {
				t.Fatal(v, err)
			}
		})
	}
	for _, id := range []string{"", "p x", strings.Repeat("x", 65)} {
		if _, err := proposal.New(id, binding(), issued, draft(), market()); err == nil {
			t.Fatal("bad proposal ID accepted", id)
		}
	}
	for _, at := range []int64{0, -1, 253402300799999, math.MaxInt64} {
		if _, err := proposal.New("p", binding(), at, draft(), market()); !errors.Is(err, proposal.ErrTime) {
			t.Fatal("invalid horizon", at, err)
		}
	}
	// A sell round-up can overflow the transport's 20-digit integer part.
	s, d := market(), draft()
	s.Market.Filters[0] = broker.Filter{Type: "PRICE_FILTER", MinPrice: "0", MaxPrice: "0", Tick: "10"}
	d.Side, d.LimitPrice = "SELL", "99999999999999999999"
	if _, err := proposal.New("p", binding(), issued, d, s); !errors.Is(err, proposal.ErrTerms) {
		t.Fatal("unrepresentable terms", err)
	}
}

func TestServerBindingAndMarket(t *testing.T) {
	for _, change := range []func(*proposal.Binding){
		func(b *proposal.Binding) { b.OwnerID = "" },
		func(b *proposal.Binding) { b.AccountID = "other/account" },
		func(b *proposal.Binding) { b.Epoch = 0 },
		func(b *proposal.Binding) { b.Environment = "live" },
	} {
		b := binding()
		change(&b)
		if _, err := proposal.New("p", b, issued, draft(), market()); !errors.Is(err, evidence.ErrInvalid) {
			t.Fatal(b, err)
		}
	}
	// Use only in-memory metadata for both supported environment bindings.
	for _, mode := range []config.Mode{config.Replay, config.Testnet} {
		s, d, b := market(), draft(), binding()
		b.Environment, s.Venue = mode, mode.Venue()
		d.Symbol, s.Market.Symbol, s.Market.Base = "ETHUSDT", "ETHUSDT", "ETH"
		v, err := proposal.New("p", b, issued, d, s)
		if err != nil || v.Payload.Symbol != "ETHUSDT" || v.Payload.Environment != mode {
			t.Fatal(v, err)
		}
		if err := v.CheckReview(v.Reference(), b, issued, s); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStaticFiltersAndDrift(t *testing.T) {
	v := initial(t)
	for _, tc := range []struct {
		name   string
		change func(*proposal.RuleSnapshot)
		want   error
	}{
		{"halted", func(s *proposal.RuleSnapshot) { s.Market.Status = "BREAK" }, proposal.ErrRules},
		{"spot disabled", func(s *proposal.RuleSnapshot) { s.Market.Spot = false }, proposal.ErrRules},
		{"limit unavailable", func(s *proposal.RuleSnapshot) { s.Market.OrderTypes = []string{"MARKET"} }, proposal.ErrRules},
		{"wrong quote", func(s *proposal.RuleSnapshot) { s.Market.Quote = "BUSD" }, proposal.ErrRules},
		{"wrong venue", func(s *proposal.RuleSnapshot) { s.Venue = config.Testnet.Venue() }, evidence.ErrScope},
		{"wrong market", func(s *proposal.RuleSnapshot) { s.Market.Symbol = "ETHUSDT" }, evidence.ErrScope},
		{"missing lot size", func(s *proposal.RuleSnapshot) { s.Market.Filters = append(s.Market.Filters[:1], s.Market.Filters[2]) }, proposal.ErrRules},
		{"missing notional", func(s *proposal.RuleSnapshot) { s.Market.Filters = s.Market.Filters[:2] }, proposal.ErrRules},
		{"duplicate price", func(s *proposal.RuleSnapshot) { s.Market.Filters = append(s.Market.Filters, s.Market.Filters[0]) }, proposal.ErrRules},
		{"missing bounds", func(s *proposal.RuleSnapshot) { s.Market.Filters[0].MinPrice = "" }, proposal.ErrRules},
		{"invalid lot interval", func(s *proposal.RuleSnapshot) { s.Market.Filters[1].MaxQty = "0.01" }, proposal.ErrRules},
		{"zero tick", func(s *proposal.RuleSnapshot) { s.Market.Filters[0].Tick = "0" }, proposal.ErrRules},
		{"missing NOTIONAL max", func(s *proposal.RuleSnapshot) { s.Market.Filters[2].Type = "NOTIONAL" }, proposal.ErrRules},
		{"conflicting notional", func(s *proposal.RuleSnapshot) {
			s.Market.Filters = append(s.Market.Filters, broker.Filter{Type: "NOTIONAL", MinNotional: "1", MaxNotional: "4"})
		}, proposal.ErrRules},
		{"changed tick", func(s *proposal.RuleSnapshot) { s.Market.Filters[0].Tick = "0.25" }, proposal.ErrTerms},
		{"changed step", func(s *proposal.RuleSnapshot) { s.Market.Filters[1].Step = "0.1" }, proposal.ErrTerms},
		{"higher price floor", func(s *proposal.RuleSnapshot) { s.Market.Filters[0].MinPrice = "11" }, proposal.ErrTerms},
		{"higher notional floor", func(s *proposal.RuleSnapshot) {
			s.Market.Filters = append(s.Market.Filters, broker.Filter{Type: "NOTIONAL", MinNotional: "12", MaxNotional: "20"})
		}, proposal.ErrTerms},
		{"lower notional ceiling", func(s *proposal.RuleSnapshot) {
			s.Market.Filters = append(s.Market.Filters, broker.Filter{Type: "NOTIONAL", MinNotional: "5", MaxNotional: "11"})
		}, proposal.ErrTerms},
		{"compatible rule change", func(s *proposal.RuleSnapshot) { s.Market.Filters[0].Tick = "0.025" }, nil},
		{"disabled price bounds", func(s *proposal.RuleSnapshot) { s.Market.Filters[0].MinPrice, s.Market.Filters[0].MaxPrice = "0", "0" }, nil},
		{"inclusive notional range", func(s *proposal.RuleSnapshot) {
			s.Market.Filters = append(s.Market.Filters, broker.Filter{Type: "NOTIONAL", MinNotional: "11.390625", MaxNotional: "11.390625"})
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := market()
			tc.change(&s)
			if err := v.CheckReview(v.Reference(), binding(), issued, s); !errors.Is(err, tc.want) {
				t.Fatal(err, "want", tc.want)
			}
		})
	}
}

func TestReviewSelectionAndRevision(t *testing.T) {
	v := initial(t)
	ref := v.Reference()
	if v.Payload.ExpiresAt != issued+120000 {
		t.Fatal("expiry", v.Payload.ExpiresAt)
	}
	for _, tt := range []struct {
		at   int64
		want error
	}{
		{issued - 1, proposal.ErrTime}, {issued, nil}, {issued + 119999, nil},
		{issued + 120000, proposal.ErrExpired}, {issued + 120001, proposal.ErrExpired},
	} {
		if err := v.CheckReview(ref, binding(), tt.at, market()); !errors.Is(err, tt.want) {
			t.Fatal(tt.at, err)
		}
	}
	for name, change := range map[string]func(*proposal.Binding){
		"owner":       func(b *proposal.Binding) { b.OwnerID = "different" },
		"account":     func(b *proposal.Binding) { b.AccountID = "different" },
		"epoch":       func(b *proposal.Binding) { b.Epoch++ },
		"environment": func(b *proposal.Binding) { b.Environment = config.Testnet },
	} {
		t.Run(name, func(t *testing.T) {
			b := binding()
			change(&b)
			if err := v.CheckReview(ref, b, issued, market()); !errors.Is(err, evidence.ErrScope) {
				t.Fatal(err)
			}
			if _, err := v.ReviseAmount(ref, b, issued, "20", market()); !errors.Is(err, evidence.ErrScope) {
				t.Fatal(err)
			}
		})
	}
	for name, change := range map[string]func(*proposal.Reference){
		"id":      func(r *proposal.Reference) { r.ProposalID = "other" },
		"version": func(r *proposal.Reference) { r.Version++ },
		"hash":    func(r *proposal.Reference) { r.PayloadHash = strings.Repeat("0", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			stale := ref
			change(&stale)
			if err := v.CheckReview(stale, binding(), issued, market()); !errors.Is(err, proposal.ErrReference) {
				t.Fatal(err)
			}
		})
	}
	// A revision can use the same price and quantity. The displayed selection must still change.
	next, err := v.ReviseAmount(ref, binding(), issued, "11.390625", market())
	if err != nil || next.Payload.Version != 2 || next.Payload.Quantity != v.Payload.Quantity ||
		next.PayloadHash == ref.PayloadHash || ref != v.Reference() {
		t.Fatal(next, err)
	}
	if err := next.CheckReview(ref, binding(), issued, market()); !errors.Is(err, proposal.ErrReference) {
		t.Fatal("old reference against new head", err)
	}
	if _, err := next.ReviseAmount(ref, binding(), issued, "20", market()); !errors.Is(err, proposal.ErrReference) {
		t.Fatal(err)
	}
	if _, err := v.ReviseAmount(ref, binding(), issued+120000, "20", market()); !errors.Is(err, proposal.ErrExpired) {
		t.Fatal(err)
	}
	s := market()
	s.Market.Filters[0].Tick = "0.25"
	if _, err := v.ReviseAmount(ref, binding(), issued+1, "20", s); !errors.Is(err, proposal.ErrTerms) {
		t.Fatal("amount revision changed the price", err)
	}
	s = market()
	s.Market.Filters[1].Step = "0.1"
	next, err = v.ReviseAmount(ref, binding(), issued+119999, "12", s)
	if err != nil || next.Payload.Quantity != "1.1" || next.Payload.ExpiresAt != issued+239999 {
		t.Fatal("new amount uses new lot rule", next, err)
	}
}

func rehash(t *testing.T, v *proposal.Version) {
	t.Helper()
	b, err := json.Marshal(v.Payload)
	if err != nil {
		t.Fatal(err)
	}
	v.PayloadHash = fmt.Sprintf("%x", sha256.Sum256(b))
}

func TestStoredPayloadIntegrity(t *testing.T) {
	v := initial(t)
	for name, change := range map[string]func(*proposal.Payload){
		"schema":        func(p *proposal.Payload) { p.Schema += "2" },
		"id":            func(p *proposal.Payload) { p.ProposalID += "2" },
		"version":       func(p *proposal.Payload) { p.Version++ },
		"owner":         func(p *proposal.Payload) { p.OwnerID += "2" },
		"account":       func(p *proposal.Payload) { p.AccountID += "2" },
		"epoch":         func(p *proposal.Payload) { p.Epoch++ },
		"environment":   func(p *proposal.Payload) { p.Environment = config.Testnet },
		"symbol":        func(p *proposal.Payload) { p.Symbol = "ETHUSDT" },
		"side":          func(p *proposal.Payload) { p.Side = "SELL" },
		"type":          func(p *proposal.Payload) { p.OrderType = "MARKET" },
		"time in force": func(p *proposal.Payload) { p.TimeInForce = "IOC" },
		"price":         func(p *proposal.Payload) { p.LimitPrice = "10.25" },
		"quantity":      func(p *proposal.Payload) { p.Quantity = "1.25" },
		"issued":        func(p *proposal.Payload) { p.IssuedAt-- },
		"expiry":        func(p *proposal.Payload) { p.ExpiresAt++ },
	} {
		t.Run(name, func(t *testing.T) {
			damaged := v
			change(&damaged.Payload)
			if err := damaged.CheckReview(damaged.Reference(), damaged.Payload.Binding, issued, market()); !errors.Is(err, proposal.ErrIntegrity) {
				t.Fatal("changed payload accepted with old digest", err)
			}
		})
	}
	for _, change := range []func(*proposal.Payload){
		func(p *proposal.Payload) { p.LimitPrice += "0" },
		func(p *proposal.Payload) { p.Quantity = "1e0" },
		func(p *proposal.Payload) { p.ExpiresAt++ },
		func(p *proposal.Payload) { p.OrderType = "MARKET" },
	} {
		invalid := v
		change(&invalid.Payload)
		rehash(t, &invalid)
		if err := invalid.CheckReview(invalid.Reference(), binding(), issued, market()); !errors.Is(err, proposal.ErrIntegrity) {
			t.Fatal(invalid, err)
		}
	}
	damaged := v
	damaged.PayloadHash = "bad"
	if err := damaged.CheckReview(damaged.Reference(), binding(), issued, market()); !errors.Is(err, proposal.ErrIntegrity) {
		t.Fatal(err)
	}
	last := v
	last.Payload.Version = math.MaxInt64
	rehash(t, &last)
	if _, err := last.ReviseAmount(last.Reference(), binding(), issued, "20", market()); !errors.Is(err, proposal.ErrReference) {
		t.Fatal("version overflow", err)
	}
}

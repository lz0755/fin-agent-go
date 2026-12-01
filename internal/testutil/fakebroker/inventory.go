package fakebroker

import (
	"context"
	"sort"
	"strings"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

// SetOpeningBalances records independent starting funds before the first fixture receipt.
// It is unavailable on the client protocol and cannot overwrite a trading history.
func (b *Book) SetOpeningBalances(ctx context.Context, balances []ledger.Balance) error {
	if _, _, err := openingFunds(balances); err != nil {
		return err
	}
	return b.change(ctx, func(s *state) error {
		if s.SubmitReceipts != 0 || s.OpenedBy != nil {
			return evidence.ErrConflict
		}
		s.OpeningBalances = append([]ledger.Balance{}, balances...)
		return nil
	})
}

func openingFunds(balances []ledger.Balance) (map[string]decimal.Decimal, map[string]decimal.Decimal, error) {
	free, locked := map[string]decimal.Decimal{}, map[string]decimal.Decimal{}
	for _, b := range balances {
		if _, dup := free[b.Asset]; dup || b.Asset == "" {
			return nil, nil, evidence.ErrInvalid
		}
		f, e1 := evidence.ParseAmount(b.Free, true)
		l, e2 := evidence.ParseAmount(b.Locked, true)
		if e1 != nil || e2 != nil {
			return nil, nil, evidence.ErrInvalid
		}
		free[b.Asset], locked[b.Asset] = f, l
	}
	if _, ok := free["USDT"]; !ok {
		return nil, nil, evidence.ErrMissing
	}
	return free, locked, nil
}

func (b *Book) inventory(ctx context.Context) (broker.ReplayInventory, error) {
	result := broker.ReplayInventory{Scope: b.scope, OpenOrders: []broker.ExternalOrder{}, Fills: []broker.Fill{}}
	s, err := b.load(ctx, nil)
	if err != nil {
		return result, err
	}
	result.OpenedBy, result.RetiredBy = s.OpenedBy, s.RetiredBy
	free, locked, err := openingFunds(s.OpeningBalances)
	if err != nil {
		return result, err
	}
	// Apply immutable trade events only once. Redeliveries are stored separately.
	for _, event := range s.Events {
		f := event.Fill
		if f == nil {
			continue
		}
		q, e1 := evidence.ParseAmount(f.Quantity, false)
		price, e2 := evidence.ParseAmount(f.Price, false)
		fee, e3 := evidence.ParseAmount(f.Commission, true)
		if e1 != nil || e2 != nil || e3 != nil {
			return result, evidence.ErrCorrupt
		}
		if event.Order.Side == "SELL" {
			q = q.Neg()
		}
		base := strings.TrimSuffix(f.Symbol, "USDT")
		free[base] = free[base].Add(q)
		free["USDT"] = free["USDT"].Sub(q.Mul(price))
		free[f.CommissionAsset] = free[f.CommissionAsset].Sub(fee)
		result.Fills = append(result.Fills, *f)
	}
	for _, entry := range s.Orders {
		o := entry.Order
		if !live(o) {
			result.ClosedOrders = append(result.ClosedOrders, o)
			continue
		}
		q, e1 := evidence.ParseAmount(o.Quantity, false)
		done, e2 := evidence.ParseAmount(o.Executed, true)
		price, e3 := evidence.ParseAmount(o.Price, false)
		if e1 != nil || e2 != nil || e3 != nil {
			return result, evidence.ErrCorrupt
		}
		amount, asset := q.Sub(done), strings.TrimSuffix(o.Symbol, "USDT")
		if o.Side == "BUY" {
			asset, amount = "USDT", amount.Mul(price)
		}
		free[asset], locked[asset] = free[asset].Sub(amount), locked[asset].Add(amount)
		result.OpenOrders = append(result.OpenOrders, o)
	}
	for asset, amount := range free {
		if amount.IsNegative() {
			return result, evidence.ErrConflict
		}
		result.Balances = append(result.Balances, ledger.Balance{Asset: asset, Free: amount.String(), Locked: locked[asset].String()})
	}
	sort.Slice(result.Balances, func(i, j int) bool { return result.Balances[i].Asset < result.Balances[j].Asset })
	return result, nil
}

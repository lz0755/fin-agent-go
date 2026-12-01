package risk

import (
	"strings"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

type externalKey struct {
	symbol string
	id     int64
}

type observedOrder struct {
	side                       string
	price, original, remaining decimal.Decimal
}

// remainingQuantity checks the stored reserve against its immutable terms before using it.
// Derived USDT notionals can contain more fraction digits than a wire quantity or price.
func (h Hold) remainingQuantity() (decimal.Decimal, error) {
	if !evidence.Symbol(h.Symbol) || !h.Price.IsPositive() || !h.OriginalQuantity.IsPositive() || !h.Amount.IsPositive() || h.Fee.IsNegative() || h.ExternalOrderID < 0 || h.ReflectedAt < 0 {
		return decimal.Zero, evidence.ErrCorrupt
	}
	switch h.Side {
	case "BUY":
		if h.Asset != "USDT" || h.NominalExposure.IsNegative() || !h.Amount.Equal(h.NominalExposure.Add(h.Fee)) {
			return decimal.Zero, evidence.ErrCorrupt
		}
		units, remainder := h.NominalExposure.QuoRem(h.Price, 18)
		if !remainder.IsZero() || units.GreaterThan(h.OriginalQuantity) {
			return decimal.Zero, evidence.ErrCorrupt
		}
		return units, nil
	case "SELL":
		if h.Asset != strings.TrimSuffix(h.Symbol, "USDT") || !h.NominalExposure.IsZero() || h.Amount.GreaterThan(h.OriginalQuantity) {
			return decimal.Zero, evidence.ErrCorrupt
		}
		return h.Amount, nil
	default:
		return decimal.Zero, evidence.ErrCorrupt
	}
}

func (d *Decision) countOutstanding(s ledger.Snapshot, holds []Hold, symbol string, locked map[string]decimal.Decimal) (bool, error) {
	open := make(map[externalKey]observedOrder, len(s.OpenOrders))
	requiredLocked := make(map[string]decimal.Decimal)
	consistent := true
	for _, o := range s.OpenOrders {
		if o.Type != "LIMIT" || !evidence.Symbol(o.Symbol) {
			consistent = false
			continue
		}
		// Snapshot.Value has validated order IDs, decimal syntax, side and executed quantity.
		price, _ := decimal.NewFromString(o.Price)
		orig, _ := decimal.NewFromString(o.Quantity)
		done, _ := decimal.NewFromString(o.Executed)
		remaining := orig.Sub(done)
		open[externalKey{o.Symbol, o.ID}] = observedOrder{o.Side, price, orig, remaining}
		asset, needed := strings.TrimSuffix(o.Symbol, "USDT"), remaining
		if o.Side == "BUY" {
			asset, needed = "USDT", price.Mul(remaining)
			if o.Symbol == symbol {
				d.OpenBuys = d.OpenBuys.Add(remaining.Mul(decimal.Max(price, d.Mid)))
			}
		}
		requiredLocked[asset] = requiredLocked[asset].Add(needed)
	}
	for asset, needed := range requiredLocked {
		if needed.GreaterThan(locked[asset]) {
			consistent = false
		}
	}
	verifiedLocks := consistent
	known := make(map[externalKey]bool)
	for _, h := range holds {
		units, err := h.remainingQuantity()
		if err != nil {
			return false, err
		}
		if h.State == "SUBMISSION_UNKNOWN" {
			d.UnknownIntents++
		}
		key := externalKey{h.Symbol, h.ExternalOrderID}
		o, found := open[key]
		matched := found && !known[key] && o.side == h.Side && o.price.Equal(h.Price) && o.original.Equal(h.OriginalQuantity)
		if found {
			if !matched || h.State == "READY" || h.State == "ABORTED" || h.State == "REJECTED" {
				consistent = false
			}
			known[key] = true
		}
		currentProof := h.Reflected && h.ReflectedAt == s.ObservedAt
		reflected := currentProof && verifiedLocks && matched && h.State == "ACKNOWLEDGED" && !o.remaining.GreaterThan(units)
		if h.ReflectedAt > s.ObservedAt || (currentProof && !reflected) {
			consistent = false
		}
		if reflected {
			// Free already excludes the broker lock. Keep the outstanding buy fee until separately reconciled.
			if h.Side == "BUY" {
				d.HeldCash = d.HeldCash.Add(h.Fee)
			}
			continue
		}
		if h.Side == "BUY" {
			d.HeldCash = d.HeldCash.Add(h.Amount)
			if h.Symbol == symbol {
				// An exact order match represents one possible acquisition. Keep the
				// larger quantity estimate until fills are reconciled. Free cash still
				// bears the full local charge without a current reflection proof.
				additional := units
				if matched {
					additional = decimal.Max(decimal.Zero, units.Sub(o.remaining))
				}
				d.LocalBuys = d.LocalBuys.Add(additional.Mul(decimal.Max(h.Price, d.Mid)))
			}
		} else if h.Symbol == symbol {
			d.HeldBase = d.HeldBase.Add(units)
		}
	}
	d.UnmappedOrders = len(s.OpenOrders) - len(known)
	return consistent, nil
}

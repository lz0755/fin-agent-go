package proposal

import (
	"fmt"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/shopspring/decimal"
)

// RuleSnapshot contains the venue's static LIMIT filters used for this preview.
type RuleSnapshot struct {
	Venue  string        `json:"venue"`
	Market broker.Market `json:"market"`
}

type grid struct {
	min, max, step decimal.Decimal
}

type rules struct {
	price, quantity          grid
	minNotional, maxNotional decimal.Decimal
}

func parseGrid(minText, maxText, stepText string, allowDisabledBounds bool) (grid, error) {
	min, err1 := evidence.ParseAmount(minText, allowDisabledBounds)
	max, err2 := evidence.ParseAmount(maxText, allowDisabledBounds)
	step, err3 := evidence.ParseAmount(stepText, false)
	if err1 != nil || err2 != nil || err3 != nil || (max.IsPositive() && min.GreaterThan(max)) {
		return grid{}, ErrRules
	}
	return grid{min, max, step}, nil
}

func (s RuleSnapshot) forSymbol(mode config.Mode, symbol string) (rules, error) {
	var r rules
	if mode.Venue() == "" || s.Venue != mode.Venue() || s.Market.Symbol != symbol {
		return r, evidence.ErrScope
	}
	if !s.Market.SupportsSpotLimit() {
		return r, ErrRules
	}
	seen := map[string]bool{}
	for _, f := range s.Market.Filters {
		var err error
		switch f.Type {
		case "PRICE_FILTER":
			r.price, err = parseGrid(f.MinPrice, f.MaxPrice, f.Tick, true)
		case "LOT_SIZE":
			r.quantity, err = parseGrid(f.MinQty, f.MaxQty, f.Step, false)
		case "MIN_NOTIONAL", "NOTIONAL":
			var min decimal.Decimal
			min, err = evidence.ParseAmount(f.MinNotional, false)
			if err == nil {
				r.minNotional = decimal.Max(r.minNotional, min)
				if f.Type == "NOTIONAL" {
					r.maxNotional, err = evidence.ParseAmount(f.MaxNotional, false)
				}
			}
		default:
			// Dynamic market, account and open-order limits belong to final risk review.
			continue
		}
		if err != nil || seen[f.Type] {
			return rules{}, fmt.Errorf("%w: %s", ErrRules, f.Type)
		}
		seen[f.Type] = true
	}
	if !seen["PRICE_FILTER"] || !seen["LOT_SIZE"] || !r.minNotional.IsPositive() ||
		(r.maxNotional.IsPositive() && r.minNotional.GreaterThan(r.maxNotional)) {
		return rules{}, ErrRules
	}
	return r, nil
}

// Use a zero-precision quotient and its exact remainder. Decimal.Div rounds near lot boundaries.
func snap(n, step decimal.Decimal, up bool) decimal.Decimal {
	lots, remainder := n.QuoRem(step, 0)
	if up && !remainder.IsZero() {
		lots = lots.Add(decimal.NewFromInt(1))
	}
	return lots.Mul(step)
}

func (g grid) contains(n decimal.Decimal) bool {
	return n.IsPositive() && !n.LessThan(g.min) && (!g.max.IsPositive() || !n.GreaterThan(g.max)) &&
		n.Mod(g.step).IsZero()
}

func (r rules) check(price, quantity decimal.Decimal) error {
	if !r.price.contains(price) {
		return fmt.Errorf("%w: PRICE_FILTER", ErrTerms)
	}
	if !r.quantity.contains(quantity) {
		return fmt.Errorf("%w: LOT_SIZE", ErrTerms)
	}
	gross := price.Mul(quantity)
	if gross.LessThan(r.minNotional) || (r.maxNotional.IsPositive() && gross.GreaterThan(r.maxNotional)) {
		return fmt.Errorf("%w: notional", ErrTerms)
	}
	return nil
}

func (r rules) normalize(d Draft) (price, quantity decimal.Decimal, err error) {
	p, err := evidence.ParseAmount(d.LimitPrice, false)
	if err != nil || (d.Side != "BUY" && d.Side != "SELL") || (d.Quantity == "") == (d.QuoteAmount == "") {
		return price, quantity, ErrTerms
	}
	price = snap(p, r.price.step, d.Side == "SELL")
	if !r.price.contains(price) {
		return price, quantity, fmt.Errorf("%w: PRICE_FILTER", ErrTerms)
	}
	if d.Quantity != "" {
		q, err := evidence.ParseAmount(d.Quantity, false)
		if err != nil {
			return price, quantity, ErrTerms
		}
		quantity = snap(q, r.quantity.step, false)
	} else {
		amount, err := evidence.ParseAmount(d.QuoteAmount, false)
		if err != nil {
			return price, quantity, ErrTerms
		}
		lots, _ := amount.QuoRem(price.Mul(r.quantity.step), 0)
		quantity = lots.Mul(r.quantity.step)
	}
	return price, quantity, r.check(price, quantity)
}

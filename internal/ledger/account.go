// Package ledger values only the server's managed spot portfolio.
package ledger

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/shopspring/decimal"
)

type Balance struct {
	Asset  string `json:"asset"`
	Free   string `json:"free"`
	Locked string `json:"locked"`
}
type Order struct {
	Symbol   string `json:"symbol"`
	ID       int64  `json:"order_id"`
	Side     string `json:"side"`
	Type     string `json:"type"`
	Status   string `json:"status"`
	Price    string `json:"price"`
	Quantity string `json:"orig_qty"`
	Executed string `json:"executed_qty"`
}
type Snapshot struct {
	Schema     string           `json:"schema_version"`
	Venue      string           `json:"venue"`
	ObservedAt int64            `json:"observed_at"`
	Balances   []Balance        `json:"balances"`
	OpenOrders []Order          `json:"open_orders"`
	Quotes     []evidence.Quote `json:"quotes"`
}
type Position struct {
	Balance
	Value string `json:"value_usdt"`
}
type View struct {
	Managed []Position `json:"managed"`
	Outside []Balance  `json:"outside_scope"`
	NAV     string     `json:"managed_nav"`
}

var assetPattern = regexp.MustCompile(`^[A-Z0-9]{1,32}$`)

func ValidAsset(asset string) bool { return assetPattern.MatchString(asset) }

func (s Snapshot) Value(mode config.Mode, asOf int64) (View, error) {
	v := View{Managed: []Position{}, Outside: []Balance{}}
	if mode.Venue() == "" || s.Venue != mode.Venue() {
		return v, evidence.ErrScope
	}
	if s.Schema != "account/v1" || !evidence.ValidTime(s.ObservedAt) || !evidence.ValidTime(asOf) || s.ObservedAt > asOf || len(s.Balances) == 0 || s.OpenOrders == nil {
		return v, evidence.ErrInvalid
	}
	if asOf-s.ObservedAt > evidence.FreshMillis {
		return v, evidence.ErrStale
	}
	prices := map[string]decimal.Decimal{}
	for _, q := range s.Quotes {
		mid, err := q.Mid(mode, asOf)
		if err != nil {
			return v, err
		}
		if q.ReceivedAt > s.ObservedAt {
			return v, evidence.ErrInvalid
		}
		asset := strings.TrimSuffix(q.Symbol, "USDT")
		if _, ok := prices[asset]; ok {
			return v, evidence.ErrInvalid
		}
		prices[asset] = mid
	}
	seen := map[string]bool{}
	nav := decimal.Zero
	for _, b := range s.Balances {
		if !ValidAsset(b.Asset) || seen[b.Asset] {
			return v, evidence.ErrInvalid
		}
		seen[b.Asset] = true
		free, e1 := evidence.ParseAmount(b.Free, true)
		locked, e2 := evidence.ParseAmount(b.Locked, true)
		if e1 != nil || e2 != nil {
			return v, evidence.ErrInvalid
		}
		total := free.Add(locked)
		switch b.Asset {
		case "USDT":
		case "BTC", "ETH":
			price, ok := prices[b.Asset]
			if !ok && !total.IsZero() {
				return v, evidence.ErrInvalid
			}
			total = total.Mul(price)
		default:
			v.Outside = append(v.Outside, b)
			continue
		}
		v.Managed = append(v.Managed, Position{Balance: b, Value: total.String()})
		nav = nav.Add(total)
	}
	if !seen["USDT"] {
		return v, evidence.ErrInvalid
	}
	type key struct {
		symbol string
		id     int64
	}
	orders := map[key]bool{}
	for _, o := range s.OpenOrders {
		k := key{o.Symbol, o.ID}
		if o.ID < 1 || !assetPattern.MatchString(o.Symbol) || orders[k] || (o.Side != "BUY" && o.Side != "SELL") || o.Type == "" || (o.Status != "NEW" && o.Status != "PARTIALLY_FILLED" && o.Status != "PENDING_NEW" && o.Status != "PENDING_CANCEL") {
			return v, evidence.ErrInvalid
		}
		orders[k] = true
		_, e1 := evidence.ParseAmount(o.Price, o.Type != "LIMIT")
		qty, e2 := evidence.ParseAmount(o.Quantity, false)
		done, e3 := evidence.ParseAmount(o.Executed, true)
		if e1 != nil || e2 != nil || e3 != nil || done.GreaterThan(qty) {
			return v, evidence.ErrInvalid
		}
	}
	v.NAV = nav.String()
	return v, nil
}

// BusinessHash ignores collection time, quote movements, formatting and array order.
func (s Snapshot) BusinessHash() string {
	b := append([]Balance{}, s.Balances...)
	o := append([]Order{}, s.OpenOrders...)
	canon := func(n string) string { d, _ := decimal.NewFromString(n); return d.String() }
	for i := range b {
		b[i].Free = canon(b[i].Free)
		b[i].Locked = canon(b[i].Locked)
	}
	for i := range o {
		o[i].Price = canon(o[i].Price)
		o[i].Quantity = canon(o[i].Quantity)
		o[i].Executed = canon(o[i].Executed)
	}
	sort.Slice(b, func(i, j int) bool { return b[i].Asset < b[j].Asset })
	sort.Slice(o, func(i, j int) bool {
		if o[i].Symbol == o[j].Symbol {
			return o[i].ID < o[j].ID
		}
		return o[i].Symbol < o[j].Symbol
	})
	payload, _ := json.Marshal(struct {
		B []Balance
		O []Order
	}{b, o})
	return evidence.Hash(payload)
}

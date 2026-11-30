package broker

import (
	"strings"
	"testing"
)

func TestLimitOrderContract(t *testing.T) {
	order := LimitOrder{Symbol: "BTCUSDT", ClientOrderID: "fixture-1", Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "100.10", Quantity: "0.000000000000000001"}
	if err := order.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*LimitOrder)
	}{
		{"zero_price", func(o *LimitOrder) { o.Price = "0" }},
		{"quantity_precision", func(o *LimitOrder) { o.Quantity = "0.0000000000000000001" }},
		{"unsupported_type", func(o *LimitOrder) { o.Type = "MARKET" }},
		{"non_gtc", func(o *LimitOrder) { o.TimeInForce = "IOC" }},
		{"bad_side", func(o *LimitOrder) { o.Side = "SHORT" }},
		{"unknown_symbol", func(o *LimitOrder) { o.Symbol = "LTCUSDT" }},
		{"long_id", func(o *LimitOrder) { o.ClientOrderID = strings.Repeat("x", 37) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copy := order
			tc.edit(&copy)
			if copy.Validate() == nil {
				t.Fatal("invalid limit order accepted")
			}
		})
	}
}

func TestOrderReferenceContract(t *testing.T) {
	r := OrderRef{Symbol: "BTCUSDT", ClientOrderID: "read-me"}
	if !r.Valid(true) || r.Valid(false) {
		t.Fatal("client ID must be lookup-only")
	}
	r.OrderID = 1
	if r.Valid(true) || r.Valid(false) {
		t.Fatal("ambiguous reference")
	}
	r.ClientOrderID = ""
	if !r.Valid(true) || !r.Valid(false) {
		t.Fatal("external order ID rejected")
	}
	r.OrderID = 0
	if r.Valid(true) || r.Valid(false) {
		t.Fatal("empty reference accepted")
	}
}

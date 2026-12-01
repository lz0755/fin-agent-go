package store

import (
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

func TestReplayFillFeeProration(t *testing.T) {
	for _, tc := range []struct{ name, side, size, remaining, fee, wantFee, amount string }{
		{"thirds", "BUY", "0.3", "0.2", "0.1", "0.066666666666666667", "20.066666666666666667"},
		{"one_atto", "BUY", "1", "0.000000000000000001", "0.000000000000000001", "0.000000000000000001", "0.000000000000000101"},
		{"exact", "BUY", "0.6", "0.4", "0.06", "0.04", "40.04"},
		{"sell_base_only", "SELL", "1", "0.6", "0", "0", "0.6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := mappedReplayOrder{ExternalOrder: broker.ExternalOrder{Order: ledger.Order{Side: tc.side, Symbol: "BTCUSDT"}}}
			r := holdForRemaining(o, decimal.NewFromInt(100), decimal.RequireFromString(tc.size), decimal.RequireFromString(tc.remaining), decimal.RequireFromString(tc.fee))
			if r.fee.String() != tc.wantFee || r.amount.String() != tc.amount {
				t.Fatalf("fee=%s amount=%s", r.fee, r.amount)
			}
		})
	}
}

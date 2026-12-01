package ledger

import (
	"errors"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"testing"
)

func TestAccountValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Snapshot)
		want   error
	}{
		{"missing_orders", func(s *Snapshot) { s.OpenOrders = nil }, evidence.ErrInvalid},
		{"duplicate_balance", func(s *Snapshot) { s.Balances = append(s.Balances, s.Balances[0]) }, evidence.ErrInvalid},
		{"unpriced_holding", func(s *Snapshot) { s.Balances = append(s.Balances, Balance{Asset: "ETH", Free: "0", Locked: "1"}) }, evidence.ErrInvalid},
		{"missing_cash", func(s *Snapshot) { s.Balances[0].Asset = "DOGE" }, evidence.ErrInvalid},
		{"nondecimal", func(s *Snapshot) { s.Balances[0].Free = "1e3" }, evidence.ErrInvalid},
		{"overfill", func(s *Snapshot) { s.OpenOrders[0].Executed = "2" }, evidence.ErrInvalid},
		{"stale", func(s *Snapshot) { s.ObservedAt -= 5001 }, evidence.ErrStale},
		{"wrong_venue", func(s *Snapshot) { s.Venue = config.Testnet.Venue() }, evidence.ErrScope},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := Snapshot{Schema: "account/v1", Venue: config.Replay.Venue(), ObservedAt: 10000, Balances: []Balance{{Asset: "USDT", Free: "900", Locked: "100"}}, OpenOrders: []Order{{Symbol: "BTCUSDT", ID: 1, Side: "BUY", Type: "LIMIT", Status: "NEW", Price: "100", Quantity: "1", Executed: "0"}}}
			tc.change(&s)
			_, err := s.Value(config.Replay, 10000)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
}

package proposal

import (
	"strings"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// ReplayRules is the fixed fixture venue's rule book. Its limits match the frozen proposal-v1 sample.
func ReplayRules(symbol string) (RuleSnapshot, error) {
	if !evidence.Symbol(symbol) {
		return RuleSnapshot{}, ErrRules
	}
	return RuleSnapshot{Venue: config.Replay.Venue(), Market: broker.Market{Symbol: symbol, Base: strings.TrimSuffix(symbol, "USDT"), Quote: "USDT",
		Status: "TRADING", Spot: true, OrderTypes: []string{"LIMIT"}, Filters: []broker.Filter{
			{Type: "PRICE_FILTER", MinPrice: "0.05", MaxPrice: "1000000", Tick: "0.05"},
			{Type: "LOT_SIZE", MinQty: "0.00025", MaxQty: "10", Step: "0.00025"},
			{Type: "NOTIONAL", MinNotional: "5", MaxNotional: "1000000"},
		}}}, nil
}

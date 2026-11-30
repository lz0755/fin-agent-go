// Package risk evaluates deterministic admission rules for manual spot proposals.
package risk

import (
	"strings"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/shopspring/decimal"
)

const PolicyVersion = "replay-spot-capacity/v4"

type Reason string

const (
	Allow                  Reason = "ALLOW"
	InsufficientCash       Reason = "INSUFFICIENT_CASH"
	InsufficientAsset      Reason = "INSUFFICIENT_ASSET"
	SingleBuyLimit         Reason = "SINGLE_BUY_LIMIT"
	SymbolExposureLimit    Reason = "SYMBOL_EXPOSURE_LIMIT"
	PriceDeviation         Reason = "LIMIT_PRICE_DEVIATION"
	WideSpread             Reason = "BID_ASK_SPREAD"
	ReconciliationRequired Reason = "RECONCILIATION_REQUIRED"
	UnknownSubmission      Reason = "SUBMISSION_UNKNOWN"
)

func (r Reason) Error() string { return string(r) }

var (
	singleRatio    = decimal.New(1, -1)
	symbolRatio    = decimal.New(25, -2)
	deviationRatio = decimal.New(2, -2)
	spreadRatio    = decimal.New(1, -2)
	buyFeeRate     = decimal.New(1, -3)
)

// Hold contains a still-outstanding reservation and any evidence linking it to a broker order.
type Hold struct {
	State, Symbol, Side, Asset   string
	Price, OriginalQuantity      decimal.Decimal
	Amount, Fee, NominalExposure decimal.Decimal
	ExternalOrderID, ReflectedAt int64
	Reflected                    bool
}

// Decision keeps exact amounts used for this policy result. Amounts with no unit suffix are base quantities.
type Decision struct {
	StartupCheckID int64           `json:"startup_check_id,omitempty"`
	StartupResult  string          `json:"startup_result,omitempty"`
	Drawdown       *Drawdown       `json:"drawdown,omitempty"`
	Reason         Reason          `json:"reason"`
	QuoteAsOf      int64           `json:"oldest_quote_as_of"`
	Mid            decimal.Decimal `json:"mid_usdt"`
	Spread         decimal.Decimal `json:"spread_usdt"`
	ManagedNAV     decimal.Decimal `json:"managed_nav_usdt"`
	Gross          decimal.Decimal `json:"gross_usdt"`
	Fee            decimal.Decimal `json:"fee_buffer_usdt"`
	RequiredCash   decimal.Decimal `json:"required_cash_usdt"`
	FreeCash       decimal.Decimal `json:"free_cash_usdt"`
	HeldCash       decimal.Decimal `json:"local_cash_charge_usdt"`
	AvailableCash  decimal.Decimal `json:"available_cash_usdt"`
	FreeBase       decimal.Decimal `json:"free_base_quantity"`
	HeldBase       decimal.Decimal `json:"local_base_charge"`
	AvailableBase  decimal.Decimal `json:"available_base_quantity"`
	Position       decimal.Decimal `json:"position_usdt"`
	OpenBuys       decimal.Decimal `json:"open_buy_exposure_usdt"`
	LocalBuys      decimal.Decimal `json:"unreflected_buy_exposure_usdt"`
	NewExposure    decimal.Decimal `json:"new_buy_exposure_usdt"`
	Projected      decimal.Decimal `json:"projected_symbol_exposure_usdt"`
	SingleCeiling  decimal.Decimal `json:"single_buy_ceiling_usdt"`
	SymbolCeiling  decimal.Decimal `json:"symbol_ceiling_usdt"`
	UnmappedOrders int             `json:"unmapped_orders"`
	UnknownIntents int             `json:"unknown_intents"`
}

// ReplayCapacity prices an authenticated, statically checked proposal against one coherent account observation.
func ReplayCapacity(p proposal.Payload, account ledger.Snapshot, holds []Hold, now int64) (Decision, error) {
	if p.Environment != config.Replay {
		return Decision{}, evidence.ErrScope
	}
	if !evidence.Symbol(p.Symbol) || (p.Side != "BUY" && p.Side != "SELL") || p.OrderType != "LIMIT" || p.TimeInForce != "GTC" {
		return Decision{}, proposal.ErrTerms
	}
	price, qty, err := p.Amounts()
	if err != nil {
		return Decision{}, err
	}
	view, err := account.Value(p.Environment, now)
	if err != nil {
		return Decision{}, err
	}

	d := Decision{Reason: Allow, Gross: price.Mul(qty)}
	collateral := make(map[string]decimal.Decimal)
	base := strings.TrimSuffix(p.Symbol, "USDT")
	// Value verified the source decimals and computed managed NAV and positions with this same quote set.
	d.ManagedNAV, _ = decimal.NewFromString(view.NAV)
	for _, pos := range view.Managed {
		collateral[pos.Asset], _ = decimal.NewFromString(pos.Locked)
		switch pos.Asset {
		case "USDT":
			d.FreeCash, _ = decimal.NewFromString(pos.Free)
		case base:
			d.FreeBase, _ = decimal.NewFromString(pos.Free)
			d.Position, _ = decimal.NewFromString(pos.Value)
		}
	}
	for _, q := range account.Quotes {
		if d.QuoteAsOf == 0 || q.SourceTime < d.QuoteAsOf {
			d.QuoteAsOf = q.SourceTime
		}
		if q.Symbol == p.Symbol {
			bid, _ := decimal.NewFromString(q.Bid)
			ask, _ := decimal.NewFromString(q.Ask)
			d.Mid, err = q.Mid(p.Environment, now)
			if err != nil {
				return Decision{}, err
			}
			d.Spread = ask.Sub(bid)
		}
	}
	if !d.Mid.IsPositive() {
		return Decision{}, evidence.ErrMissing
	}
	d.SingleCeiling = d.ManagedNAV.Mul(singleRatio)
	d.SymbolCeiling = d.ManagedNAV.Mul(symbolRatio)
	if p.Side == "BUY" {
		d.Fee = d.Gross.Mul(buyFeeRate).RoundCeil(18)
		d.RequiredCash = d.Gross.Add(d.Fee)
		d.NewExposure = qty.Mul(decimal.Max(price, d.Mid))
	}
	consistent, err := d.countOutstanding(account, holds, p.Symbol, collateral)
	if err != nil {
		return Decision{}, err
	}
	d.AvailableCash = d.FreeCash.Sub(d.HeldCash)
	d.AvailableBase = d.FreeBase.Sub(d.HeldBase)
	d.Projected = d.Position.Add(d.OpenBuys).Add(d.LocalBuys).Add(d.NewExposure)

	switch {
	case !consistent:
		d.Reason = ReconciliationRequired
	case p.Side == "BUY" && d.UnknownIntents > 0:
		d.Reason = UnknownSubmission
	case p.Side == "BUY" && d.UnmappedOrders > 0:
		d.Reason = ReconciliationRequired
	case price.Sub(d.Mid).Abs().GreaterThan(d.Mid.Mul(deviationRatio)):
		d.Reason = PriceDeviation
	case p.Side == "SELL":
		if qty.GreaterThan(d.AvailableBase) {
			d.Reason = InsufficientAsset
		}
	case d.Spread.GreaterThan(d.Mid.Mul(spreadRatio)):
		d.Reason = WideSpread
	case d.RequiredCash.GreaterThan(d.AvailableCash):
		d.Reason = InsufficientCash
	case d.RequiredCash.GreaterThan(d.SingleCeiling):
		d.Reason = SingleBuyLimit
	case d.Projected.GreaterThan(d.SymbolCeiling):
		d.Reason = SymbolExposureLimit
	}
	return d, nil
}

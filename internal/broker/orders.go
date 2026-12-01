package broker

import (
	"context"
	"errors"
	"regexp"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
)

// Orders is bound to one venue, account and ledger epoch by its caller.
// A write with an unknown outcome is reconciled by reads, never by resubmitting it.
type Orders interface {
	Submit(context.Context, LimitOrder) (ExternalOrder, error)
	Lookup(context.Context, OrderRef) (ExternalOrder, error)
	Cancel(context.Context, OrderRef) (ExternalOrder, error)
	Fills(context.Context, OrderRef) ([]Fill, error)
	Events(ctx context.Context, after int64, limit int) ([]Delivery, error)
}

var (
	ErrOutcomeUnknown = errors.New("BROKER_OUTCOME_UNKNOWN")
	ErrRejected       = errors.New("BROKER_REJECTED")
	ErrOrderNotFound  = errors.New("BROKER_ORDER_NOT_FOUND")
	ErrUnavailable    = errors.New("BROKER_UNAVAILABLE")
)

type Scope struct {
	Venue     string `json:"venue"`
	AccountID string `json:"account_id"`
	Epoch     int64  `json:"account_epoch"`
}

type LimitOrder struct {
	Symbol        string `json:"symbol"`
	ClientOrderID string `json:"client_order_id"`
	Side          string `json:"side"`
	Type          string `json:"type"`
	TimeInForce   string `json:"time_in_force"`
	Price         string `json:"price"`
	Quantity      string `json:"quantity"`
}

var clientID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,36}$`)

func (r LimitOrder) Validate() error {
	if !evidence.Symbol(r.Symbol) || !clientID.MatchString(r.ClientOrderID) ||
		(r.Side != "BUY" && r.Side != "SELL") || r.Type != "LIMIT" || r.TimeInForce != "GTC" {
		return evidence.ErrInvalid
	}
	if _, err := evidence.ParseAmount(r.Price, false); err != nil {
		return err
	}
	_, err := evidence.ParseAmount(r.Quantity, false)
	return err
}

// Lookup accepts either identifier. Cancel and Fills require a known external order ID.
type OrderRef struct {
	Symbol        string `json:"symbol"`
	OrderID       int64  `json:"order_id,omitempty"`
	ClientOrderID string `json:"client_order_id,omitempty"`
}

func (r OrderRef) Valid(allowClientID bool) bool {
	if !evidence.Symbol(r.Symbol) {
		return false
	}
	if r.OrderID != 0 {
		return r.OrderID > 0 && r.ClientOrderID == ""
	}
	return allowClientID && clientID.MatchString(r.ClientOrderID)
}

type ExternalOrder struct {
	ledger.Order
	Scope         Scope  `json:"scope"`
	ClientOrderID string `json:"client_order_id"`
	TimeInForce   string `json:"time_in_force"`
}

type Fill struct {
	Scope           Scope  `json:"scope"`
	Symbol          string `json:"symbol"`
	OrderID         int64  `json:"order_id"`
	TradeID         int64  `json:"trade_id"`
	Price           string `json:"price"`
	Quantity        string `json:"quantity"`
	Commission      string `json:"commission"`
	CommissionAsset string `json:"commission_asset"`
	TradeTime       int64  `json:"trade_time,omitempty"` // Older replay records have no exchange timestamp.
}

// EpochReceipt is the independent replay venue's record of retiring a ledger and opening its successor.
type EpochReceipt struct {
	ID                string `json:"id"`
	Previous          Scope  `json:"previous"`
	PreviousOpeningID string `json:"previous_opening_id,omitempty"`
	History           string `json:"old_venue_history"`
	Next              Scope  `json:"next"`
	At                int64  `json:"recorded_at"`
}

// ReplayInventory is one atomic read of the independent fixture ledger.
type ReplayInventory struct {
	Scope        Scope            `json:"scope"`
	OpenedBy     *EpochReceipt    `json:"opened_by,omitempty"`
	RetiredBy    *EpochReceipt    `json:"retired_by,omitempty"`
	Balances     []ledger.Balance `json:"balances"`
	OpenOrders   []ExternalOrder  `json:"open_orders"`
	ClosedOrders []ExternalOrder  `json:"closed_orders,omitempty"`
	Fills        []Fill           `json:"fills"`
}

type OrderEvent struct {
	ID    int64         `json:"event_id"`
	Order ExternalOrder `json:"order"`
	Fill  *Fill         `json:"fill,omitempty"`
}

// Cursor identifies a delivery. Redelivery keeps the original event and fill IDs.
type Delivery struct {
	Cursor int64      `json:"cursor"`
	Event  OrderEvent `json:"event"`
}

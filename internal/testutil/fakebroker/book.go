// Package fakebroker implements an offline exchange for deterministic fault tests.
// Its durable effects belong to a separate fixture database. The application gets
// only an Orders client and cannot program the faults or modify the exchange ledger.
package fakebroker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
)

const (
	Accept    = "accept"
	Reject    = "reject"
	DropReply = "drop_after_accept"
)

var lostReply = errors.New("fixture: drop connection after commit")

type SubmitStep struct {
	Reply         string `json:"reply"`
	HiddenLookups int    `json:"hidden_lookups"`
}

type Script struct {
	Submits        []SubmitStep `json:"submits"`
	Cancels        []string     `json:"cancels"`
	WithholdEvents []int64      `json:"withhold_events,omitempty"`
}

func validReply(s string) bool { return s == Accept || s == Reject || s == DropReply }

func (s Script) validate() error {
	var previous int64
	for _, id := range s.WithholdEvents {
		if id <= previous {
			return evidence.ErrInvalid
		}
		previous = id
	}
	for _, step := range s.Submits {
		if !validReply(step.Reply) || step.HiddenLookups < 0 || (step.Reply == Reject && step.HiddenLookups != 0) {
			return evidence.ErrInvalid
		}
	}
	for _, reply := range s.Cancels {
		if !validReply(reply) {
			return evidence.ErrInvalid
		}
	}
	return nil
}

type Book struct {
	pool           *pgxpool.Pool
	scope          broker.Scope
	script         Script
	inventoryOff   atomic.Bool
	streamMu       sync.Mutex
	streamOff      bool
	streamCut      chan struct{}
	deliverySignal chan struct{}
}

type entry struct {
	Order  broker.ExternalOrder `json:"order"`
	Hidden int                  `json:"hidden"`
}

type state struct {
	OpenedBy        *broker.EpochReceipt `json:"opened_by,omitempty"`
	RetiredBy       *broker.EpochReceipt `json:"retired_by,omitempty"`
	OpeningBalances []ledger.Balance     `json:"opening_balances,omitempty"`
	SubmitReceipts  int                  `json:"submit_receipts"`
	CancelReceipts  int                  `json:"cancel_receipts"`
	Lookups         int                  `json:"lookups"`
	TradeCount      int64                `json:"trade_count"`
	Orders          []entry              `json:"orders"`
	Events          []broker.OrderEvent  `json:"events"`
	Deliveries      []int64              `json:"deliveries"` // ordered list of immutable event IDs
}

const key = "venue=$1 AND account_id=$2 AND account_epoch=$3"

func Open(ctx context.Context, pool *pgxpool.Pool, scope broker.Scope, script Script) (*Book, error) {
	if scope.Venue != config.Replay.Venue() || scope.AccountID == "" || scope.Epoch < 1 {
		return nil, evidence.ErrScope
	}
	if err := script.validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(script)
	if err != nil {
		return nil, err
	}
	_, err = pool.Exec(ctx, `INSERT INTO fake_broker_books(venue,account_id,account_epoch,script,ledger)
		VALUES($1,$2,$3,$4,'{}') ON CONFLICT DO NOTHING`, scope.Venue, scope.AccountID, scope.Epoch, data)
	if err != nil {
		return nil, err
	}
	b, err := existingBook(ctx, pool, scope)
	if err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(b.script)
	if err != nil {
		return nil, err
	}
	if string(canonical) != string(data) {
		return nil, errors.New("fixture scope already has a different script")
	}
	return b, nil
}

// Reopen never creates or seeds a missing ledger. A restart must see the
// original balances, effects and remaining scripted outcomes.
func Reopen(ctx context.Context, pool *pgxpool.Pool, scope broker.Scope) (*Book, error) {
	if scope.Venue != config.Replay.Venue() || !config.ValidIdentifier(scope.AccountID) || scope.Epoch < 1 {
		return nil, evidence.ErrScope
	}
	b, err := existingBook(ctx, pool, scope)
	if err != nil {
		return nil, err
	}
	s, err := b.load(ctx, nil)
	if err != nil {
		return nil, err
	}
	if s.RetiredBy != nil {
		return nil, evidence.ErrScope
	}
	if _, _, err = openingFunds(s.OpeningBalances); err != nil {
		return nil, err
	}
	return b, nil
}

func existingBook(ctx context.Context, pool *pgxpool.Pool, scope broker.Scope) (*Book, error) {
	var saved []byte
	if err := pool.QueryRow(ctx, "SELECT script FROM fake_broker_books WHERE "+key, scope.Venue, scope.AccountID, scope.Epoch).Scan(&saved); err != nil {
		return nil, err
	}
	var fixed Script
	if err := json.Unmarshal(saved, &fixed); err != nil {
		return nil, err
	}
	if err := fixed.validate(); err != nil {
		return nil, err
	}
	return &Book{pool: pool, scope: scope, script: fixed, streamCut: make(chan struct{}), deliverySignal: make(chan struct{})}, nil
}

func (b *Book) load(ctx context.Context, tx pgx.Tx) (state, error) {
	query := "SELECT ledger FROM fake_broker_books WHERE " + key
	var row pgx.Row
	if tx != nil {
		row = tx.QueryRow(ctx, query+" FOR UPDATE", b.scope.Venue, b.scope.AccountID, b.scope.Epoch)
	} else {
		row = b.pool.QueryRow(ctx, query, b.scope.Venue, b.scope.AccountID, b.scope.Epoch)
	}
	var s state
	var data []byte
	if err := row.Scan(&data); err != nil {
		return s, err
	}
	err := json.Unmarshal(data, &s)
	return s, err
}

// A domain rejection is still a received request. Commit its counter before
// replying. A database error takes precedence over every simulated outcome.
func (b *Book) change(ctx context.Context, apply func(*state) error) error {
	var outcome error
	var delivered bool
	err := pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		s, err := b.load(ctx, tx)
		if err != nil {
			return err
		}
		if s.RetiredBy != nil {
			return evidence.ErrScope
		}
		before := len(s.Deliveries)
		outcome = apply(&s)
		delivered = len(s.Deliveries) != before
		data, err := json.Marshal(s)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE fake_broker_books SET ledger=$4 WHERE "+key, b.scope.Venue, b.scope.AccountID, b.scope.Epoch, data)
		return err
	})
	if err != nil {
		return err
	}
	if delivered {
		b.streamMu.Lock()
		close(b.deliverySignal)
		b.deliverySignal = make(chan struct{})
		b.streamMu.Unlock()
	}
	return outcome
}

func (b *Book) emit(s *state, order broker.ExternalOrder, fill *broker.Fill) {
	id := int64(len(s.Events)) + 1
	s.Events = append(s.Events, broker.OrderEvent{ID: id, Order: order, Fill: fill})
	if !slices.Contains(b.script.WithholdEvents, id) {
		s.Deliveries = append(s.Deliveries, id)
	}
}

func (s *state) find(ref broker.OrderRef) *entry {
	// A client ID can have multiple historical orders. Concrete order IDs remain stable.
	for i := len(s.Orders) - 1; i >= 0; i-- {
		o := &s.Orders[i]
		if o.Order.Symbol == ref.Symbol && (ref.OrderID > 0 && o.Order.ID == ref.OrderID || ref.ClientOrderID != "" && o.Order.ClientOrderID == ref.ClientOrderID) {
			return o
		}
	}
	return nil
}

func (b *Book) submit(ctx context.Context, r broker.LimitOrder) (broker.ExternalOrder, error) {
	var out broker.ExternalOrder
	err := b.change(ctx, func(s *state) error {
		s.SubmitReceipts++
		step := SubmitStep{Reply: Accept}
		if s.SubmitReceipts <= len(b.script.Submits) {
			step = b.script.Submits[s.SubmitReceipts-1]
		}
		if r.Validate() != nil || step.Reply == Reject {
			return broker.ErrRejected
		}
		for _, e := range s.Orders {
			if e.Order.ClientOrderID == r.ClientOrderID && e.Order.Status != "FILLED" {
				return broker.ErrRejected
			}
		}
		out = broker.ExternalOrder{Scope: b.scope, ClientOrderID: r.ClientOrderID, TimeInForce: r.TimeInForce,
			Order: ledger.Order{Symbol: r.Symbol, ID: int64(len(s.Orders)) + 1, Side: r.Side, Type: r.Type, Status: "NEW", Price: r.Price, Quantity: r.Quantity, Executed: "0"}}
		s.Orders = append(s.Orders, entry{Order: out, Hidden: step.HiddenLookups})
		b.emit(s, out, nil)
		if step.Reply == DropReply {
			return lostReply
		}
		return nil
	})
	return out, err
}

func (b *Book) lookup(ctx context.Context, ref broker.OrderRef) (broker.ExternalOrder, error) {
	var out broker.ExternalOrder
	err := b.change(ctx, func(s *state) error {
		s.Lookups++
		if !ref.Valid(true) {
			return evidence.ErrInvalid
		}
		e := s.find(ref)
		if e == nil {
			return broker.ErrOrderNotFound
		}
		if e.Hidden > 0 {
			e.Hidden--
			return broker.ErrOrderNotFound
		}
		out = e.Order
		return nil
	})
	return out, err
}

func live(o broker.ExternalOrder) bool { return o.Status == "NEW" || o.Status == "PARTIALLY_FILLED" }

func (b *Book) cancel(ctx context.Context, ref broker.OrderRef) (broker.ExternalOrder, error) {
	var out broker.ExternalOrder
	err := b.change(ctx, func(s *state) error {
		s.CancelReceipts++
		reply := Accept
		if s.CancelReceipts <= len(b.script.Cancels) {
			reply = b.script.Cancels[s.CancelReceipts-1]
		}
		if !ref.Valid(false) || reply == Reject {
			return broker.ErrRejected
		}
		e := s.find(ref)
		if e == nil || !live(e.Order) {
			return broker.ErrRejected
		}
		e.Order.Status = "CANCELED"
		out = e.Order
		b.emit(s, out, nil)
		if reply == DropReply {
			return lostReply
		}
		return nil
	})
	return out, err
}

// Fill is a fixture control, available only to the test owner.
func (b *Book) Fill(ctx context.Context, ref broker.OrderRef, quantity, price string) (broker.Fill, error) {
	return b.fill(ctx, ref, quantity, price, "0", "USDT", 0)
}

// FillAt supplies an explicit exchange timestamp and commission for settlement scenarios.
func (b *Book) FillAt(ctx context.Context, ref broker.OrderRef, quantity, price, commission, asset string, at int64) (broker.Fill, error) {
	if !evidence.ValidTime(at) {
		return broker.Fill{}, evidence.ErrInvalid
	}
	return b.fill(ctx, ref, quantity, price, commission, asset, at)
}

func (b *Book) fill(ctx context.Context, ref broker.OrderRef, quantity, price, commission, asset string, at int64) (broker.Fill, error) {
	var fill broker.Fill
	fee, feeErr := evidence.ParseAmount(commission, true)
	if !ref.Valid(false) || feeErr != nil || !ledger.ValidAsset(asset) {
		return fill, evidence.ErrInvalid
	}
	q, err := evidence.ParseAmount(quantity, false)
	if err != nil {
		return fill, err
	}
	p, err := evidence.ParseAmount(price, false)
	if err != nil {
		return fill, err
	}
	err = b.change(ctx, func(s *state) error {
		e := s.find(ref)
		if e == nil {
			return broker.ErrOrderNotFound
		}
		o := &e.Order
		if !live(*o) {
			return broker.ErrRejected
		}
		limit, priceErr := evidence.ParseAmount(o.Price, false)
		size, sizeErr := evidence.ParseAmount(o.Quantity, false)
		done, executedErr := evidence.ParseAmount(o.Executed, true)
		if errors.Join(priceErr, sizeErr, executedErr) != nil {
			return evidence.ErrCorrupt
		}
		total := done.Add(q)
		if total.GreaterThan(size) || o.Side == "BUY" && p.GreaterThan(limit) || o.Side == "SELL" && p.LessThan(limit) {
			return broker.ErrRejected
		}
		o.Executed = total.String()
		o.Status = "PARTIALLY_FILLED"
		if total.Equal(size) {
			o.Status = "FILLED"
		}
		// Spot trade IDs are local to a symbol. Keep older ledgers' existing IDs when appending.
		var previous int64
		for n := len(s.Events) - 1; n >= 0; n-- {
			if f := s.Events[n].Fill; f != nil && f.Symbol == o.Symbol {
				previous = f.TradeID
				break
			}
		}
		s.TradeCount++
		fill = broker.Fill{Scope: b.scope, Symbol: o.Symbol, OrderID: o.ID, TradeID: previous + 1, Price: p.String(), Quantity: q.String(), Commission: fee.String(), CommissionAsset: asset, TradeTime: at}
		b.emit(s, *o, &fill)
		return nil
	})
	return fill, err
}

// Redeliver appends an earlier event to the delivery stream without changing the order or trade ledger.
func (b *Book) Redeliver(ctx context.Context, eventID int64) error {
	return b.change(ctx, func(s *state) error {
		if eventID < 1 || eventID > int64(len(s.Events)) {
			return evidence.ErrInvalid
		}
		s.Deliveries = append(s.Deliveries, eventID)
		return nil
	})
}

func (b *Book) fills(ctx context.Context, ref broker.OrderRef) ([]broker.Fill, error) {
	if !ref.Valid(false) {
		return nil, evidence.ErrInvalid
	}
	s, err := b.load(ctx, nil)
	if err != nil {
		return nil, err
	}
	if s.find(ref) == nil {
		return nil, broker.ErrOrderNotFound
	}
	fills := []broker.Fill{}
	for _, ev := range s.Events {
		if ev.Fill != nil && ev.Fill.OrderID == ref.OrderID && ev.Fill.Symbol == ref.Symbol {
			fills = append(fills, *ev.Fill)
		}
	}
	return fills, nil
}

func (b *Book) events(ctx context.Context, after int64, limit int) ([]broker.Delivery, error) {
	if after < 0 || limit < 1 || limit > 100 {
		return nil, evidence.ErrInvalid
	}
	s, err := b.load(ctx, nil)
	if err != nil {
		return nil, err
	}
	if after > int64(len(s.Deliveries)) {
		return nil, evidence.ErrInvalid
	}
	result := []broker.Delivery{}
	for i := after; i < int64(len(s.Deliveries)) && len(result) < limit; i++ {
		eventID := s.Deliveries[i]
		result = append(result, broker.Delivery{Cursor: i + 1, Event: s.Events[eventID-1]})
	}
	return result, nil
}

type Counts struct {
	SubmitReceipts int
	LookupReceipts int
	CancelReceipts int
	ExternalOrders int
	Fills          int64
	Events         int
	Deliveries     int
}

func (b *Book) Counts(ctx context.Context) (Counts, error) {
	s, err := b.load(ctx, nil)
	if err != nil {
		return Counts{}, err
	}
	return Counts{SubmitReceipts: s.SubmitReceipts, LookupReceipts: s.Lookups, CancelReceipts: s.CancelReceipts, ExternalOrders: len(s.Orders), Fills: s.TradeCount, Events: len(s.Events), Deliveries: len(s.Deliveries)}, nil
}

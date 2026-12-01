package broker

import (
	"context"
	"encoding/json"

	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const MaxStreamFrame = 256 << 10

// ReplayStreamFrame describes one connection. READY begins at the venue's current delivery cursor.
// History is fetched by HTTP. EVENTS advances the cursor, and HEARTBEAT repeats it without advancing.
type ReplayStreamFrame struct {
	Kind       string     `json:"kind"`
	Scope      Scope      `json:"scope"`
	Cursor     int64      `json:"cursor"`
	Deliveries []Delivery `json:"deliveries,omitempty"`
}

// Watch reads a single live connection. Returning an error from receive ends that subscription.
type ReplayStreamSource interface {
	Watch(context.Context, func(ReplayStreamFrame) error) error
}

// StreamFault keeps a bounded copy of a suspect message apart from the order ledger.
// An oversized frame has no stored payload because it was refused before allocation.
type StreamFault struct {
	Reason  string
	Payload []byte
}

func (f *StreamFault) Error() string { return f.Reason }
func (f *StreamFault) Unwrap() error { return ErrUnavailable }

// A decoded HTTP page can also carry an event from an unknown scope or a conflicting immutable ID.
func DeliveryPageFault(page []Delivery) *StreamFault {
	payload, _ := json.Marshal(page)
	if len(payload) > MaxStreamFrame {
		payload = nil
	}
	return &StreamFault{Reason: "HTTP_DELIVERY_CONFLICT", Payload: payload}
}

// ValidDelivery verifies the event identity relative to the receiver's server-bound account.
func ValidDelivery(scope Scope, d Delivery) bool {
	o := d.Event.Order
	if d.Cursor < 1 || d.Event.ID < 1 || o.Scope != scope || o.ID < 1 || !evidence.Symbol(o.Symbol) {
		return false
	}
	f := d.Event.Fill
	return f == nil || (f.Scope == scope && f.Symbol == o.Symbol && f.OrderID == o.ID && f.TradeID > 0)
}

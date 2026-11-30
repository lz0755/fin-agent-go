//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type performanceCase struct {
	Name    string `json:"name"`
	Reply   string `json:"reply"`
	Hidden  int    `json:"hidden_lookups"`
	Outcome string `json:"outcome"`
}

type performancePlan struct {
	Version     string            `json:"version"`
	Repetitions int               `json:"order_repetitions"`
	WindowMS    int64             `json:"order_window_ms"`
	Orders      []performanceCase `json:"orders"`
	Burst       int               `json:"burst_requests"`
	Slots       int               `json:"worker_slots"`
}

func readPerformancePlan(t *testing.T) performancePlan {
	t.Helper()
	raw, err := os.ReadFile("../evals/fixtures/performance-load-v1.json")
	var p performancePlan
	if err != nil || config.Decode(raw, &p) != nil || p.Version != "offline-performance/v1" || p.Repetitions != 3 || p.WindowMS != 4000 ||
		len(p.Orders) != 5 || p.Burst != 6 || p.Slots != 2 {
		t.Fatal("invalid performance protocol", p, err)
	}
	return p
}

type performanceVenue struct {
	*countedVenue
	approved broker.LimitOrder
	matching int
}

func (v *performanceVenue) Submit(ctx context.Context, o broker.LimitOrder) (broker.ExternalOrder, error) {
	if o == v.approved {
		v.matching++
	}
	return v.countedVenue.Submit(ctx, o)
}

// Monotonic microseconds since the sender received a committed outbox event.
// Missing endpoints stay null, including a known open or a right-censored unknown.
type orderMeasurement struct {
	Case          string    `json:"case"`
	Repeat        int       `json:"repeat"`
	ClientOrderID string    `json:"client_order_id"`
	ObservedFrom  time.Time `json:"observed_from"`
	FirstState    string    `json:"first_state"`
	FirstUS       int64     `json:"first_us"`
	AckUS         *int64    `json:"ack_us"`
	UnknownUS     *int64    `json:"unknown_us"`
	TerminalUS    *int64    `json:"terminal_us"`
	ClosedUS      int64     `json:"closed_us"`
	Outcome       string    `json:"outcome"`
	IntentState   string    `json:"intent_state"`
	ExternalState string    `json:"external_state"`
	Reserved      string    `json:"reserved"`
	Active        int64     `json:"active_submits"`
	Matching      int       `json:"approved_matching_submits"`
	Receipts      int       `json:"broker_receipts"`
	Orders        int       `json:"external_orders"`
	Lookups       int       `json:"lookups"`
	Fee           string    `json:"fill_fee,omitempty"`
	FeeAsset      string    `json:"fill_fee_asset,omitempty"`
	Fills         int64     `json:"fills"`
	Unresolved    int64     `json:"unresolved"`
	OldestMS      *int64    `json:"oldest_unknown_ms"`
}

func TestPerformanceOrders(t *testing.T) {
	p := readPerformancePlan(t)
	for _, c := range p.Orders {
		for repeat := 1; repeat <= p.Repetitions; repeat++ {
			t.Run(fmt.Sprintf("%s/%d", c.Name, repeat), func(t *testing.T) {
				measureOrder(t, c, repeat, time.Duration(p.WindowMS)*time.Millisecond)
			})
		}
	}
}

func waitPerformanceTime(ctx context.Context, when time.Time) error {
	timer := time.NewTimer(time.Until(when))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Read the persisted schedule after every miss. Advance the replay epoch at wall
// speed so a real second of backoff contributes a real second of measured latency.
func observeUnknown(t *testing.T, f senderFixture, s *store.ReplaySender, start, until time.Time) *int64 {
	t.Helper()
	ctx := t.Context()
	for {
		report, err := f.a.accounts.Reconciliation(ctx)
		if err != nil || report.Total != 1 || len(report.Pending) != 1 || report.Pending[0].IntentID != f.intent.ID {
			t.Fatal("missing pending lookup", report, err)
		}
		due := time.Now().Add(time.Duration(report.Pending[0].NextLookupAt-f.cfg.Now().UnixMilli()) * time.Millisecond)
		if !due.Before(until) {
			return nil
		}
		if err := waitPerformanceTime(ctx, due); err != nil {
			t.Fatal(err)
		}
		if !time.Now().Before(until) {
			return nil
		}
		i, err := s.LookupUnknown(ctx, f.event)
		us := time.Since(start).Microseconds()
		if !time.Now().Before(until) {
			t.Fatal("lookup crossed the predeclared observation boundary", i, err)
		}
		if err == nil && i.ID == f.intent.ID && i.State == "ACKNOWLEDGED" {
			return &us
		}
		if !(errors.Is(err, broker.ErrOrderNotFound) || errors.Is(err, store.ErrLookupNotDue)) || i.State != "SUBMISSION_UNKNOWN" {
			t.Fatal("lookup", i, err)
		}
	}
}

func measureOrder(t *testing.T, c performanceCase, repeat int, window time.Duration) {
	t.Helper()
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: c.Reply, HiddenLookups: c.Hidden}}})
	p := matrixApproval(t, f)
	venue := &performanceVenue{countedVenue: f.venue, approved: broker.LimitOrder{
		ClientOrderID: f.intent.ClientOrderID, Symbol: p.Symbol, Side: p.Side, Type: p.OrderType,
		TimeInForce: p.TimeInForce, Price: p.LimitPrice, Quantity: p.Quantity,
	}}
	// The fixture's absolute market date stays frozen, but its monotonic offset
	// runs continuously through dispatch, lost replies, lookups and the final read.
	epoch, anchor := f.clock.Load(), time.Now()
	f.cfg.Now = func() time.Time {
		return time.UnixMilli(max(f.clock.Load(), epoch+time.Since(anchor).Milliseconds()))
	}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	start := time.Now()
	until := start.Add(window)
	m := orderMeasurement{Case: c.Name, Repeat: repeat, ClientOrderID: f.intent.ClientOrderID, ObservedFrom: start.UTC()}
	i, err := s.Wake(ctx, f.event)
	m.FirstUS, m.FirstState = time.Since(start).Microseconds(), i.State
	if i.ID != f.intent.ID {
		t.Fatal(i, err)
	}
	switch i.State {
	case "ACKNOWLEDGED":
		if err != nil {
			t.Fatal(err)
		}
		m.AckUS = &m.FirstUS
	case "REJECTED":
		if !errors.Is(err, broker.ErrRejected) {
			t.Fatal(err)
		}
		m.TerminalUS, m.Outcome = &m.FirstUS, "REJECTED"
	case "SUBMISSION_UNKNOWN":
		if !errors.Is(err, broker.ErrOutcomeUnknown) {
			t.Fatal(err)
		}
		m.UnknownUS = &m.FirstUS
		m.AckUS = observeUnknown(t, f, s, start, until)
	default:
		t.Fatal("unexpected first state", i, err)
	}
	if c.Outcome == "FILLED" && m.AckUS != nil {
		f.clock.Store(f.cfg.Now().UnixMilli())
		_, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: p.Symbol, OrderID: 1}, p.Quantity, "99", "0.0594", "USDT", f.clock.Load())
		if err != nil {
			t.Fatal(err)
		}
		observeInventory(t, &f)
		fillCheck(t, s, "FILLS_RECONCILED")
		got := orderReport(t, f)
		if got.BookedQuantity != p.Quantity || got.ReservedAmount != "0" || got.ExternalStatus != "FILLED" {
			t.Fatal("terminal fill proof", got)
		}
		us := time.Since(start).Microseconds()
		m.TerminalUS, m.Outcome = &us, got.ExternalStatus
	}
	if m.TerminalUS == nil {
		if err := waitPerformanceTime(ctx, until); err != nil {
			t.Fatal(err)
		}
	}
	row := orderReport(t, f)
	report, err := f.a.accounts.Reconciliation(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m.ClosedUS = time.Since(start).Microseconds()
	m.IntentState, m.ExternalState, m.Reserved, m.Unresolved = row.IntentState, row.ExternalStatus, row.ReservedAmount, report.Total
	if report.Total == 1 && len(report.Pending) == 1 && report.Pending[0].IntentID == f.intent.ID {
		age := f.cfg.Now().UnixMilli() - report.Pending[0].UnknownSince
		m.OldestMS, m.Outcome = &age, "UNKNOWN_AT_CLOSE"
	} else if m.TerminalUS == nil && row.IntentState == "ACKNOWLEDGED" && row.ExternalStatus == "NEW" {
		m.Outcome = "OPEN_AT_CLOSE"
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fills := filledReport(t, f, int(stats.Fills))
	if len(fills.Recent) == 1 {
		trade := fills.Recent[0]
		if trade.IntentID != f.intent.ID || trade.Commission != "0.0594" || trade.CommissionAsset != "USDT" {
			t.Fatal("booked fixture commission", trade)
		}
		m.Fee, m.FeeAsset = trade.Commission, trade.CommissionAsset
	}
	m.Active, m.Matching, m.Receipts, m.Orders, m.Lookups, m.Fills = f.venue.submits.Load(), venue.matching, stats.SubmitReceipts, stats.ExternalOrders, stats.LookupReceipts, stats.Fills
	t.Logf("performance_order=%s", rawJSON(t, m))
	if m.Outcome != c.Outcome || m.Active != 1 || m.Matching != 1 || m.Receipts != 1 ||
		(m.Orders == 1) != (c.Outcome != "REJECTED") || (m.Fills == 1) != (c.Outcome == "FILLED") ||
		(m.Reserved == "60.06") != (m.TerminalUS == nil) || (report.Total == 1) != (c.Outcome == "UNKNOWN_AT_CLOSE") ||
		m.TerminalUS != nil && *m.TerminalUS >= window.Microseconds() {
		t.Fatalf("performance order %s repeat %d: %+v", c.Name, repeat, m)
	}
}

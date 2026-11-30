//go:build integration && operating_drill

package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// The exercise owner restricts even the real sender's outbound requests before
// they reach the fixture socket. The read worker has no submission entry point.
type operatingVenue struct {
	*countedVenue
	allowed              broker.LimitOrder
	ref                  broker.OrderRef
	window               context.Context
	stop                 context.CancelCauseFunc
	submitted, cancelled atomic.Bool
}

func (v *operatingVenue) outside(reason string) (broker.ExternalOrder, error) {
	err := errors.New(reason)
	v.stop(err)
	return broker.ExternalOrder{}, err
}
func (v *operatingVenue) Submit(ctx context.Context, o broker.LimitOrder) (broker.ExternalOrder, error) {
	if ctx.Err() != nil || v.window.Err() != nil || o != v.allowed || !v.submitted.CompareAndSwap(false, true) {
		return v.outside("outside approved operating order")
	}
	return v.countedVenue.Submit(ctx, o)
}
func (v *operatingVenue) Cancel(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
	if ctx.Err() != nil || v.window.Err() != nil || !v.ref.Valid(false) || r != v.ref || !v.cancelled.CompareAndSwap(false, true) {
		return v.outside("outside confirmed operating cancellation")
	}
	return v.countedVenue.Cancel(ctx, r)
}

func (w operatingWindow) order(t *testing.T) store.ReplayOrder {
	t.Helper()
	r, err := w.f.accounts.Orders(t.Context())
	if err != nil || r.Account != w.f.binding.AccountID || r.Epoch != w.f.binding.Epoch || r.Total != 1 || len(r.Recent) != 1 {
		t.Fatal(r, err)
	}
	return r.Recent[0]
}

func (w operatingWindow) stream(t *testing.T) *store.StreamStatus {
	t.Helper()
	r, err := w.f.accounts.Reconciliation(t.Context())
	if err != nil || r.Account != w.f.binding.AccountID || r.Epoch != w.f.binding.Epoch {
		t.Fatal(r, err)
	}
	return r.Stream
}

func (w operatingWindow) inventory(t *testing.T, ctx context.Context) {
	t.Helper()
	st, err := w.f.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UnixMilli()
	qs := append([]evidence.Quote(nil), st.Snapshot.Quotes...)
	for i := range qs {
		qs[i].SourceTime, qs[i].ReceivedAt = at, at
	}
	if err = w.f.archive.SaveQuotes(ctx, qs, at); err != nil {
		t.Fatal(err)
	}
	if _, err = w.f.accounts.ObserveReplay(ctx, w.f.venue); err != nil {
		t.Fatal(err)
	}
}

func (w operatingWindow) reader(t *testing.T, ctx context.Context) *exec.Cmd {
	t.Helper()
	c := w.f.cmd(ctx, "reconcile-replay", w.f.socket, w.f.runtime)
	var log bytes.Buffer
	c.Stderr = &log
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if c.ProcessState == nil {
			_ = c.Process.Signal(syscall.SIGTERM)
			_ = c.Wait()
		}
		if t.Failed() && log.Len() > 0 {
			t.Log(log.String())
		}
	})
	return c
}

func (w operatingWindow) approve(t *testing.T, ctx context.Context, client consoleClient) (store.Intent, proposal.Version) {
	t.Helper()
	f, p := w.f, w.plan.Order
	// Establish opening balances using the independent book before the owner acts.
	inv, err := f.venue.Inventory(ctx)
	if err != nil || inv.Scope != f.venue.Scope() || len(inv.OpenOrders) != 0 || len(inv.ClosedOrders) != 0 {
		t.Fatal(inv, err)
	}
	f.fresh(t)
	st, err := f.accounts.Current(ctx)
	if err != nil || (ledger.Snapshot{Balances: st.Snapshot.Balances}).BusinessHash() != (ledger.Snapshot{Balances: inv.Balances}).BusinessHash() {
		t.Fatal("opening balances", err)
	}
	rules, err := proposal.ReplayRules(p.Symbol)
	if err != nil {
		t.Fatal(err)
	}
	book := store.Proposals{Pool: f.archive.Pool}
	v, err := book.Create(ctx, f.binding, "bounded-manual", proposal.Draft{Symbol: p.Symbol, Side: p.Side, LimitPrice: p.Price, Quantity: p.Quantity}, rules)
	if err != nil {
		t.Fatal(err)
	}
	gross, err := v.Payload.GrossNotional()
	if err != nil || gross != p.Notional || v.Payload.Binding != f.binding || v.Payload.OrderType != p.Type || v.Payload.TimeInForce != p.TIF || v.Payload.LimitPrice != p.Price || v.Payload.Quantity != p.Quantity {
		t.Fatal("unapproved terms", v, err)
	}
	var receipt store.ConsoleReceipt
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}
	client.check(t, "POST", "/api/proposals/"+v.Payload.ProposalID+"/approve", store.ConsoleAction{Key: "bounded-approve", Number: v.Payload.Version, Hash: v.PayloadHash}, 200, &receipt)
	if receipt.Intent == nil || receipt.Intent.State != "READY" || receipt.Intent.ClientOrderID == "" {
		t.Fatal(receipt)
	}
	w.log(t, "approved", map[string]any{"terms": v, "intent": receipt.Intent, "gross_usdt": gross})
	return *receipt.Intent, v
}

func (w operatingWindow) send(t *testing.T, ctx context.Context, v *operatingVenue, intent store.Intent, cfg store.ReplaySenderConfig) {
	t.Helper()
	s, err := store.OpenReplaySender(ctx, cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var event int64
	if err = w.f.archive.Pool.QueryRow(ctx, "SELECT event_id FROM outbox WHERE intent_id=$1", intent.ID).Scan(&event); err != nil {
		t.Fatal(err)
	}
	result, err := s.Wake(ctx, event)
	row := w.order(t)
	if !errors.Is(err, broker.ErrOutcomeUnknown) || result.State != "SUBMISSION_UNKNOWN" || result.ClientOrderID != intent.ClientOrderID || row.ReservedAmount != w.plan.Order.Hold || v.submits.Load() != 1 {
		t.Fatal(result, row, err)
	}
	w.log(t, "unknown", row)
	waitStream(t, ctx, "query existing client order", func() bool {
		r, err := s.LookupUnknown(ctx, event)
		if errors.Is(err, store.ErrLookupNotDue) || errors.Is(err, broker.ErrOrderNotFound) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		return r.State == "ACKNOWLEDGED" && r.ClientOrderID == intent.ClientOrderID
	})
	row = w.order(t)
	if row.ExternalOrderID <= 0 || row.ReservedAmount != w.plan.Order.Hold {
		t.Fatal(row)
	}
	v.ref = broker.OrderRef{Symbol: row.Symbol, OrderID: row.ExternalOrderID}
	w.inventory(t, ctx)
}

func (w operatingWindow) faultReader(t *testing.T, ctx context.Context, v *operatingVenue) {
	t.Helper()
	f, p := w.f, w.plan.Order
	worker := w.reader(t, ctx)
	waitStream(t, ctx, "initial subscription", func() bool { s := w.stream(t); return s != nil && s.State == "CONNECTED" })
	before := w.stream(t)
	f.book.SetStreamAvailable(false)
	defer f.book.SetStreamAvailable(true)
	waitStream(t, ctx, "disconnect", func() bool { s := w.stream(t); return s.State == "DISCONNECTED" && s.Failures > before.Failures })
	w.log(t, "disconnected", w.stream(t))
	fill, err := f.book.FillAt(ctx, v.ref, p.Fill, p.FillPrice, p.Fee, "USDT", time.Now().UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	waitStream(t, ctx, "independent read of offline fill", func() bool { return w.order(t).BookedQuantity == p.Fill })
	st := w.stream(t)
	row := w.order(t)
	if st.State != "DISCONNECTED" || row.ReservedAmount != p.Hold {
		t.Fatal(st, row)
	}
	w.log(t, "offline_fill", map[string]any{"fill": fill, "order": row, "stream": st.State})
	w.inventory(t, ctx)
	waitStream(t, ctx, "remaining hold after fresh observation", func() bool { return w.order(t).ReservedAmount == p.Remaining })
	f.book.SetStreamAvailable(true)
	waitStream(t, ctx, "reconnected", func() bool { s := w.stream(t); return s.State == "CONNECTED" && s.Connections > before.Connections })
	reconnected := w.stream(t)
	w.log(t, "reconnected", reconnected)
	if err = worker.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var ex *exec.ExitError
	if err := worker.Wait(); !errors.As(err, &ex) || ex.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("reader exit", err)
	}
	resumed := w.reader(t, ctx)
	waitStream(t, ctx, "replacement subscribed", func() bool {
		s := w.stream(t)
		return s.State == "CONNECTED" && s.Connections > reconnected.Connections
	})
	row = w.order(t)
	if row.ExternalOrderID != v.ref.OrderID || row.IntentState != "ACKNOWLEDGED" || row.ReservedAmount != p.Remaining || resumed.Process.Pid == worker.Process.Pid {
		t.Fatal(row)
	}
	w.log(t, "reader_restarted", map[string]any{"before_pid": worker.Process.Pid, "after_pid": resumed.Process.Pid, "signal": "SIGKILL", "stream": w.stream(t), "order": row})
	if err = resumed.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err = resumed.Wait(); err != nil {
		t.Fatal(err)
	}
}

func (w operatingWindow) trade(t *testing.T, ctx context.Context, stop context.CancelCauseFunc, client consoleClient) *exec.Cmd {
	t.Helper()
	intent, terms := w.approve(t, ctx, client)
	p, f := w.plan.Order, w.f
	v := &operatingVenue{countedVenue: f.venue, window: ctx, stop: stop, allowed: broker.LimitOrder{ClientOrderID: intent.ClientOrderID, Symbol: p.Symbol, Side: p.Side, Type: p.Type, TimeInForce: p.TIF, Price: p.Price, Quantity: p.Quantity}}
	cfg := store.ReplaySenderConfig{Accounts: f.accounts, RuntimeDir: f.runtime, Rules: proposal.ReplayRules}
	w.send(t, ctx, v, intent, cfg)
	w.faultReader(t, ctx, v)
	w.inventory(t, ctx)
	s, err := store.OpenReplaySender(ctx, cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	row := w.order(t)
	if row.ExternalOrderID != v.ref.OrderID || row.IntentState != "ACKNOWLEDGED" || row.ReservedAmount != p.Remaining {
		t.Fatal("cancel requires a known order", row)
	}
	if err = ctx.Err(); err != nil {
		t.Fatal(err)
	}
	var receipt store.ConsoleReceipt
	client.check(t, "POST", fmt.Sprintf("/api/orders/%d/cancel", intent.ID), store.ConsoleAction{Key: "bounded-cancel", Expected: "ACKNOWLEDGED"}, 200, &receipt)
	q, err := s.NextCancel(ctx)
	if err != nil || receipt.Cancel == nil || receipt.Cancel.ID != q.ID || q.State != "CONFIRMED" || w.order(t).ReservedAmount != p.Remaining {
		t.Fatal("cancel must retain the hold until reconciliation", receipt, q, err)
	}
	waitStream(t, ctx, "reconciled release", func() bool {
		w.inventory(t, ctx)
		if _, err := s.ReconcileStartup(ctx); err != nil {
			t.Fatal(err)
		}
		return w.order(t).ReservedAmount == "0"
	})
	row = w.order(t)
	inv, err := v.Inventory(ctx)
	if err != nil || len(inv.OpenOrders) != 0 || len(inv.ClosedOrders) != 1 || len(inv.Fills) != 1 {
		t.Fatal(inv, err)
	}
	ex := inv.ClosedOrders[0]
	fill := inv.Fills[0]
	if fill.Scope != v.Scope() || fill.OrderID != ex.ID || fill.Symbol != p.Symbol || fill.Price != p.FillPrice || fill.Quantity != p.Fill || fill.Commission != p.Fee || fill.CommissionAsset != "USDT" {
		t.Fatal("venue fill differs from frozen terms", fill)
	}
	fills, err := f.accounts.Fills(ctx)
	if err != nil || fills.Total != 1 || len(fills.Postings) != 2 || fills.Postings[0].Asset != "BTC" || fills.Postings[0].Delta != p.Fill || fills.Postings[1].Asset != "USDT" || fills.Postings[1].Delta != "-30.03" ||
		ex.ClientOrderID != intent.ClientOrderID || ex.Scope != v.Scope() || ex.ID != v.ref.OrderID || ex.Symbol != p.Symbol || ex.Price != p.Price || ex.Side != p.Side || ex.Type != p.Type || ex.TimeInForce != p.TIF || ex.Quantity != p.Quantity || ex.Executed != p.Fill || ex.Status != "CANCELED" ||
		row.ReleasedAmount != p.Remaining || row.ReleaseCheckID <= 0 || row.CancelState != "CONFIRMED" || v.submits.Load() != 1 || v.cancels.Load() != 1 {
		t.Fatal(ex, row, fills, err)
	}
	w.log(t, "order_closed", map[string]any{"order": row, "venue_order": ex, "fill": inv.Fills[0], "postings": fills.Postings, "approved_hash": terms.PayloadHash, "active_submits": v.submits.Load(), "active_cancels": v.cancels.Load()})
	s.Close()
	// A read-only subscription and the operator HTTP server stay live during the observation tail.
	prev := w.stream(t)
	tail := w.reader(t, t.Context())
	waitStream(t, ctx, "tail reader connected", func() bool { r := w.stream(t); return r.State == "CONNECTED" && r.Connections > prev.Connections })
	return tail
}

func TestBoundedOrderGuard(t *testing.T) {
	order := broker.LimitOrder{Symbol: "BTCUSDT", Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "60050", Quantity: "0.001", ClientOrderID: "approved"}
	for _, scenario := range []string{"changed_price", "reused_submit", "unknown_cancel", "reused_cancel", "closed_window"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, stop := context.WithCancelCause(t.Context())
			defer stop(nil)
			v := &operatingVenue{countedVenue: &countedVenue{}, allowed: order, window: ctx, stop: stop}
			ref := broker.OrderRef{Symbol: order.Symbol, OrderID: 1}
			var err error
			switch scenario {
			case "changed_price":
				o := order
				o.Price = "60051"
				_, err = v.Submit(ctx, o)
			case "reused_submit":
				v.submitted.Store(true)
				_, err = v.Submit(ctx, order)
			case "unknown_cancel":
				_, err = v.Cancel(ctx, ref)
			case "reused_cancel":
				v.ref = ref
				v.cancelled.Store(true)
				_, err = v.Cancel(ctx, ref)
			case "closed_window":
				stop(context.DeadlineExceeded)
				_, err = v.Submit(t.Context(), order)
			}
			if err == nil || context.Cause(ctx) == nil || v.submits.Load() != 0 || v.cancels.Load() != 0 {
				t.Fatal("guard failed", err)
			}
		})
	}
}

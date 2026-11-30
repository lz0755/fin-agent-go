//go:build integration

package integration

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func requestCancel(t *testing.T, f senderFixture, key string) store.CancelRequest {
	t.Helper()
	f.a.book.Now = f.cfg.Now
	r, err := f.a.book.RequestReplayCancel(t.Context(), f.a.b, f.intent.ID, key)
	if err != nil || r.ID < 1 || r.IntentID != f.intent.ID {
		t.Fatal(r, err)
	}
	return r
}

func orderReport(t *testing.T, f senderFixture) store.ReplayOrder {
	t.Helper()
	r, err := f.a.accounts.Orders(t.Context())
	if err != nil || r.Account != f.a.b.AccountID || r.Epoch != f.a.b.Epoch {
		t.Fatal(r, err)
	}
	for _, o := range r.Recent {
		if o.IntentID == f.intent.ID {
			return o
		}
	}
	t.Fatal("missing original intent", r)
	return store.ReplayOrder{}
}

func cancelCounts(t *testing.T, f senderFixture, cancels int, fills int64) {
	t.Helper()
	got, err := f.exchange.Counts(t.Context())
	if err != nil || got.CancelReceipts != cancels || got.SubmitReceipts != 1 || f.venue.submits.Load() != 1 || got.ExternalOrders != 1 || got.Fills != fills {
		t.Fatal(got, err)
	}
}

type racingCancel struct {
	store.ReplayOrderClient
	write func(context.Context, broker.OrderRef) (broker.ExternalOrder, error)
}

func (v racingCancel) Cancel(ctx context.Context, ref broker.OrderRef) (broker.ExternalOrder, error) {
	return v.write(ctx, ref)
}

func TestReplayCancelRacingPartialAndFees(t *testing.T) {
	for _, tc := range []struct{ side, start, afterFirst, residual, fee, asset, cash, btc string }{
		{"BUY", "60.06", "40.04", "30.03", "0.03", "USDT", "-30.03", "0.3"},
		{"SELL", "1", "0.8", "0.7", "0", "BTC", "29.97", "-0.3"},
	} {
		t.Run(tc.side, func(t *testing.T) {
			ctx := t.Context()
			f := newSenderFixture(t, tc.side, fakebroker.Script{})
			ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
			venue := racingCancel{f.venue, func(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
				if r != ref {
					t.Fatal(r)
				}
				// One additional execution wins the venue row lock while the cancellation is already in flight.
				if _, err := f.exchange.FillAt(ctx, r, "0.1", "100", "0.01", "USDT", f.clock.Add(1)); err != nil {
					t.Fatal(err)
				}
				return f.venue.Cancel(ctx, r)
			}}
			s, err := store.OpenReplaySender(ctx, f.cfg, venue)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			fillSubmit(t, f, s)
			if _, err = f.exchange.FillAt(ctx, ref, "0.2", "100", "0.02", "USDT", f.clock.Add(1)); err != nil {
				t.Fatal(err)
			}
			observeInventory(t, &f)
			fillCheck(t, s, "FILLS_RECONCILED")
			o := orderReport(t, f)
			if o.CancelState != "NONE" || o.ReservedAmount != tc.afterFirst || o.BookedQuantity != "0.2" {
				t.Fatal(o)
			}
			q := requestCancel(t, f, "manual-1")
			done, err := s.NextCancel(ctx)
			if err != nil || done.ID != q.ID || done.State != "CONFIRMED" || done.Reason != "CANCEL_ACK" {
				t.Fatal(done, err)
			}
			if o = orderReport(t, f); o.ReservedAmount != tc.afterFirst || o.ReleasedAmount != "" {
				t.Fatal(o)
			}
			// A subsequent venue fill loses to cancellation. Replaying either notification must not post a third trade.
			if _, err = f.exchange.FillAt(ctx, ref, "0.1", "100", "0.01", "USDT", f.clock.Add(1)); err == nil {
				t.Fatal("filled canceled order")
			}
			if err = f.exchange.Redeliver(ctx, 2); err != nil {
				t.Fatal(err)
			}
			fillCheck(t, s, "ACCOUNT_DIFFERENCE")
			r := filledReport(t, f, 2)
			if r.Postings[0].Delta != tc.btc || r.Postings[1].Delta != tc.cash || r.Recent[0].ReservedAmount != tc.afterFirst {
				t.Fatal(r)
			}
			observeInventory(t, &f)
			if _, err = s.SyncDeliveries(ctx); err != nil {
				t.Fatal(err)
			}
			fillCheck(t, s, "FILLS_RECONCILED")
			o = orderReport(t, f)
			if o.IntentState != "ACKNOWLEDGED" || o.ExternalStatus != "CANCELED" || o.ReservedAmount != "0" || o.ReleaseAsset != tc.asset || o.ReleasedAmount != tc.residual || o.BookedQuantity != "0.3" {
				t.Fatal(o)
			}
			var settled, previous, remaining, fee string
			err = f.a.book.Pool.QueryRow(ctx, `SELECT trim_scale(f.settled_quantity)::text,trim_scale(f.previous_amount)::text,trim_scale(f.remaining_amount)::text,trim_scale(z.fee_buffer_usdt)::text
                FROM replay_fill_settlements f JOIN replay_terminal_releases z USING(intent_id) WHERE f.intent_id=$1 ORDER BY f.settled_quantity DESC LIMIT 1`, f.intent.ID).Scan(&settled, &previous, &remaining, &fee)
			if err != nil || settled != "0.3" || previous != tc.afterFirst || remaining != tc.residual || fee != tc.fee {
				t.Fatal(settled, previous, remaining, fee, err)
			}
			if replay := requestCancel(t, f, "manual-1"); replay != done {
				t.Fatal(replay, done)
			}
			if _, err = s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
				t.Fatal(err)
			}
			cancelCounts(t, f, 1, 2)
			if f.venue.cancels.Load() != 1 {
				t.Fatal("cancel calls", f.venue.cancels.Load())
			}
			// Free assets must now support a fresh operator proposal. This also exercises the missing-hold proof in risk.
			f.a.book.Now = f.cfg.Now
			if tc.side == "BUY" {
				f.a.expectDecision(t, f.a.create(t, "after-cancel-sale", atPar("SELL", "0.2")), risk.Allow)
			} else {
				f.a.expectDecision(t, f.a.create(t, "after-cancel-buy", atPar("BUY", "0.1")), risk.Allow)
			}
			t.Logf("side=%s initial=%s partial=%s booked=0.3 net_btc=%s net_usdt=%s terminal_release=%s_%s buffered_fee_released=%s cancel_receipts=1 final_held=0", tc.side, tc.start, tc.afterFirst, tc.btc, tc.cash, tc.residual, tc.asset, tc.fee)
		})
	}
}

func TestReplayCancelKnownOrderWithStaleInputs(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{Cancels: []string{fakebroker.Reject, fakebroker.DropReply}})
	ctx := t.Context()
	f.a.book.Now = f.cfg.Now
	if _, err := f.a.book.RequestReplayCancel(ctx, f.a.b, f.intent.ID, "early"); !errors.Is(err, store.ErrOrderNotOpen) {
		t.Fatal(err)
	}
	s := f.open(t)
	fillSubmit(t, f, s)
	for _, alter := range []func(*proposal.Binding){func(b *proposal.Binding) { b.OwnerID = "someone" }, func(b *proposal.Binding) { b.Epoch++ }, func(b *proposal.Binding) { b.AccountID = "another" }} {
		b := f.a.b
		alter(&b)
		if _, err := f.a.book.RequestReplayCancel(ctx, b, f.intent.ID, "wrong-scope"); !errors.Is(err, evidence.ErrScope) {
			t.Fatal(err)
		}
	}
	f.clock.Add(evidence.FreshMillis + 120000)
	var wg sync.WaitGroup
	ids := make(chan int64, 12)
	for range cap(ids) {
		wg.Go(func() {
			r, err := f.a.book.RequestReplayCancel(ctx, f.a.b, f.intent.ID, "first")
			if err != nil {
				t.Error(err)
				return
			}
			ids <- r.ID
		})
	}
	wg.Wait()
	close(ids)
	q := requestCancel(t, f, "first")
	for id := range ids {
		if id != q.ID {
			t.Fatal(id, q)
		}
	}
	if _, err := f.a.book.RequestReplayCancel(ctx, f.a.b, f.intent.ID, "duplicate"); !errors.Is(err, store.ErrCancelPending) {
		t.Fatal(err)
	}
	got, err := s.NextCancel(ctx)
	if err != nil || got.ID != q.ID || got.State != "REJECTED" || requestCancel(t, f, "first") != got {
		t.Fatal(got, err)
	}
	if _, err = s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
		t.Fatal(err)
	}
	if o := orderReport(t, f); o.ReservedAmount != "60.06" || o.ExternalStatus != "NEW" {
		t.Fatal(o)
	}
	q = requestCancel(t, f, "second")
	got, err = s.NextCancel(ctx)
	if err != nil || got.ID != q.ID || got.State != "UNKNOWN" {
		t.Fatal(got, err)
	}
	if _, err = f.a.book.RequestReplayCancel(ctx, f.a.b, f.intent.ID, "unknown-retry"); !errors.Is(err, store.ErrCancelPending) {
		t.Fatal(err)
	}
	if o := orderReport(t, f); o.ReservedAmount != "60.06" || o.ReleasedAmount != "" {
		t.Fatal(o)
	}
	fillCheck(t, s, "ACCOUNT_NOT_FRESH")
	if o := orderReport(t, f); o.CancelState != "CONFIRMED" || o.CancelReason != "INVENTORY_CANCELED" || o.ReservedAmount != "60.06" {
		t.Fatal(o)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "ORDERS_RECONCILED")
	if o := orderReport(t, f); o.ReleasedAmount != "60.06" || o.ReservedAmount != "0" {
		t.Fatal(o)
	}
	for range 3 {
		if _, err = s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
			t.Fatal(err)
		}
	}
	cancelCounts(t, f, 2, 0)
	if f.venue.cancels.Load() != 2 {
		t.Fatal("cancel calls", f.venue.cancels.Load())
	}
	t.Log("concurrent_same_key=12 definitive_reject=1 deliberate_new_key=1 lost_reply=UNKNOWN authoritative_cancel=CONFIRMED stale_hold=60.06 new_snapshot_hold=0 cancel_receipts=2")
}

func TestReplayCancelFullFillWins(t *testing.T) {
	ctx := t.Context()
	for _, queued := range []bool{false, true} {
		name := "fill_during_write"
		if queued {
			name = "fill_before_claim"
		}
		t.Run(name, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
			fill := func() {
				if _, err := f.exchange.FillAt(ctx, ref, "0.6", "99", "0.0594", "USDT", f.clock.Add(1)); err != nil {
					t.Fatal(err)
				}
			}
			v := racingCancel{f.venue, func(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
				fill()
				return f.venue.Cancel(ctx, r)
			}}
			s, err := store.OpenReplaySender(ctx, f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			fillSubmit(t, f, s)
			requestCancel(t, f, "race")
			receipts := 1
			if queued {
				fill()
				fillCheck(t, s, "ACCOUNT_DIFFERENCE")
				receipts = 0
			}
			r, err := s.NextCancel(ctx)
			if queued {
				if !errors.Is(err, store.ErrNoCancelDue) {
					t.Fatal(r, err)
				}
			} else if err != nil || r.State != "REJECTED" {
				t.Fatal(r, err)
			}
			observeInventory(t, &f)
			fillCheck(t, s, "FILLS_RECONCILED")
			o := orderReport(t, f)
			if o.CancelState != "REJECTED" || o.ExternalStatus != "FILLED" || o.BookedQuantity != "0.6" || o.ReleasedAmount != "" || o.ReservedAmount != "0" {
				t.Fatal(o)
			}
			cancelCounts(t, f, receipts, 1)
			t.Logf("fill=0.6 fee=0.0594_USDT cancel_receipts=%d cancel_state=REJECTED fill_settlement_only=true", receipts)
		})
	}
}

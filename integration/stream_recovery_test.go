//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func runStreamWorker(t *testing.T, ctx context.Context, s *store.ReplaySender) func() error {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() { result <- s.RunReconciliation(ctx) }()
	stop := sync.OnceValue(func() error { cancel(); return <-result })
	t.Cleanup(func() { stop(); s.Close() })
	return stop
}

type reconnectVenue struct {
	*countedVenue
	connected      atomic.Int32
	inventoryDown  atomic.Bool
	recoveredReads atomic.Int32
}

func (v *reconnectVenue) Watch(ctx context.Context, recv func(broker.ReplayStreamFrame) error) error {
	return v.Client.Watch(ctx, func(f broker.ReplayStreamFrame) error {
		if f.Kind == "READY" && v.connected.Add(1) == 2 {
			v.inventoryDown.Store(false)
		}
		return recv(f)
	})
}
func (v *reconnectVenue) Inventory(ctx context.Context) (broker.ReplayInventory, error) {
	if v.inventoryDown.Load() {
		return broker.ReplayInventory{}, broker.ErrUnavailable
	}
	if v.connected.Load() >= 2 {
		v.recoveredReads.Add(1)
	}
	return v.Client.Inventory(ctx)
}

func TestReplayStreamReconnectWithoutNotifications(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := newSenderFixture(t, "BUY", fakebroker.Script{WithholdEvents: []int64{2}})
	v := &reconnectVenue{countedVenue: f.venue}
	s, err := store.OpenReplaySender(ctx, f.cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	fillSubmit(t, f, s)
	observeInventory(t, &f)
	stop := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "initial subscription", func() bool {
		r := streamReport(t, f)
		return r.Stream != nil && r.Stream.State == "CONNECTED" && r.Startup.Result == "CONSISTENT" && streamCursor(t, f).Cursor == 1
	})
	v.inventoryDown.Store(true)
	f.exchange.SetStreamAvailable(false)
	waitStream(t, ctx, "both independent paths down", func() bool {
		r := streamReport(t, f)
		return r.Stream.State == "DISCONNECTED" && r.Startup.Result == "INVENTORY_UNAVAILABLE"
	})
	if _, err = f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "99", "0.0594", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	waitStream(t, ctx, "fresh account snapshot cannot substitute for missing exchange evidence", func() bool {
		r := streamReport(t, f)
		return r.Startup.SnapshotAt == f.a.snapshot.ObservedAt && r.Startup.Result == "INVENTORY_UNAVAILABLE"
	})
	if r := streamCursor(t, f); r.Total != 0 || f.rows(t).held != "60.06" {
		t.Fatal(r, f.rows(t))
	}
	// The independently queried HTTP inventory can succeed only after the second real WebSocket greeting.
	f.exchange.SetStreamAvailable(true)
	waitStream(t, ctx, "reconnect fills missing terminal without a notification", func() bool {
		r := streamCursor(t, f)
		return r.Total == 1 && r.Recent[0].ReservedAmount == "0" && streamReport(t, f).Startup.Result == "FILLS_RECONCILED"
	})
	r := filledReport(t, f, 1)
	stats, err := f.exchange.Counts(ctx)
	if err != nil || v.connected.Load() != 2 || v.recoveredReads.Load() < 1 || stats.Events != 2 || stats.Deliveries != 1 || r.Cursor != 1 || r.Events != 1 || r.Recent[0].SettledQuantity != "0.6" ||
		r.Postings[0].Delta != "0.6" || r.Postings[1].Delta != "-59.4594" {
		t.Fatal(r, stats, v.recoveredReads.Load(), err)
	}
	if err = stop(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelCounts(t, f, 0, 1)
	t.Logf("same_process_reconnects=1 attempts_when_both_down=0_bookings original_hold=60.06 post_handshake_HTTP_reads=%d no_notifications_after_disconnect=true original_cursor=final_cursor=1 terminal=FILLED recovered_fee_USDT=0.0594 settled_hold=0 submits=1 orders=1", v.recoveredReads.Load())
}

type callbackVenue struct {
	*countedVenue
	watch func(context.Context, func(broker.ReplayStreamFrame) error) error
}

func (v callbackVenue) Watch(ctx context.Context, receive func(broker.ReplayStreamFrame) error) error {
	return v.watch(ctx, receive)
}

func TestReplayStreamOldCallbackAfterEpochChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	paused, release := make(chan struct{}), make(chan struct{})
	v := callbackVenue{f.venue, func(ctx context.Context, receive func(broker.ReplayStreamFrame) error) error {
		return f.venue.Watch(ctx, func(frame broker.ReplayStreamFrame) error {
			if frame.Kind == "EVENTS" {
				close(paused)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
				}
			}
			return receive(frame)
		})
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	fillSubmit(t, f, s)
	observeInventory(t, &f)
	workerCtx, end := context.WithCancel(ctx)
	done := make(chan struct{})
	var outcome error
	go func() { defer close(done); outcome = s.RunReconciliation(workerCtx) }()
	t.Cleanup(func() { end(); <-done })
	waitStream(t, ctx, "old socket connected", func() bool { return streamCursor(t, f).Cursor == 1 && streamReport(t, f).Stream != nil })
	if _, err = f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err = f.a.book.Pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", f.a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	newer := historicalAccount(t, f.a.accounts)
	close(release)
	// Wait for the old owner to reject the delayed callback on its actual active-epoch database check.
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !errors.Is(outcome, evidence.ErrScope) {
		t.Fatal(outcome)
	}
	r, err := newer.accounts.Fills(ctx)
	if err != nil || r.Epoch == f.a.b.Epoch || r.Events != 0 || r.Cursor != 0 || r.Total != 0 {
		t.Fatal(r, err)
	}
	status, err := newer.accounts.Reconciliation(ctx)
	if err != nil || status.Stream != nil {
		t.Fatal(status, err)
	}
	var cursor, bookings int64
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT last_cursor,(SELECT count(*) FROM replay_fills) FROM replay_event_cursors WHERE epoch=$1", f.a.b.Epoch).Scan(&cursor, &bookings); err != nil || cursor != 1 || bookings != 0 {
		t.Fatal(cursor, bookings, err)
	}
	cancelCounts(t, f, 0, 1)
	t.Log("delayed_frame_scope=retired old_cursor=1 old_trade_bookings=0 new_epoch_cursor=0 new_epoch_bookings=0 new_epoch_stream_observations=0")
}

func TestReplayStreamQuarantinesConflictingBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	observeInventory(t, &f)
	if _, err := s.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()
	original, err := f.venue.Events(ctx, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	first, last := original[0], original[0]
	first.Cursor, first.Event.ID = 2, 777
	last.Cursor, last.Event.Order.Price = 3, "110"
	frame := broker.ReplayStreamFrame{Kind: "EVENTS", Scope: f.venue.Scope(), Cursor: 3, Deliveries: []broker.Delivery{first, last}}
	count := atomic.Int32{}
	v := callbackVenue{f.venue, func(ctx context.Context, receive func(broker.ReplayStreamFrame) error) error {
		if count.Add(1) > 2 {
			return f.venue.Watch(ctx, receive)
		}
		if err := receive(broker.ReplayStreamFrame{Kind: "READY", Scope: f.venue.Scope(), Cursor: 1}); err != nil {
			return err
		}
		return receive(frame)
	}}
	s, err = store.OpenReplaySender(ctx, f.cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	stop := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "two identical quarantine observations", func() bool {
		r := streamReport(t, f)
		return r.Stream != nil && r.Stream.Failures == 2 && r.Stream.Quarantined == 1
	})
	r := streamCursor(t, f)
	if r.Cursor != 1 || r.Events != 1 || r.Total != 0 || f.rows(t).held != "60.06" {
		t.Fatal(r, f.rows(t))
	}
	var raw []byte
	var reason string
	err = f.a.book.Pool.QueryRow(ctx, "SELECT reason,payload FROM replay_stream_quarantine WHERE receiver_epoch=$1", f.a.b.Epoch).Scan(&reason, &raw)
	var saved broker.ReplayStreamFrame
	if err != nil || reason != "DELIVERY_HISTORY_CONFLICT" || json.Unmarshal(raw, &saved) != nil || len(saved.Deliveries) != 2 || saved.Deliveries[0].Event.ID != 777 {
		t.Fatal(reason, string(raw), err)
	}
	waitStream(t, ctx, "clean subscription recovers using real peer", func() bool { return streamReport(t, f).Stream.State == "CONNECTED" && count.Load() >= 3 })
	if err = stop(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Log("conflicting_second_item rolled_back_first_item=777 cursor=1 received_bad_batch_twice=true distinct_quarantines=1 hold_USDT=60.06")
}

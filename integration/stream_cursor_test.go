//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayStreamOverlappingGreetingAndPage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	original := f.open(t)
	fillSubmit(t, f, original)
	observeInventory(t, &f)
	if _, err := original.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	original.Close()
	emit := make(chan struct{})
	scope := f.venue.Scope()
	v := callbackVenue{f.venue, func(ctx context.Context, recv func(broker.ReplayStreamFrame) error) error {
		// This greeting was sampled when no delivery had occurred, but the HTTP reader has already recorded cursor 1.
		if err := recv(broker.ReplayStreamFrame{Kind: "READY", Scope: scope, Cursor: 0}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-emit:
		}
		p, err := f.venue.Events(ctx, 0, 2)
		if err != nil {
			return err
		}
		if err = recv(broker.ReplayStreamFrame{Kind: "EVENTS", Scope: scope, Cursor: 2, Deliveries: p}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	end := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "delayed greeting independently anchored", func() bool {
		r := streamReport(t, f)
		return r.Stream != nil && r.Stream.State == "CONNECTED" && *r.Stream.Cursor == 0 && r.Startup.Result == "CONSISTENT"
	})
	if _, err = f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	close(emit)
	waitStream(t, ctx, "live suffix applied once", func() bool {
		r := streamCursor(t, f)
		return r.Cursor == 2 && r.Total == 1 && r.Recent[0].ReservedAmount == "40.04"
	})
	var sources string
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT string_agg(received_via,',' ORDER BY first_cursor) FROM replay_order_events WHERE epoch=$1", scope.Epoch).Scan(&sources); err != nil || sources != "HTTP,WEBSOCKET" {
		t.Fatal(sources, err)
	}
	if r := streamReport(t, f); r.Stream.Quarantined != 0 || r.Stream.Failures != 0 {
		t.Fatal(r.Stream)
	}
	if err = end(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelCounts(t, f, 0, 1)
	t.Log("greeting_cursor=0 durable_cursor=1 HTTP_anchor_matched=true overlapping_page=1,2 sources=HTTP,WEBSOCKET unique_events=2 fill_count=1 hold=40.04")
}

type missingAnchor struct{ callbackVenue }

func (v missingAnchor) Events(ctx context.Context, after int64, limit int) ([]broker.Delivery, error) {
	if after == 0 && limit == 1 {
		return []broker.Delivery{}, nil
	}
	return v.countedVenue.Events(ctx, after, limit)
}

func TestReplayStreamUnprovableCursors(t *testing.T) {
	for _, kind := range []string{"STREAM_CURSOR_REGRESSION", "STREAM_CURSOR_GAP"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			original := f.open(t)
			fillSubmit(t, f, original)
			observeInventory(t, &f)
			if _, err := original.SyncDeliveries(ctx); err != nil {
				t.Fatal(err)
			}
			original.Close()
			item, err := f.venue.Events(ctx, 0, 1)
			if err != nil {
				t.Fatal(err)
			}
			scope := f.venue.Scope()
			v := missingAnchor{callbackVenue{f.venue, func(ctx context.Context, recv func(broker.ReplayStreamFrame) error) error {
				tail := int64(0)
				if kind == "STREAM_CURSOR_GAP" {
					tail = 3
				}
				if err := recv(broker.ReplayStreamFrame{Kind: "READY", Scope: scope, Cursor: tail}); err != nil {
					return err
				}
				d := item[0]
				d.Cursor = 4
				return recv(broker.ReplayStreamFrame{Kind: "EVENTS", Scope: scope, Cursor: 4, Deliveries: []broker.Delivery{d}})
			}}}
			s, err := store.OpenReplaySender(ctx, f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			end := runStreamWorker(t, ctx, s)
			waitStream(t, ctx, "unprovable cursor quarantined", func() bool {
				r := streamReport(t, f)
				return r.Stream != nil && r.Stream.State == "QUARANTINED" && r.Stream.Reason == kind
			})
			if r := streamCursor(t, f); r.Cursor != 1 || r.Events != 1 || r.Total != 0 || f.rows(t).held != "60.06" {
				t.Fatal(r)
			}
			if err = end(); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			cancelCounts(t, f, 0, 0)
		})
	}
}

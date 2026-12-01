//go:build integration

package integration

import (
	"context"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/replayclient"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
	"golang.org/x/net/websocket"
)

func TestReplayStreamQuarantinesUnscopedWireData(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	original := f.open(t)
	fillSubmit(t, f, original)
	observeInventory(t, &f)
	if _, err := original.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	original.Close()
	scope := f.venue.Scope()
	prefix := broker.ReplayStreamFrame{Kind: "READY", Scope: scope, Cursor: 1}
	items, err := f.venue.Events(ctx, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	item := items[0]
	item.Cursor = 2
	item.Event.ID = 500
	item.Event.Order.Scope.Epoch++
	poisoned := broker.ReplayStreamFrame{Kind: "EVENTS", Scope: scope, Cursor: 2, Deliveries: []broker.Delivery{item}}
	socket := filepath.Join(t.TempDir(), "wire.sock")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	var served atomic.Int32
	server := http.Server{Handler: websocket.Handler(func(ws *websocket.Conn) {
		if served.Add(1) == 1 {
			_ = websocket.Message.Send(ws, `{"kind":"READY","cursor":1}`)
			return
		}
		if websocket.JSON.Send(ws, prefix) == nil {
			_ = websocket.JSON.Send(ws, poisoned)
		}
	})}
	go func() { _ = server.Serve(l) }()
	defer server.Close()
	bad, err := replayclient.Dial(socket, scope)
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	v := callbackVenue{f.venue, func(ctx context.Context, recv func(broker.ReplayStreamFrame) error) error {
		if attempts.Add(1) <= 2 {
			return bad.Watch(ctx, recv)
		}
		return f.venue.Watch(ctx, recv)
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	end := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "two wire faults isolated then clean reconnect", func() bool {
		r := streamReport(t, f)
		return r.Stream != nil && r.Stream.State == "CONNECTED" && r.Stream.Quarantined == 2 && r.Stream.Failures == 2 && attempts.Load() >= 3
	})
	var good bool
	err = f.a.book.Pool.QueryRow(ctx, `SELECT count(*)=2 AND count(*) FILTER (WHERE reason='STREAM_SCOPE_MISMATCH' AND NOT (convert_from(payload,'UTF8')::jsonb ? 'scope'))=1
        AND count(*) FILTER (WHERE reason='INVALID_STREAM_DELIVERY' AND convert_from(payload,'UTF8')::jsonb #>> '{deliveries,0,event,order,scope,account_epoch}'=$2)=1
        FROM replay_stream_quarantine WHERE receiver_epoch=$1`, scope.Epoch, strconv.FormatInt(scope.Epoch+1, 10)).Scan(&good)
	if err != nil || !good {
		t.Fatal(good, err)
	}
	if r := streamCursor(t, f); r.Events != 1 || r.Total != 0 || r.Cursor != 1 || f.rows(t).held != "60.06" {
		t.Fatal(r)
	}
	if err = end(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelCounts(t, f, 0, 0)
	t.Log("wire_faults=missing_envelope_scope,foreign_nested_epoch durable_quarantine=2 accepted_foreign_events=0 cursor=1 bookings=0 held=60.06 independent_HTTP_recheck=true")
}
func TestReplayStreamCancelDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	f := newSenderFixture(t, "BUY", fakebroker.Script{Cancels: []string{fakebroker.DropReply}})
	s := f.open(t)
	fillSubmit(t, f, s)
	observeInventory(t, &f)
	f.exchange.SetStreamAvailable(false)
	stop := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "initial subscription unavailable", func() bool {
		r := streamReport(t, f)
		return r.Stream != nil && r.Stream.State == "DISCONNECTED" && streamCursor(t, f).Cursor == 1
	})
	requestCancel(t, f, "while-offline")
	waitStream(t, ctx, "cancel verified independently", func() bool { return orderReport(t, f).CancelReason == "INVENTORY_CANCELED" })
	if r := orderReport(t, f); r.IntentState != "ACKNOWLEDGED" || r.ReservedAmount != "60.06" || r.ReleasedAmount != "" {
		t.Fatal(r)
	}
	observeInventory(t, &f)
	waitStream(t, ctx, "reserve released after fresh evidence", func() bool { return orderReport(t, f).ReleasedAmount == "60.06" })
	if err := stop(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelCounts(t, f, 1, 0)
	t.Log("socket_never_connected=true dropped_cancel_reply=1 authoritative_cancel=CONFIRMED release_after_new_snapshot=60.06 submit_receipts=1 cancel_receipts=1")
}

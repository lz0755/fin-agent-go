//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayStreamUpgradeWithBacklog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pool := isolatedPool(t)
	schemaThrough(t, pool, "012_replay_cancels.sql")
	a := historicalAccount(t, store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "old-" + rand.Text()})
	i, err := approveOld(t, a, "old-stream", "BUY", "0.2", "0.02")
	if err != nil {
		t.Fatal(err)
	}
	f := epochFillFixture(t, a, i)
	o, err := f.venue.Submit(ctx, broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: i.ClientOrderID, Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "100", Quantity: "0.2"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE order_intents SET state='ACKNOWLEDGED' WHERE intent_id=$1", i.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id)
        VALUES($1,'replay',$2,$3,'BTCUSDT',1)`, i.ID, a.b.AccountID, a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version,facts)
        VALUES($1,'READY','DISPATCHING','PREFLIGHT_ALLOWED',$2,2,NULL),($1,'DISPATCHING','ACKNOWLEDGED','SUBMIT_ACK',$2,3,$3::jsonb)`, i.ID, capacityAt+1, raw); err != nil {
		t.Fatal(err)
	}
	first, err := f.venue.Events(ctx, 0, 1)
	if err != nil || len(first) != 1 {
		t.Fatal(first, err)
	}
	raw, err = json.Marshal(first[0].Event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO replay_order_events(epoch,event_id,first_cursor,received_at,payload) VALUES($1,1,1,$2,$3::jsonb)`, a.b.Epoch, capacityAt+2, raw); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "INSERT INTO replay_event_cursors VALUES($1,1)", a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	for range 103 {
		if err = f.exchange.Redeliver(ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.1", "99", "0.0099", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	for range 2 {
		if err = store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	if r := streamCursor(t, f); r.Total != 0 || r.Cursor != 1 || r.Events != 1 || streamReport(t, f).Stream != nil {
		t.Fatal(r)
	}
	var same bool
	if err = pool.QueryRow(ctx, "SELECT payload=$2::jsonb AND first_cursor=1 AND received_via='HTTP' FROM replay_order_events WHERE epoch=$1", a.b.Epoch, raw).Scan(&same); err != nil || !same {
		t.Fatal(same, err)
	}
	s := f.open(t)
	stop := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "recovered more than 100 deliveries", func() bool {
		r := streamCursor(t, f)
		q := streamReport(t, f)
		return r.Cursor == 105 && q.Stream != nil && q.Stream.Connections == 1
	})
	r := streamCursor(t, f)
	if r.Total != 1 || r.Events != 2 || r.Postings[1].Delta != "-9.9099" || r.Recent[0].ReservedAmount != "10.01" {
		t.Fatal(r)
	}
	if err = stop(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelCounts(t, f, 0, 1)
	t.Log("012_to_013=applied_twice initial_cursor=1 backlog=104 end_cursor=105 distinct_order_events=2 booked_trades=1 original_http_event_preserved=true remaining_hold=10.01")
}

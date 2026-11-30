//go:build integration

package integration

import (
	"crypto/rand"
	"encoding/json"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayCancelUpgradeExistingHalt(t *testing.T) {
	ctx, pool := t.Context(), isolatedPool(t)
	schemaThrough(t, pool, "011_replay_fills.sql")
	var active senderFixture
	for _, tc := range []struct {
		name, side string
		archive    bool
	}{{"active-buy", "BUY", false}, {"active-sale", "SELL", false}, {"archived-buy", "BUY", true}} {
		ac := store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "old-" + rand.Text()}
		a := historicalAccount(t, ac)
		fee := "0.02"
		if tc.side == "SELL" {
			fee = "0"
		}
		i, err := approveOld(t, a, tc.name, tc.side, "0.2", fee)
		if err != nil {
			t.Fatal(err)
		}
		f := epochFillFixture(t, a, i)
		order, err := f.venue.Submit(ctx, broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: i.ClientOrderID, Side: tc.side, Type: "LIMIT", TimeInForce: "GTC", Price: "100", Quantity: "0.2"})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(order)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, "UPDATE order_intents SET state='ACKNOWLEDGED' WHERE intent_id=$1", i.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id) VALUES($1,'replay',$2,$3,'BTCUSDT',$4)`, i.ID, a.b.AccountID, a.b.Epoch, order.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, `INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version,facts)
            VALUES($1,'READY','DISPATCHING','PREFLIGHT_ALLOWED',$2,2,NULL),($1,'DISPATCHING','ACKNOWLEDGED','SUBMIT_ACK',$2,3,$3::jsonb)`, i.ID, capacityAt+1, raw); err != nil {
			t.Fatal(err)
		}
		if view := a.mark(t, capacityAt+2, "49", false); view.Drawdown.HaltAt != capacityAt+2 {
			t.Fatal(view)
		}
		if tc.archive {
			if _, err = pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", a.b.Epoch); err != nil {
				t.Fatal(err)
			}
		}
		if tc.name == "active-buy" {
			active = f
		}
	}
	for range 2 {
		if err := store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	var id, at int64
	var n int
	if err := pool.QueryRow(ctx, "SELECT intent_id,requested_at,count(*) OVER() FROM replay_cancel_requests").Scan(&id, &at, &n); err != nil || id != active.intent.ID || at != capacityAt+2 || n != 1 {
		t.Fatal(id, at, n, err)
	}
	if o := orderReport(t, active); o.Origin != "DRAWDOWN" || o.ReservedAmount != "20.02" || o.ReleasedAmount != "" {
		t.Fatal(o)
	}
	cancelCounts(t, active, 0, 0)
	s := active.open(t)
	if done, err := s.NextCancel(ctx); err != nil || done.State != "CONFIRMED" {
		t.Fatal(done, err)
	}
	observeInventory(t, &active)
	fillCheck(t, s, "ORDERS_RECONCILED")
	if o := orderReport(t, active); o.ReleasedAmount != "20.02" || o.IntentState != "ACKNOWLEDGED" {
		t.Fatal(o)
	}
	cancelCounts(t, active, 1, 0)
	t.Log("upgrade=011 migrations=2 archived_buys_queued=0 active_sells_queued=0 active_halted_buys_queued=1 packets_during_migration=0 post_check_residual=20.02_USDT")
}

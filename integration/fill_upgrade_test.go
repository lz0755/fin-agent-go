//go:build integration

package integration

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func epochFillFixture(t *testing.T, a capacityAccount, i store.Intent) senderFixture {
	t.Helper()
	ctx := t.Context()
	scope := broker.Scope{Venue: config.Replay.Venue(), AccountID: a.b.AccountID, Epoch: a.b.Epoch}
	b, err := fakebroker.Open(ctx, exchangeDB(t), scope, fakebroker.Script{})
	if err != nil {
		t.Fatal(err)
	}
	if err = b.SetOpeningBalances(ctx, a.snapshot.Balances); err != nil {
		t.Fatal(err)
	}
	c, socket, _ := listenBook(t, b, scope)
	clock := new(atomic.Int64)
	clock.Store(capacityAt + 1000)
	cfg := store.ReplaySenderConfig{Accounts: a.accounts, RuntimeDir: t.TempDir(), Now: func() time.Time { return time.UnixMilli(clock.Load()) }, Rules: replayRules(a.rules)}
	return senderFixture{a: a, cfg: cfg, exchange: b, venue: &countedVenue{Client: c}, socket: socket, intent: i, clock: clock}
}

func TestReplayFillUpgradeAndEpochReuse(t *testing.T) {
	ctx, pool := t.Context(), isolatedPool(t)
	schemaThrough(t, pool, "010_replay_reconciliation.sql")
	accounts := store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "old-" + rand.Text()}
	a := historicalAccount(t, accounts)
	i, err := approveOld(t, a, "archived-buy", "BUY", "0.2", "0.02")
	if err != nil {
		t.Fatal(err)
	}
	f := epochFillFixture(t, a, i)
	limit := broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: i.ClientOrderID, Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "100", Quantity: "0.2"}
	order, err := f.venue.Submit(ctx, limit)
	if err != nil {
		t.Fatal(err)
	}
	// Persist the rows that a 010 sender left before per-trade accounting existed.
	raw, _ := json.Marshal(order)
	if _, err = pool.Exec(ctx, "UPDATE order_intents SET state='ACKNOWLEDGED' WHERE intent_id=$1", i.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version,facts)
        VALUES($1,'READY','DISPATCHING','PREFLIGHT_ALLOWED',$2,2,NULL),($1,'DISPATCHING','ACKNOWLEDGED','BROKER_CONFIRMED',$2,3,$3::jsonb)`, i.ID, capacityAt+1, raw); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id)
        VALUES($1,'replay',$2,$3,'BTCUSDT',1)`, i.ID, a.b.AccountID, a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
	// Historical fixture format has no source timestamp and uses a zero USDT fee.
	if _, err = f.exchange.Fill(ctx, ref, "0.2", "99"); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	for range 2 {
		if err = store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	filledReport(t, f, 0)
	s := f.open(t)
	startupResult(t, f, "FILLS_RECONCILED")
	r := filledReport(t, f, 1)
	if r.Recent[0].TradeTime != 0 || r.Recent[0].TradeID != 1 || r.Recent[0].SettledQuantity != "0.2" || r.Recent[0].ReservedAmount != "0" {
		t.Fatal(r)
	}
	var pgErr *pgconn.PgError
	if _, err = pool.Exec(ctx, "UPDATE replay_fills SET commission=1 WHERE epoch=$1", a.b.Epoch); !errors.As(err, &pgErr) || pgErr.Code != "55000" {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	newer := historicalAccount(t, accounts)
	if _, err = s.ReconcileStartup(ctx); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	s.Close()
	intent := newer.expectDecision(t, newer.create(t, "new-buy", atPar("BUY", "0.1")), risk.Allow)
	next := epochFillFixture(t, newer, intent)
	s = next.open(t)
	fillSubmit(t, next, s)
	if _, err = next.exchange.FillAt(ctx, ref, "0.1", "98", "0.0098", "USDT", next.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &next)
	fillCheck(t, s, "FILLS_RECONCILED")
	r = filledReport(t, next, 1)
	var count int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM replay_fills WHERE symbol='BTCUSDT' AND trade_id=1 AND external_order_id=1").Scan(&count); err != nil || count != 2 || r.Epoch == a.b.Epoch || r.Recent[0].IntentID == i.ID || r.Recent[0].Price != "98" {
		t.Fatal(count, r, err)
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil || stats.SubmitReceipts != 1 || stats.ExternalOrders != 1 || stats.LookupReceipts != 0 {
		t.Fatal(stats, err)
	}
	t.Log("upgrade=010 applied_twice=true fabricated_fills_after_migration=0 archived_trade_time=null trade_id=1 external_order_id=1 epochs=2 historical_bookings=2 active_report_trades=1 extra_submits_on_reconcile=0")
}

func TestReplayFillPartiallyCanceledKeepsRemainder(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	ref := broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}
	if _, err := f.exchange.FillAt(ctx, ref, "0.2", "99", "0.0198", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "FILLS_RECONCILED")
	client, err := fakebroker.Dial(f.socket, f.venue.Scope())
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := client.Cancel(ctx, ref)
	if err != nil || terminal.Status != "CANCELED" {
		t.Fatal(terminal, err)
	}
	fillCheck(t, s, "ACCOUNT_DIFFERENCE")
	r := filledReport(t, f, 1)
	if r.Recent[0].BookedQuantity != "0.2" || r.Recent[0].ReservedAmount != "40.04" || r.Postings[0].Delta != "0.2" {
		t.Fatal(r)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "FILLS_RECONCILED")
	r = filledReport(t, f, 1)
	if r.Recent[0].ReservedAmount != "0" || r.Postings[0].Delta != "0.2" {
		t.Fatal(r)
	}
	t.Log("outside_fixture_cancel=CANCELED executed=0.2 before_proof=40.04_USDT after_proof=0 booked_BTC=0.2")
}

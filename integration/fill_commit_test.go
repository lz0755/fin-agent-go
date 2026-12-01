//go:build integration

package integration

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayFillFailedCommit(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	before, err := f.a.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.a.book.Pool.Exec(ctx, `CREATE FUNCTION fail_fill_commit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture settlement commit failure'; END; $$;
        CREATE CONSTRAINT TRIGGER reject_settlement AFTER INSERT ON replay_fill_settlements DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION fail_fill_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.ReconcileStartup(ctx)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" {
		t.Fatal(err)
	}
	startupResult(t, f, "CHECKING")
	r := filledReport(t, f, 0)
	if len(r.Postings) != 0 {
		t.Fatal(r)
	}
	after, err := f.a.accounts.Current(ctx)
	if err != nil || after.Version != before.Version || f.rows(t).held != "60.06" {
		t.Fatal(before.Version, after.Version, f.rows(t), err)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "DROP TRIGGER reject_settlement ON replay_fill_settlements"); err != nil {
		t.Fatal(err)
	}
	fillCheck(t, s, "FILLS_RECONCILED")
	if r = filledReport(t, f, 1); r.Recent[0].ReservedAmount != "40.04" {
		t.Fatal(r)
	}
	t.Log("commit=P0001 rolled_back_trades=0 posted_assets=0 original_hold=60.06 retry_trades=1 remaining_hold=40.04")
}

func TestReplayFillLostCommitReply(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	var fault commitReplyLoss
	f.cfg.Accounts.Pool = commitFaultPool(t, f, &fault)
	armed := false
	venue := inventoryObservation{f.venue, func(v broker.ReplayInventory) (broker.ReplayInventory, error) {
		if armed {
			fault.armed.Store(true)
			armed = false
		}
		return v, nil
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	fillSubmit(t, f, s)
	if _, err = f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "99", "0.0594", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	armed = true
	if _, err = s.ReconcileStartup(ctx); err == nil || fault.discarded.Load() <= 0 {
		t.Fatal(err, fault.discarded.Load())
	}
	r := filledReport(t, f, 1)
	if r.Recent[0].ReservedAmount != "0" || r.Recent[0].SettledQuantity != "0.6" {
		t.Fatal(r)
	}
	before, err := f.a.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	f.cfg.Accounts.Pool = f.a.book.Pool
	s = f.open(t)
	fillCheck(t, s, "FILLS_RECONCILED")
	if _, err = s.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := f.a.accounts.Current(ctx)
	if err != nil || after.Version != before.Version {
		t.Fatal(before.Version, after.Version, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 1, 1, "0"}, 1, 1, 1, 0)
	t.Logf("lost_commit_reply_bytes=%d bookings=1 cash_delta=-59.4594 fee=0.0594 final_hold=0 version_after_retry=%d", fault.discarded.Load(), after.Version)
}

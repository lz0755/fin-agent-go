//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayCancelConflictingResponse(t *testing.T) {
	for _, name := range []string{"other_order", "other_epoch", "different_terms", "regressed_execution", "error_with_order"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			v := racingCancel{f.venue, func(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
				o, err := f.venue.Cancel(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				switch name {
				case "other_order":
					o.ID++
				case "other_epoch":
					o.Scope.Epoch++
				case "different_terms":
					o.Price = "110"
				case "regressed_execution":
					o.Executed = "0"
				case "error_with_order":
					err = broker.ErrRejected
				}
				return o, err
			}}
			s, err := store.OpenReplaySender(ctx, f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			fillSubmit(t, f, s)
			if _, err = f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "100", "0.02", "USDT", f.clock.Add(1)); err != nil {
				t.Fatal(err)
			}
			observeInventory(t, &f)
			fillCheck(t, s, "FILLS_RECONCILED")
			requestCancel(t, f, "bad-answer")
			q, err := s.NextCancel(ctx)
			if err != nil || q.State != "UNKNOWN" || orderReport(t, f).ReservedAmount != "40.04" {
				t.Fatal(q, err)
			}
			fillCheck(t, s, "ACCOUNT_DIFFERENCE")
			observeInventory(t, &f)
			fillCheck(t, s, "FILLS_RECONCILED")
			if o := orderReport(t, f); o.CancelReason != "INVENTORY_CANCELED" || o.BookedQuantity != "0.2" || o.ReleasedAmount != "40.04" {
				t.Fatal(o)
			}
			cancelCounts(t, f, 1, 1)
		})
	}
}

func TestReplayCancelConflictingInventory(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	fakeOpen := false
	var previous broker.ReplayInventory
	v := inventoryObservation{f.venue, func(v broker.ReplayInventory) (broker.ReplayInventory, error) {
		if fakeOpen {
			return previous, nil
		}
		return v, nil
	}}
	s, err := store.OpenReplaySender(ctx, f.cfg, v)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	fillSubmit(t, f, s)
	previous = observeInventory(t, &f)
	requestCancel(t, f, "conflict")
	if q, err := s.NextCancel(ctx); err != nil || q.State != "CONFIRMED" {
		t.Fatal(q, err)
	}
	fakeOpen = true
	fillCheck(t, s, "ORDER_EVIDENCE_CONFLICT")
	if o := orderReport(t, f); o.ReservedAmount != "60.06" || o.ReleasedAmount != "" {
		t.Fatal(o)
	}
	fakeOpen = false
	fillCheck(t, s, "ACCOUNT_DIFFERENCE")
	observeInventory(t, &f)
	fillCheck(t, s, "ORDERS_RECONCILED")
	fakeOpen = true
	fillCheck(t, s, "ORDER_EVIDENCE_CONFLICT")
	if o := orderReport(t, f); o.ReleasedAmount != "60.06" || o.ExternalStatus != "CANCELED" {
		t.Fatal(o)
	}
	var dbErr *pgconn.PgError
	for _, query := range []string{"UPDATE replay_order_terminals SET executed_quantity=1", "DELETE FROM replay_terminal_releases", "UPDATE replay_cancel_events SET reason='altered'"} {
		if _, err = f.a.book.Pool.Exec(ctx, query); !errors.As(err, &dbErr) || dbErr.Code != "55000" {
			t.Fatal(query, err)
		}
	}
}

func TestReplayCancelClaimCommitReplyLoss(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	var fault commitReplyLoss
	f.cfg.Accounts.Pool = commitFaultPool(t, f, &fault)
	s := f.open(t)
	fillSubmit(t, f, s)
	requestCancel(t, f, "commit-loss")
	fault.armed.Store(true)
	q, err := s.NextCancel(ctx)
	if err == nil || q != (store.CancelRequest{}) || fault.discarded.Load() == 0 {
		t.Fatal(q, err)
	}
	if o := orderReport(t, f); o.CancelState != "REQUESTED" || o.CancelReason != "CANCEL_CLAIMED" {
		t.Fatal(o)
	}
	cancelCounts(t, f, 0, 0)
	s.Close()
	f.cfg.Accounts.Pool = f.a.book.Pool
	s = f.open(t)
	if _, err = s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
		t.Fatal(err)
	}
	if o := orderReport(t, f); o.CancelState != "UNKNOWN" || o.ReservedAmount != "60.06" || o.ExternalStatus != "NEW" {
		t.Fatal(o)
	}
	cancelCounts(t, f, 0, 0)
	if f.venue.cancels.Load() != 0 {
		t.Fatal("unconfirmed commit issued a cancel", f.venue.cancels.Load())
	}
	t.Logf("committed_but_unacknowledged_cancel_claim bytes_discarded=%d cancel_packets=0 restarted_cancel_packets=0 state=UNKNOWN original_intent=ACKNOWLEDGED held=60.06", fault.discarded.Load())
}

func TestReplayCancelReleaseCommitFailure(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	requestCancel(t, f, "settlement-fault")
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.NextCancel(ctx); err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	before, err := f.a.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.a.book.Pool.Exec(ctx, `CREATE FUNCTION fail_release() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture terminal commit failure'; END; $$;
        CREATE CONSTRAINT TRIGGER reject_release AFTER INSERT ON replay_terminal_releases DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_release()`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.ReconcileStartup(ctx)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" {
		t.Fatal(err)
	}
	after, err := f.a.accounts.Current(ctx)
	o := orderReport(t, f)
	if err != nil || after.Version != before.Version || o.BookedQuantity != "0" || o.ReservedAmount != "60.06" || o.ReleasedAmount != "" {
		t.Fatal(before.Version, after.Version, o, err)
	}
	var terminal, proof int
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM replay_order_terminals),(SELECT count(*) FROM replay_fill_settlements)").Scan(&terminal, &proof); err != nil || terminal != 0 || proof != 0 {
		t.Fatal(terminal, proof, err)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "DROP TRIGGER reject_release ON replay_terminal_releases"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		fillCheck(t, s, "FILLS_RECONCILED")
	}
	o = orderReport(t, f)
	if o.ReservedAmount != "0" || o.ReleasedAmount != "40.04" || o.BookedQuantity != "0.2" {
		t.Fatal(o)
	}
	cancelCounts(t, f, 1, 1)
	t.Log("failed_commit=P0001 fill_rows=0 fill_proofs=0 terminal_rows=0 held=60.06 retried_booked=0.2 released=40.04_USDT cancel_packets=1")
}

func TestReplayCancelActiveEpochChanges(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	fillSubmit(t, f, s)
	requestCancel(t, f, "old-cycle")
	if _, err := f.a.book.Pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", f.a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	newAccount := historicalAccount(t, f.a.accounts)
	if _, err := s.NextCancel(ctx); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if _, err := newAccount.book.RequestReplayCancel(ctx, newAccount.b, f.intent.ID, "old-cycle"); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	report, err := newAccount.accounts.Orders(ctx)
	if err != nil || report.Epoch == f.a.b.Epoch || report.Total != 0 {
		t.Fatal(report, err)
	}
	cancelCounts(t, f, 0, 0)
}

func TestReplayCancelExchangeExpiry(t *testing.T) {
	for _, status := range []string{"EXPIRED", "EXPIRED_IN_MATCH"} {
		t.Run(status, func(t *testing.T) {
			ctx := t.Context()
			f := newSenderFixture(t, "SELL", fakebroker.Script{})
			// Inject a terminal venue inventory while the operator's request is still queued.
			expired := false
			v := inventoryObservation{f.venue, func(in broker.ReplayInventory) (broker.ReplayInventory, error) {
				if expired {
					o := in.OpenOrders[0]
					o.Status = status
					in.OpenOrders = in.OpenOrders[:0]
					in.ClosedOrders = []broker.ExternalOrder{o}
					in.Balances = f.a.snapshot.Balances
				}
				return in, nil
			}}
			s, err := store.OpenReplaySender(ctx, f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			fillSubmit(t, f, s)
			requestCancel(t, f, "operator")
			expired = true
			fillCheck(t, s, "ACCOUNT_PREDATES_TERMINAL")
			o := orderReport(t, f)
			if o.CancelReason != "INVENTORY_"+status || o.ReservedAmount != "1" || o.ReleasedAmount != "" {
				t.Fatal(o)
			}
			f.a.mark(t, f.clock.Add(1), "100", false)
			fillCheck(t, s, "ORDERS_RECONCILED")
			if _, err = s.NextCancel(ctx); !errors.Is(err, store.ErrNoCancelDue) {
				t.Fatal(err)
			}
			o = orderReport(t, f)
			if o.ExternalStatus != status || o.CancelState != "REJECTED" || o.ReservedAmount != "0" || o.ReleasedAmount != "1" || o.ReleaseAsset != "BTC" {
				t.Fatal(o)
			}
			cancelCounts(t, f, 0, 0)
		})
	}
}

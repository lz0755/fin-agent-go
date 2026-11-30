//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayDrawdownPreservesInFlightAndSellReserves(t *testing.T) {
	a, ctx := newCapacityAccount(t, capacityBalances("500", "5"), capacityAt), t.Context()
	ids := map[string]int64{}
	for _, tc := range []struct {
		name  string
		draft proposal.Draft
	}{
		{"ready-buy", etherBuy()}, {"dispatch", etherBuy()}, {"unknown-buy", etherBuy()}, {"accepted", etherBuy()},
		{"ready-sell", atPar("SELL", "0.5")}, {"unknown-sell", atPar("SELL", "0.75")},
	} {
		ids[tc.name] = a.expectDecision(t, a.create(t, tc.name, tc.draft), risk.Allow).ID
	}
	// Frozen dispatch/reconciliation facts. This package exercises the response to loss.
	for name, state := range map[string]string{"dispatch": "DISPATCHING", "unknown-buy": "SUBMISSION_UNKNOWN", "accepted": "ACKNOWLEDGED", "unknown-sell": "SUBMISSION_UNKNOWN"} {
		if _, err := a.book.Pool.Exec(ctx, "UPDATE order_intents SET state=$1 WHERE intent_id=$2", state, ids[name]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.book.Pool.Exec(ctx, `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id)
		VALUES($1,'replay',$2,$3,'ETHUSDT',17)`, ids["accepted"], a.b.AccountID, a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	a.snapshot.Balances[0].Free, a.snapshot.Balances[0].Locked = "475", "25"
	a.snapshot.OpenOrders = []ledger.Order{{Symbol: "ETHUSDT", ID: 17, Side: "BUY", Type: "LIMIT", Status: "NEW", Price: "100", Quantity: "0.25", Executed: "0"}}
	state := a.mark(t, capacityAt+100, "90", false)
	if state.Drawdown.HaltNAV != "950" || len(state.Snapshot.OpenOrders) != 1 {
		t.Fatal(state)
	}
	var readyBuys, aborts, holds, intents int
	err := a.book.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM order_intents WHERE intent_id=$1 AND state='READY'),
		(SELECT count(*) FROM replay_drawdown_aborts),(SELECT count(*) FROM reservations),(SELECT count(*) FROM order_intents)`, ids["ready-buy"]).Scan(&readyBuys, &aborts, &holds, &intents)
	if err != nil || readyBuys != 0 || aborts != 1 || holds != 5 || intents != 6 {
		t.Fatal(readyBuys, aborts, holds, intents, err)
	}
	for _, expected := range []struct{ name, state, asset, amount string }{
		{"dispatch", "DISPATCHING", "USDT", "25.025"}, {"unknown-buy", "SUBMISSION_UNKNOWN", "USDT", "25.025"},
		{"accepted", "ACKNOWLEDGED", "USDT", "25.025"}, {"ready-sell", "READY", "BTC", "0.5"}, {"unknown-sell", "SUBMISSION_UNKNOWN", "BTC", "0.75"},
	} {
		var matches bool
		err := a.book.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM order_intents i JOIN reservations r USING(intent_id)
			WHERE i.intent_id=$1 AND i.state=$2 AND r.asset=$3 AND r.amount=$4::text::numeric)`, ids[expected.name], expected.state, expected.asset, expected.amount).Scan(&matches)
		if err != nil || !matches {
			t.Fatal(expected, err)
		}
	}
	a.expectDecision(t, a.create(t, "halted-buy", etherBuy()), risk.DrawdownHalt)
	sell := proposal.Draft{Symbol: "BTCUSDT", Side: "SELL", LimitPrice: "90", Quantity: "3.76"}
	a.expectDecision(t, a.create(t, "too-many", sell), risk.InsufficientAsset)
	sell.Quantity = "3.75"
	a.expectDecision(t, a.create(t, "available-only", sell), risk.Allow)
	t.Log("initial_intents=6 auto_sells=0 ready_buys_aborted=1 retained_reservations=5 known_open_buys=1 unknown_sells=0.75 manual_sell=3.75")
}

func TestReplayDrawdownCompetesWithApproval(t *testing.T) {
	for _, first := range []string{"approval", "observation"} {
		t.Run(first+"_first", func(t *testing.T) {
			a := newCapacityAccount(t, capacityBalances("500", "5"), capacityAt)
			buy := a.create(t, "competing-buy", etherBuy())
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			accountDB, accountPID := dedicatedSession(t, a.book.Pool)
			proposalDB, proposalPID := dedicatedSession(t, a.book.Pool)
			observer := a.accounts
			observer.Pool = accountDB
			book := store.Proposals{Pool: proposalDB, Now: replayClock(capacityAt + 1)}
			gate := a.book.Pool
			tx, err := gate.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			var gatePID int
			if err = tx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&gatePID); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(gatePID)); err != nil {
				t.Fatal(err)
			}
			table := "approvals"
			firstPID, secondPID := proposalPID, accountPID
			if first == "observation" {
				table = "replay_drawdown_halts"
				firstPID, secondPID = accountPID, proposalPID
			}
			// A private fixture trigger pauses the first real writer while it owns the account lock.
			ddl := fmt.Sprintf(`CREATE FUNCTION pause_first_writer() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN PERFORM pg_advisory_xact_lock(%d::bigint); RETURN NEW; END; $$;
				CREATE TRIGGER pause_writer AFTER INSERT ON %s FOR EACH ROW EXECUTE FUNCTION pause_first_writer()`, gatePID, table)
			if _, err = gate.Exec(ctx, ddl); err != nil {
				t.Fatal(err)
			}
			breach := drawdownSnapshot(a.snapshot, capacityAt+1, "90")
			approve := func() error { _, err := buy.confirm(ctx, book); return err }
			record := func() error { return observer.Record(ctx, breach, breach.ObservedAt, false) }
			one, two := approve, record
			if first == "observation" {
				one, two = record, approve
			}
			run := func(f func() error) <-chan error { ch := make(chan error, 1); go func() { ch <- f() }(); return ch }
			winning := run(one)
			waitForDatabaseLock(t, ctx, gate, gatePID, firstPID)
			waiting := run(two)
			waitForDatabaseLock(t, ctx, gate, firstPID, secondPID)
			if err = tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err = <-winning; err != nil {
				t.Fatal(err)
			}
			err = <-waiting
			var all, aborted, held int
			if err2 := gate.QueryRow(ctx, `SELECT (SELECT count(*) FROM order_intents),
				(SELECT count(*) FROM order_intents WHERE state='ABORTED'), (SELECT count(*) FROM reservations)`).Scan(&all, &aborted, &held); err2 != nil {
				t.Fatal(err2)
			}
			if first == "approval" {
				if err != nil || all != 1 || aborted != 1 || held != 0 {
					t.Fatal(err, all, aborted, held)
				}
			} else if !errors.Is(err, risk.DrawdownHalt) || all != 0 || aborted != 0 || held != 0 {
				t.Fatal(err, all, aborted, held)
			}
			t.Logf("first=%s row_lock_verified=true final_intents=%d aborted=%d reserves=%d", first, all, aborted, held)
		})
	}
}

func TestReplayDrawdownCannotBeOverriddenByCallback(t *testing.T) {
	a := newCapacityAccount(t, capacityBalances("500", "5"), capacityAt)
	state := a.mark(t, capacityAt+1, "90", false)
	for _, tc := range []struct {
		id    string
		draft proposal.Draft
		want  error
	}{
		{"generic-buy", etherBuy(), risk.DrawdownHalt},
		{"generic-sell", proposal.Draft{Symbol: "BTCUSDT", Side: "SELL", LimitPrice: "90", Quantity: "1"}, store.ErrRiskReview},
	} {
		p := a.create(t, tc.id, tc.draft)
		r := store.ReviewedRisk{Binding: a.b, Reference: p.v.Reference(), PolicyVersion: "test-callback", PortfolioVersion: state.Version,
			AccountAsOf: a.snapshot.ObservedAt, QuoteAsOf: a.snapshot.ObservedAt, FeeBufferUSDT: "0.025"}
		i, err := a.book.Confirm(t.Context(), a.b, p.v.Reference(), p.rules, fixedReview(r))
		if !errors.Is(err, tc.want) || i != (store.Intent{}) {
			t.Fatal(tc.id, i, err)
		}
	}
	checkCapacityRows(t, a, 0, 0)
}

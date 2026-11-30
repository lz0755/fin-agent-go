//go:build integration

package integration

import (
	"crypto/rand"
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayReconciliationUpgradeAndQueue(t *testing.T) {
	ctx, pool := t.Context(), isolatedPool(t)
	schemaThrough(t, pool, "009_replay_dispatch.sql")
	a := historicalAccount(t, store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "a-" + rand.Text()})
	b := historicalAccount(t, store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "b-" + rand.Text()})
	historical := func(acct capacityAccount, label, state string, claim, unknown int64) store.Intent {
		t.Helper()
		i, err := approveOld(t, acct, label, "BUY", "0.2", "0.02")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, "UPDATE order_intents SET state=$2 WHERE intent_id=$1", i.ID, state); err != nil {
			t.Fatal(err)
		}
		if claim > 0 {
			_, err = pool.Exec(ctx, `INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version)
                VALUES($1,'READY','DISPATCHING','PREFLIGHT_ALLOWED',$2,2)`, i.ID, capacityAt+claim)
			if err != nil {
				t.Fatal(err)
			}
		}
		if unknown > 0 {
			_, err = pool.Exec(ctx, `INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version)
                VALUES($1,'DISPATCHING','SUBMISSION_UNKNOWN','BROKER_OUTCOME_UNKNOWN',$2,3)`, i.ID, capacityAt+unknown)
			if err != nil {
				t.Fatal(err)
			}
		}
		return i
	}
	foreign := historical(b, "foreign", "SUBMISSION_UNKNOWN", 1, 2)
	pending := historical(a, "previous", "SUBMISSION_UNKNOWN", 10, 100)
	orphan := historical(a, "orphan", "DISPATCHING", 11, 0)
	oldest := historical(a, "legacy", "SUBMISSION_UNKNOWN", 0, 0)
	for range 2 {
		if err := store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	scope := broker.Scope{AccountID: a.b.AccountID, Epoch: a.b.Epoch, Venue: config.Replay.Venue()}
	book, err := fakebroker.Open(ctx, exchangeDB(t), scope, fakebroker.Script{})
	if err != nil {
		t.Fatal(err)
	}
	if err = book.SetOpeningBalances(ctx, a.snapshot.Balances); err != nil {
		t.Fatal(err)
	}
	client, _, _ := listenBook(t, book, scope)
	venue := &countedVenue{ReplayOrderClient: client}
	s, err := store.OpenReplaySender(ctx, store.ReplaySenderConfig{Accounts: a.accounts, RuntimeDir: t.TempDir(), Rules: replayRules(a.rules), Now: replayClock(capacityAt + 90000)}, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var event int64
	if err = pool.QueryRow(ctx, "SELECT event_id FROM outbox WHERE intent_id=$1", foreign.ID).Scan(&event); err != nil {
		t.Fatal(err)
	}
	if _, err = s.LookupUnknown(ctx, event); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	for _, i := range []store.Intent{oldest, orphan, pending} {
		got, err := s.NextLookup(ctx)
		if !errors.Is(err, broker.ErrOrderNotFound) || got.ID != i.ID || got.State != "SUBMISSION_UNKNOWN" {
			t.Fatal(got, err)
		}
	}
	if _, err = s.NextLookup(ctx); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal("missed slots replayed", err)
	}
	r, err := a.accounts.Reconciliation(ctx)
	if err != nil || r.Total != 3 || r.Manual != 3 || len(r.Pending) != 3 {
		t.Fatal(r, err)
	}
	for n, want := range []int64{0, 11, 100} {
		p := r.Pending[n]
		if p.UnknownSince != capacityAt+want || p.Attempts != 1 || p.NextLookupAt != capacityAt+92000 || p.Amount != "20.02" {
			t.Fatal(p)
		}
	}
	r, err = b.accounts.Reconciliation(ctx)
	if err != nil || r.Total != 1 || r.Manual != 0 || r.Startup != nil || r.Pending[0].Attempts != 0 {
		t.Fatal(r, err)
	}
	stats, err := book.Counts(ctx)
	if err != nil || venue.submits.Load() != 0 || stats.SubmitReceipts != 0 || stats.ExternalOrders != 0 || stats.LookupReceipts != 3 {
		t.Fatal(stats, err)
	}
	if _, err = pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, err = s.NextLookup(ctx); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("archived owner", err)
	}
	if err = a.accounts.Record(ctx, a.snapshot, capacityAt, false); err != nil {
		t.Fatal(err)
	}
	r, err = a.accounts.Reconciliation(ctx)
	if err != nil || r.Epoch == a.b.Epoch || r.Total != 0 || r.Startup != nil {
		t.Fatal(r, err)
	}
	t.Log("upgrade=009 applied_twice=true unknown_since_offsets_ms=[0,11,100] downtime_ms=90000 due_order=oldest_first actual_lookups=3 active_submits=0 orders=0 old_epoch_holds=3 foreign_queries=0 new_epoch_pending=0")
}

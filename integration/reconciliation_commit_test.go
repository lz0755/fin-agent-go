//go:build integration

package integration

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayReconciliationLostReadCommit(t *testing.T) {
	ctx := t.Context()
	f, s := lostOrder(t, 0)
	s.Close()
	var fault commitReplyLoss
	f.cfg.Accounts.Pool = commitFaultPool(t, f, &fault)
	s = f.open(t)
	f.clock.Add(1000)
	fault.armed.Store(true)
	if i, err := s.NextLookup(ctx); err == nil || i != (store.Intent{}) || fault.discarded.Load() == 0 {
		t.Fatal(i, err, fault.discarded.Load())
	}
	checkLookup(t, f, 1, 1000, 3000, "STARTED", false)
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 1, 1, 1, 0)
	s.Close()
	f.cfg.Accounts.Pool = f.a.book.Pool
	s = f.open(t)
	if _, err := s.LookupUnknown(ctx, f.event); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal(err)
	}
	f.clock.Add(2000)
	if i, err := s.NextLookup(ctx); err != nil || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 1)
	t.Logf("lookup_commit_reply_bytes_discarded=%d reserved_slots=2 actual_lookups=1 first_slot_reads=0 submits=1 order_count=1", fault.discarded.Load())
}

func TestReplayReconciliationFailedResolutionCommit(t *testing.T) {
	ctx := t.Context()
	f, s := lostOrder(t, 0)
	f.clock.Add(1000)
	_, err := f.a.book.Pool.Exec(ctx, `CREATE FUNCTION reject_lookup_result() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture lookup result commit failure'; END; $$;
        CREATE CONSTRAINT TRIGGER reject_result AFTER INSERT ON replay_dispatch_events DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW WHEN(NEW.reason='LOOKUP_CONFIRMED') EXECUTE FUNCTION reject_lookup_result()`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.NextLookup(ctx)
	var pgerr *pgconn.PgError
	if !errors.As(err, &pgerr) || pgerr.Code != "P0001" {
		t.Fatal(err)
	}
	checkLookup(t, f, 1, 1000, 3000, "STARTED", false)
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 1, 1, 1, 1)
	var leaked bool
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM replay_startup_checks WHERE result='ACCOUNT_RECHECK_REQUIRED')").Scan(&leaked); err != nil || leaked {
		t.Fatal(leaked, err)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "DROP TRIGGER reject_result ON replay_dispatch_events"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.NextLookup(ctx); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal(err)
	}
	f.clock.Add(2000)
	if i, err := s.NextLookup(ctx); err != nil || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 2)
	t.Log("resolution_commit=P0001 first_mapping=0 first_state=SUBMISSION_UNKNOWN held=60.06 next_due_ms=3000 final_mapping=1 actual_lookups=2 submits=1")
}

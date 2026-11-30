//go:build integration

package integration

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

// Discard only the next COMMIT reply on the test worker's dedicated Unix connection.
// PostgreSQL executes a normal COMMIT. The application receives EOF instead of its result.
type commitReplyLoss struct {
	armed     atomic.Bool
	drop      atomic.Bool
	discarded atomic.Int64
}

func (f *commitReplyLoss) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(d.SQL, "commit") && f.armed.CompareAndSwap(true, false) {
		f.drop.Store(true)
	}
	return ctx
}

func (*commitReplyLoss) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type discardReplyConn struct {
	net.Conn
	fault *commitReplyLoss
}

func (c discardReplyConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 && c.fault.drop.CompareAndSwap(true, false) {
		c.fault.discarded.Store(int64(n))
		_ = c.Conn.Close()
		return 0, io.EOF
	}
	return n, err
}

func commitFaultPool(t *testing.T, f senderFixture, fault *commitReplyLoss) *pgxpool.Pool {
	t.Helper()
	cfg := f.a.book.Pool.Config()
	cfg.MinConns, cfg.MaxConns = 0, 1
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		c, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return discardReplyConn{c, fault}, nil
	}
	cfg.ConnConfig.Tracer = fault
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestReplaySenderLostCommitReply(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	var fault commitReplyLoss
	pool := commitFaultPool(t, f, &fault)
	f.cfg.Accounts.Pool = pool
	first := f.open(t)
	fault.armed.Store(true)
	i, err := first.Wake(t.Context(), f.event)
	if err == nil || i != (store.Intent{}) || fault.discarded.Load() == 0 {
		t.Fatal(i, err, fault.discarded.Load())
	}
	f.check(t, senderRows{"DISPATCHING", 1, 1, 1, 0, "60.06"}, 0, 0, 0, 0)
	if _, err = first.Wake(t.Context(), f.event); err == nil {
		t.Fatal("closed owner reconnected")
	}
	first.Close()
	f.cfg.Accounts.Pool = f.a.book.Pool
	recovered := f.open(t)
	i, err = recovered.Wake(t.Context(), f.event)
	if err != nil || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(i, err)
	}
	f.clock.Add(1000)
	i, err = recovered.LookupUnknown(t.Context(), f.event)
	if !errors.Is(err, broker.ErrOrderNotFound) || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 0, 0, 0, 1)
	t.Logf("commit_reply_bytes_discarded=%d committed_claim=1 active_submits=0 receipts=0 external_orders=0 recovery=SUBMISSION_UNKNOWN lookups=1 holds=1", fault.discarded.Load())
}

func TestReplaySenderFailedCommit(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	_, err := f.a.book.Pool.Exec(t.Context(), `CREATE FUNCTION reject_claim_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture claim commit failure'; END; $$;
		CREATE CONSTRAINT TRIGGER reject_claim AFTER INSERT ON replay_dispatch_events
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_claim_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	i, err := s.Wake(t.Context(), f.event)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" || i != (store.Intent{}) {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
	if _, err = f.a.book.Pool.Exec(t.Context(), "DROP TRIGGER reject_claim ON replay_dispatch_events"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Wake(t.Context(), f.event); err != nil {
		t.Fatal(err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 0)
	t.Log("rejected_commit=P0001 state_after_failure=READY active_submits_before_retry=0 committed_claims_after_retry=1 receipts=1 external_orders=1")
}

func TestReplaySenderPriorOutcomeFailure(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	snapshot := f.a.snapshot
	snapshot.Balances[0].Free = "500"
	snapshot.ObservedAt++
	if err := f.a.accounts.Record(t.Context(), snapshot, snapshot.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	if err := f.exchange.SetOpeningBalances(t.Context(), snapshot.Balances); err != nil {
		t.Fatal(err)
	}
	f.a.book.Now = replayClock(snapshot.ObservedAt)
	p := f.a.create(t, "another-ready", atPar("BUY", "0.25"))
	another, err := p.confirm(t.Context(), f.a.book)
	if err != nil {
		t.Fatal(err)
	}
	var event int64
	if err = f.a.book.Pool.QueryRow(t.Context(), "SELECT event_id FROM outbox WHERE intent_id=$1", another.ID).Scan(&event); err != nil {
		t.Fatal(err)
	}
	s := f.open(t)
	_, err = f.a.book.Pool.Exec(t.Context(), `CREATE FUNCTION fail_only_ack() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture result commit failure'; END; $$;
		CREATE CONSTRAINT TRIGGER fail_ack AFTER INSERT ON replay_dispatch_events DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW WHEN (NEW.to_state='ACKNOWLEDGED') EXECUTE FUNCTION fail_only_ack()`)
	if err != nil {
		t.Fatal(err)
	}
	i, err := s.Wake(t.Context(), f.event)
	var dbErr *pgconn.PgError
	if !errors.As(err, &dbErr) || dbErr.Code != "P0001" || i != (store.Intent{}) || f.rows(t).state != "DISPATCHING" {
		t.Fatal(i, err)
	}
	// The next wake is a different order. The old in-flight effect must be recovered first.
	i, err = s.Wake(t.Context(), event)
	if !errors.Is(err, risk.UnknownSubmission) || i.ID != another.ID || i.State != "ABORTED" {
		t.Fatal("second order after failed result commit", i, err)
	}
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 2, 1, 1, 0, "60.06"}, 1, 1, 1, 0)
	t.Log("outcome_commit=P0001 original=SUBMISSION_UNKNOWN second=ABORTED active_submits=1 receipts=1 external_orders=1 intents=2 holds=1")
}

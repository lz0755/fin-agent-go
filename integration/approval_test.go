//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type approvalCase struct {
	book     store.Proposals
	accounts store.Accounts
	b        proposal.Binding
	v        proposal.Version
	rules    proposal.RuleSnapshot
	risk     store.ReviewedRisk
	snapshot ledger.Snapshot
}

func replayClock(ms int64) func() time.Time { return func() time.Time { return time.UnixMilli(ms) } }

func manualTerms(t *testing.T) (proposal.Draft, proposal.RuleSnapshot) {
	t.Helper()
	data, err := os.ReadFile("../evals/fixtures/proposal-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Draft proposal.Draft        `json:"draft"`
		Rules proposal.RuleSnapshot `json:"rules"`
	}
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f.Draft, f.Rules
}

func newApprovalCase(t *testing.T, side string) approvalCase {
	t.Helper()
	_, accounts, recording := setup(t)
	snap := recording.Account
	snap.Balances = []ledger.Balance{{Asset: "USDT", Free: "10000", Locked: "0"}, {Asset: "BTC", Free: "0.01", Locked: "0"}}
	snap.OpenOrders = []ledger.Order{}
	if err := accounts.Record(t.Context(), snap, snap.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	state, err := accounts.Current(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	draft, rules := manualTerms(t)
	draft.Side = side
	b := proposal.Binding{OwnerID: "operator-1", AccountID: accounts.AccountID, Epoch: state.Epoch, Environment: config.Replay}
	book := store.Proposals{Pool: accounts.Pool, Now: replayClock(recording.AsOf)}
	v, err := book.Create(t.Context(), b, "manual-1", draft, rules)
	if err != nil {
		t.Fatal(err)
	}
	fee := "0.2555229625" // Frozen buy fee input: 0.1% of 255.5229625 USDT.
	if side == "SELL" {
		fee = "0"
	}
	r := store.ReviewedRisk{Binding: b, Reference: v.Reference(), PolicyVersion: "fixture-risk-v1",
		PortfolioVersion: state.Version, AccountAsOf: snap.ObservedAt, QuoteAsOf: snap.Quotes[0].SourceTime, FeeBufferUSDT: fee}
	return approvalCase{book, accounts, b, v, rules, r, snap}
}

// The fixture supplies a frozen final risk decision. The full §9 policy is a separate work package.
func fixedReview(r store.ReviewedRisk) store.FinalRiskReview {
	return func(context.Context, store.RiskReader, proposal.Version, int64) (store.ReviewedRisk, error) {
		return r, nil
	}
}

type transactionRows struct {
	state                                                                                        string
	version, portfolio, versions, approvals, intents, holds, outbox, created, revised, confirmed int64
}

func readRows(t *testing.T, a approvalCase) transactionRows {
	t.Helper()
	var r transactionRows
	// Each case has its own migrated schema. Count all rows to expose orphans.
	err := a.book.Pool.QueryRow(t.Context(), `SELECT h.state,h.current_version,e.portfolio_version,
		(SELECT count(*) FROM proposal_versions),(SELECT count(*) FROM approvals),(SELECT count(*) FROM order_intents),
		(SELECT count(*) FROM reservations),(SELECT count(*) FROM outbox),
		(SELECT count(*) FROM audit_events WHERE action='CREATED'),
		(SELECT count(*) FROM audit_events WHERE action='AMOUNT_REVISED'),
		(SELECT count(*) FROM audit_events WHERE action='APPROVED')
		FROM proposal_heads h JOIN account_epochs e USING(mode,account_id,epoch) WHERE h.proposal_id=$1`,
		a.v.Payload.ProposalID).Scan(&r.state, &r.version, &r.portfolio, &r.versions, &r.approvals, &r.intents, &r.holds, &r.outbox, &r.created, &r.revised, &r.confirmed)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func expectRows(t *testing.T, a approvalCase, want transactionRows) {
	t.Helper()
	if got := readRows(t, a); got != want {
		t.Fatalf("database facts: %+v, want %+v", got, want)
	}
}

var pendingV1 = transactionRows{state: "PENDING_APPROVAL", version: 1, portfolio: 1, versions: 1, created: 1}
var pendingV2 = transactionRows{state: "PENDING_APPROVAL", version: 2, portfolio: 1, versions: 2, created: 1, revised: 1}
var approvedV1 = transactionRows{state: "APPROVED", version: 1, portfolio: 2, versions: 1, approvals: 1, intents: 1, holds: 1, outbox: 1, created: 1, confirmed: 1}

func dedicatedSession(t *testing.T, pool *pgxpool.Pool) (*pgxpool.Pool, int) {
	t.Helper()
	cfg := pool.Config()
	cfg.MinConns, cfg.MaxConns = 0, 1
	session, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	var pid int
	if err := session.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return session, pid
}

func waitForDatabaseLock(t *testing.T, ctx context.Context, pool *pgxpool.Pool, winner, waiter int) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var blocked bool
		if err := pool.QueryRow(ctx, "SELECT $1::int = ANY(pg_blocking_pids($2::int))", winner, waiter).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("second database session never blocked on the first", ctx.Err())
		case <-tick.C:
		}
	}
}

type operationResult struct {
	v   proposal.Version
	i   store.Intent
	err error
}

func runOperation(ctx context.Context, book store.Proposals, a approvalCase, op string) <-chan operationResult {
	ch := make(chan operationResult, 1)
	go func() {
		var result operationResult
		if op == "confirm" {
			result.i, result.err = book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(a.risk))
		} else {
			result.v, result.err = book.ReviseAmount(ctx, a.b, a.v.Reference(), "345.707537499999999999", a.rules)
		}
		ch <- result
	}()
	return ch
}

func TestProposalConcurrentDecisions(t *testing.T) {
	for _, tc := range []struct {
		first, second string
		loser         error
		want          transactionRows
	}{
		{"revise", "confirm", proposal.ErrReference, pendingV2},
		{"confirm", "revise", store.ErrProposalDecided, approvedV1},
		{"confirm", "confirm", nil, approvedV1},
		{"revise", "revise", proposal.ErrReference, pendingV2},
	} {
		t.Run(tc.first+"-then-"+tc.second, func(t *testing.T) {
			a := newApprovalCase(t, "BUY")
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			winner, firstPID := dedicatedSession(t, a.book.Pool)
			waiter, secondPID := dedicatedSession(t, a.book.Pool)
			locked, release := make(chan struct{}), make(chan struct{})
			// now() is first called only after acquiring the account row lock and reading the head.
			holdWinner := sync.OnceFunc(func() {
				close(locked)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			first := store.Proposals{Pool: winner, Now: func() time.Time { holdWinner(); return time.UnixMilli(a.v.Payload.IssuedAt + 1) }}
			second := store.Proposals{Pool: waiter, Now: replayClock(a.v.Payload.IssuedAt + 2)}
			w := runOperation(ctx, first, a, tc.first)
			select {
			case <-locked:
			case res := <-w:
				t.Fatal("first writer exited before lock", res)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			l := runOperation(ctx, second, a, tc.second)
			waitForDatabaseLock(t, ctx, a.book.Pool, firstPID, secondPID)
			close(release)
			win, lose := <-w, <-l
			if win.err != nil || !errors.Is(lose.err, tc.loser) {
				t.Fatal(win, lose)
			}
			if tc.loser != nil && (lose.i != (store.Intent{}) || lose.v != (proposal.Version{})) {
				t.Fatal("failed operation returned a result", lose)
			}
			if tc.first == "confirm" && (win.i.ID <= 0 || win.i.State != "READY" || len(win.i.ClientOrderID) != 35) {
				t.Fatal(win.i)
			}
			if tc.first == "revise" && (win.v.Payload.Version != 2 || win.v.Payload.Quantity != "0.0055" || win.v.PayloadHash == a.v.PayloadHash) {
				t.Fatal(win.v)
			}
			if tc.first == "confirm" && tc.second == "confirm" && win.i != lose.i {
				t.Fatal("duplicate confirm returned another intent", win.i, lose.i)
			}
			expectRows(t, a, tc.want)
			t.Logf("pg_blocking_pids matched; first=%s second=%s second_error=%v facts=%+v", tc.first, tc.second, lose.err, tc.want)
			if tc.first == "revise" {
				// The old bytes are still exactly the v1 frozen format, and v2 can be approved independently.
				var raw []byte
				if err := a.book.Pool.QueryRow(ctx, "SELECT payload FROM proposal_versions WHERE proposal_id=$1 AND version=1", a.v.Payload.ProposalID).Scan(&raw); err != nil || evidence.Hash(raw) != a.v.PayloadHash {
					t.Fatal(err, string(raw))
				}
				r := a.risk
				r.Reference, r.FeeBufferUSDT = win.v.Reference(), "0.330676775"
				second.Now = replayClock(win.v.Payload.IssuedAt + 1)
				if _, err := second.Confirm(ctx, a.b, win.v.Reference(), a.rules, fixedReview(r)); err != nil {
					t.Fatal(err)
				}
				want := approvedV1
				want.version, want.versions, want.revised = 2, 2, 1
				expectRows(t, a, want)
			}
		})
	}
}

func TestApprovalFaultRollback(t *testing.T) {
	for _, tc := range []struct{ name, ddl, action string }{
		{"last_write", "CREATE TRIGGER reject_event AFTER INSERT ON audit_events", "APPROVED"},
		{"commit", "CREATE CONSTRAINT TRIGGER reject_event AFTER INSERT ON audit_events DEFERRABLE INITIALLY DEFERRED", "APPROVED"},
		{"revision_commit", "CREATE CONSTRAINT TRIGGER reject_event AFTER INSERT ON audit_events DEFERRABLE INITIALLY DEFERRED", "AMOUNT_REVISED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, ctx := newApprovalCase(t, "BUY"), t.Context()
			_, err := a.book.Pool.Exec(ctx, `CREATE FUNCTION fixture_audit_failure() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'fixture injected rollback'; END; $$;`+tc.ddl+
				" FOR EACH ROW WHEN (NEW.action='"+tc.action+"') EXECUTE FUNCTION fixture_audit_failure()")
			if err != nil {
				t.Fatal(err)
			}
			if tc.action == "APPROVED" {
				var i store.Intent
				i, err = a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(a.risk))
				if i != (store.Intent{}) {
					t.Fatal("returned uncommitted intent", i)
				}
			} else {
				var v proposal.Version
				v, err = a.book.ReviseAmount(ctx, a.b, a.v.Reference(), "300", a.rules)
				if v != (proposal.Version{}) {
					t.Fatal("returned uncommitted revision", v)
				}
			}
			var dbErr *pgconn.PgError
			if !errors.As(err, &dbErr) || dbErr.Code != "P0001" || dbErr.Message != "fixture injected rollback" {
				t.Fatal(err)
			}
			expectRows(t, a, pendingV1)
			t.Logf("fault=%s sqlstate=%s after_rollback=%+v", tc.name, dbErr.Code, pendingV1)
			if _, err := a.book.Pool.Exec(ctx, "DROP TRIGGER reject_event ON audit_events"); err != nil {
				t.Fatal(err)
			}
			if _, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(a.risk)); err != nil {
				t.Fatal(err)
			}
			expectRows(t, a, approvedV1)
		})
	}
}

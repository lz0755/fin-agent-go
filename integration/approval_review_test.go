//go:build integration

package integration

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestApprovalIdempotentReadAndLockedTerms(t *testing.T) {
	for _, side := range []string{"BUY", "SELL"} {
		t.Run(side, func(t *testing.T) {
			a, ctx := newApprovalCase(t, side), t.Context()
			i, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(a.risk))
			if err != nil {
				t.Fatal(err)
			}
			var asset, amount, fee, exposure string
			var reflected bool
			err = a.book.Pool.QueryRow(ctx, `SELECT asset,amount::text,fee_buffer_usdt::text,exposure_usdt::text,reflected
				FROM reservations WHERE intent_id=$1`, i.ID).Scan(&asset, &amount, &fee, &exposure, &reflected)
			wantAsset, wantAmount, wantExposure := "USDT", "255.7784854625", "255.5229625"
			if side == "SELL" {
				wantAsset, wantAmount, wantExposure = "BTC", "0.00425", "0"
			}
			if err != nil || asset != wantAsset || amount != wantAmount || fee != a.risk.FeeBufferUSDT || exposure != wantExposure || reflected {
				t.Fatal(asset, amount, fee, exposure, reflected, err)
			}
			var auditMatches bool
			err = a.book.Pool.QueryRow(ctx, `SELECT a.proposal_id=$1 AND a.version=$2 AND a.payload_hash=$3 AND a.actor=$4
				AND a.approved_at=$5 AND a.policy_version=$6 AND a.reviewed_portfolio_version=$7
				AND a.account_as_of=$8 AND a.quote_as_of=$9 AND u.actor=a.actor AND u.version=a.version
				AND u.recorded_at=a.approved_at AND o.created_at=a.approved_at AND o.kind='INTENT_READY'
				FROM approvals a JOIN order_intents i USING(approval_id) JOIN outbox o USING(intent_id) JOIN audit_events u USING(intent_id)
				WHERE i.intent_id=$10`, a.v.Payload.ProposalID, a.v.Payload.Version, a.v.PayloadHash, a.b.OwnerID, a.v.Payload.IssuedAt,
				a.risk.PolicyVersion, a.risk.PortfolioVersion, a.risk.AccountAsOf, a.risk.QuoteAsOf, i.ID).Scan(&auditMatches)
			if err != nil || !auditMatches {
				t.Fatal("decision, intent and audit did not match", err)
			}
			// Simulate a lost client response. The new session knows only the original selection.
			pool, _ := dedicatedSession(t, a.book.Pool)
			second := store.Proposals{Pool: pool, Now: replayClock(a.v.Payload.ExpiresAt + 1)}
			for _, state := range []string{"READY", "DISPATCHING", "SUBMISSION_UNKNOWN", "ACKNOWLEDGED", "ABORTED"} {
				if _, err := a.book.Pool.Exec(ctx, "UPDATE order_intents SET state=$2 WHERE intent_id=$1", i.ID, state); err != nil {
					t.Fatal(err)
				}
				got, err := second.Confirm(ctx, a.b, a.v.Reference(), proposal.RuleSnapshot{}, nil)
				if err != nil || got.ID != i.ID || got.ClientOrderID != i.ClientOrderID || got.State != state {
					t.Fatal("wrong replay result", got, err)
				}
				if _, err = second.ReviseAmount(ctx, a.b, a.v.Reference(), "300", a.rules); !errors.Is(err, store.ErrProposalDecided) {
					t.Fatal("amended decided proposal", err)
				}
			}
			expectRows(t, a, approvedV1)
			for _, mut := range []func(*proposal.Binding){
				func(b *proposal.Binding) { b.OwnerID = "other" }, func(b *proposal.Binding) { b.AccountID = "other" },
				func(b *proposal.Binding) { b.Epoch++ }, func(b *proposal.Binding) { b.Environment = config.Testnet },
			} {
				b := a.b
				mut(&b)
				if _, err := second.Current(ctx, b, a.v.Payload.ProposalID); !errors.Is(err, evidence.ErrScope) {
					t.Fatal(err)
				}
				if got, err := second.Confirm(ctx, b, a.v.Reference(), a.rules, nil); !errors.Is(err, evidence.ErrScope) || got != (store.Intent{}) {
					t.Fatal(got, err)
				}
			}
			ref := a.v.Reference()
			ref.PayloadHash = "stale"
			if _, err := second.Confirm(ctx, a.b, ref, a.rules, nil); !errors.Is(err, proposal.ErrReference) {
				t.Fatal(err)
			}
			_, err = pool.Exec(ctx, "UPDATE proposal_versions SET version=version WHERE proposal_id=$1", ref.ProposalID)
			var dbErr *pgconn.PgError
			if !errors.As(err, &dbErr) || dbErr.Code != "55000" {
				t.Fatal("immutable history", err)
			}
			_, err = pool.Exec(ctx, "INSERT INTO order_intents(approval_id,state) SELECT approval_id,'READY' FROM order_intents WHERE intent_id=$1", i.ID)
			if !errors.As(err, &dbErr) || dbErr.Code != "23505" {
				t.Fatal("duplicate persisted intent", err)
			}
			// Guard against an inconsistent imported state: the approval alone fences all successor versions.
			if _, err := pool.Exec(ctx, "UPDATE proposal_heads SET state='PENDING_APPROVAL' WHERE proposal_id=$1", ref.ProposalID); err != nil {
				t.Fatal(err)
			}
			if _, err := a.book.ReviseAmount(ctx, a.b, a.v.Reference(), "300", a.rules); !errors.Is(err, store.ErrProposalDecided) {
				t.Fatal("bypassed existing approval", err)
			}
			before := approvedV1
			before.state = "PENDING_APPROVAL"
			expectRows(t, a, before)
			t.Logf("side=%s reserved=%s %s fee_usdt=%s exposure_usdt=%s repeated_confirmation_returned_same_intent=true", side, amount, asset, fee, exposure)
		})
	}
}

func TestPendingApprovalRejectsInvalidReview(t *testing.T) {
	a, ctx := newApprovalCase(t, "BUY"), t.Context()
	if _, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, nil); !errors.Is(err, store.ErrRiskReview) {
		t.Fatal(err)
	}
	denied := errors.New("fixture policy rejected")
	deny := func(context.Context, store.RiskReader, proposal.Version, int64) (store.ReviewedRisk, error) {
		return store.ReviewedRisk{}, denied
	}
	if _, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, deny); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*store.ReviewedRisk)
		want   error
	}{
		{"wrong risk owner", func(r *store.ReviewedRisk) { r.Binding.OwnerID = "other" }, evidence.ErrScope},
		{"wrong risk epoch", func(r *store.ReviewedRisk) { r.Binding.Epoch++ }, evidence.ErrScope},
		{"wrong risk payload", func(r *store.ReviewedRisk) { r.Reference.PayloadHash = "wrong" }, proposal.ErrReference},
		{"old account version", func(r *store.ReviewedRisk) { r.PortfolioVersion-- }, store.ErrRiskVersion},
		{"missing policy", func(r *store.ReviewedRisk) { r.PolicyVersion = "" }, store.ErrRiskReview},
		{"stale account", func(r *store.ReviewedRisk) { r.AccountAsOf = a.v.Payload.IssuedAt - 5001 }, evidence.ErrStale},
		{"future quote", func(r *store.ReviewedRisk) { r.QuoteAsOf = a.v.Payload.IssuedAt + 1 }, evidence.ErrStale},
		{"invalid fee", func(r *store.ReviewedRisk) { r.FeeBufferUSDT = "1e3" }, store.ErrRiskReview},
		{"zero buy buffer", func(r *store.ReviewedRisk) { r.FeeBufferUSDT = "0" }, store.ErrRiskReview},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := a.risk
			tc.change(&r)
			got, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(r))
			if !errors.Is(err, tc.want) || got != (store.Intent{}) {
				t.Fatal(got, err)
			}
			expectRows(t, a, pendingV1)
		})
	}
	for _, tc := range []struct {
		name  string
		final int64
		want  error
	}{
		{"expires during review", a.v.Payload.ExpiresAt, proposal.ErrExpired},
		{"quote ages during review", a.v.Payload.IssuedAt + 4950, evidence.ErrStale},
		{"clock goes backwards", a.v.Payload.IssuedAt - 1, proposal.ErrTime},
	} {
		t.Run(tc.name, func(t *testing.T) {
			book := a.book
			var clock atomic.Int64
			clock.Store(a.v.Payload.IssuedAt)
			book.Now = func() time.Time { return time.UnixMilli(clock.Load()) }
			review := func(context.Context, store.RiskReader, proposal.Version, int64) (store.ReviewedRisk, error) {
				clock.Store(tc.final)
				return a.risk, nil
			}
			if _, err := book.Confirm(ctx, a.b, a.v.Reference(), a.rules, review); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			expectRows(t, a, pendingV1)
		})
	}
	// At the exact 5s boundary the frozen observation remains valid.
	r := a.risk
	r.QuoteAsOf = a.v.Payload.IssuedAt - 5000
	if _, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(r)); err != nil {
		t.Fatal(err)
	}
	expectRows(t, a, approvedV1)
}

func TestReservationSharesAccountVersion(t *testing.T) {
	a, ctx := newApprovalCase(t, "BUY"), t.Context()
	d := proposal.Draft{Symbol: "BTCUSDT", Side: "BUY", LimitPrice: "60123.05", Quantity: "0.00425"}
	other, err := a.book.Create(ctx, a.b, "manual-2", d, a.rules)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.book.Confirm(ctx, a.b, a.v.Reference(), a.rules, fixedReview(a.risk)); err != nil {
		t.Fatal(err)
	}
	before := a.risk
	before.Reference = other.Reference()
	if _, err := a.book.Confirm(ctx, a.b, other.Reference(), a.rules, fixedReview(before)); !errors.Is(err, store.ErrRiskVersion) {
		t.Fatal("accepted a view predating another reservation", err)
	}
	state, err := a.accounts.Current(ctx)
	if err != nil || state.Version != 2 {
		t.Fatal(state.Version, err)
	}
	s := a.snapshot
	s.ObservedAt++
	if err := a.accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	state, err = a.accounts.Current(ctx)
	if err != nil || state.Version != 2 {
		t.Fatal("snapshot regressed portfolio version", state.Version, err)
	}
	oldObservation := before
	oldObservation.PortfolioVersion = state.Version
	afterQuote := a.book
	afterQuote.Now = replayClock(s.ObservedAt)
	if _, err := afterQuote.Confirm(ctx, a.b, other.Reference(), a.rules, fixedReview(oldObservation)); !errors.Is(err, evidence.ErrStale) {
		t.Fatal("accepted an older account observation with the current portfolio version", err)
	}
	s.Balances[0].Free = "9999"
	s.ObservedAt++
	if err := a.accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	state, err = a.accounts.Current(ctx)
	if err != nil || state.Version != 3 {
		t.Fatal("balance change did not advance shared version", state.Version, err)
	}
	second := a.risk
	second.Reference, second.PortfolioVersion, second.AccountAsOf = other.Reference(), state.Version, s.ObservedAt
	book := a.book
	book.Now = replayClock(s.ObservedAt)
	review := func(ctx context.Context, tx store.RiskReader, _ proposal.Version, _ int64) (store.ReviewedRisk, error) {
		var outstanding string
		if err := tx.QueryRow(ctx, "SELECT sum(amount)::text FROM reservations WHERE NOT reflected AND asset='USDT'").Scan(&outstanding); err != nil {
			return store.ReviewedRisk{}, err
		}
		if outstanding != "255.7784854625" {
			return store.ReviewedRisk{}, errors.New("first hold missing from locked risk view")
		}
		return second, nil
	}
	if _, err = book.Confirm(ctx, a.b, other.Reference(), a.rules, review); err != nil {
		t.Fatal(err)
	}
	want := transactionRows{state: "APPROVED", version: 1, portfolio: 4, versions: 2, approvals: 2, intents: 2, holds: 2, outbox: 2, created: 2, confirmed: 2}
	expectRows(t, a, want)
	if _, err := a.book.Pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	if err := a.accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	newState, err := a.accounts.Current(ctx)
	if err != nil || newState.Epoch == a.b.Epoch || newState.Version != 1 {
		t.Fatal(newState.Epoch, newState.Version, err)
	}
	if _, err := book.Confirm(ctx, a.b, a.v.Reference(), a.rules, nil); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("old epoch by old session", err)
	}
	newBinding := a.b
	newBinding.Epoch = newState.Epoch
	if _, err := book.Confirm(ctx, newBinding, a.v.Reference(), a.rules, nil); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("old decision exposed in new epoch", err)
	}
}

func TestProposalExpiresWaitingForAccountLock(t *testing.T) {
	a := newApprovalCase(t, "BUY")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tx, err := a.book.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var owner int
	if err := tx.QueryRow(ctx, "SELECT pg_backend_pid() FROM account_epochs WHERE epoch=$1 FOR UPDATE", a.b.Epoch).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	session, pid := dedicatedSession(t, a.book.Pool)
	var now atomic.Int64
	now.Store(a.v.Payload.IssuedAt)
	book := store.Proposals{Pool: session, Now: func() time.Time { return time.UnixMilli(now.Load()) }}
	result := runOperation(ctx, book, a, "confirm")
	waitForDatabaseLock(t, ctx, a.book.Pool, owner, pid)
	now.Store(a.v.Payload.ExpiresAt)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := <-result; !errors.Is(got.err, proposal.ErrExpired) || got.i != (store.Intent{}) {
		t.Fatal("accepted a request that expired in the lock queue", got)
	}
	expectRows(t, a, pendingV1)
}

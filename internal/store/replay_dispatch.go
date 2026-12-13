package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
)

var ErrOutboxEmpty = errors.New("NO_READY_OUTBOX_EVENT")

// Wake consumes a persisted outbox event. Only this invocation's newly committed
// READY -> DISPATCHING transition carries permission to make one Submit call.
func (s *ReplaySender) Wake(ctx context.Context, eventID int64) (Intent, error) {
	if eventID < 1 {
		return Intent{}, evidence.ErrInvalid
	}
	return s.deliver(ctx, eventID)
}

// ProcessReplay polls a single owner of an existing replay account. Only a
// committed state transition turns a submission error into a business result.
// Never retry a write on an ownership, storage or transport error.
func (s *ReplaySender) ProcessReplay(ctx context.Context) error {
	if s.submit == nil || s.canceler == nil {
		return evidence.ErrScope
	}
	// stepLookup separates the persisted read outcome (including NOT_FOUND)
	// from a local failure to claim or save the lookup.
	if _, err := s.stepLookup(ctx, 0); err != nil {
		return err
	}
	if _, err := s.ReconcileStartup(ctx); err != nil {
		return err
	}
	if _, err := s.SyncDeliveries(ctx); err != nil {
		return err
	}
	if _, err := s.NextCancel(ctx); err != nil && !errors.Is(err, ErrNoCancelDue) {
		return err
	}
	i, err := s.NextReady(ctx)
	switch {
	case err == nil, errors.Is(err, ErrOutboxEmpty):
		return nil
	case i.State == "READY" && errors.Is(err, ErrStartupReconciliation),
		i.State == "REJECTED" && errors.Is(err, broker.ErrRejected),
		i.State == "SUBMISSION_UNKNOWN" && errors.Is(err, broker.ErrOutcomeUnknown),
		i.State == "ABORTED" && abortReason(err):
		return nil
	default:
		return err
	}
}

// NextReady selects the oldest eligible outbox event for this account. An idle
// worker returns ErrOutboxEmpty after committing any recovered abandoned claims.
func (s *ReplaySender) NextReady(ctx context.Context) (Intent, error) {
	return s.deliver(ctx, 0)
}

func (s *ReplaySender) deliver(ctx context.Context, eventID int64) (Intent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var c dispatchSelection
	var pre dispatchReview
	var claimed bool
	var denial error
	err := s.withRecoveredAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		var err error
		if eventID == 0 {
			err = tx.QueryRow(ctx, `SELECT o.event_id FROM outbox o JOIN order_intents i USING(intent_id)
				JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
				WHERE h.mode=$1 AND h.account_id=$2 AND h.epoch=$3 AND i.state='READY' AND o.kind='INTENT_READY'
				ORDER BY o.event_id LIMIT 1`, s.binding.Environment, s.scope.AccountID, s.scope.Epoch).Scan(&eventID)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		c, err = s.selection(ctx, tx, eventID)
		if err != nil {
			return err
		}
		if c.intent.State != "READY" {
			return nil
		}
		fee, err := c.verifiedHold(ctx, tx)
		if err != nil {
			return err
		}
		pre, err = s.review(ctx, tx, c, version, fee)
		if err != nil && !abortReason(err) {
			return err
		}
		if err == nil && !s.startup.allows(c.order.Side, pre.risk.AccountAsOf) {
			// Leave this intent READY, but commit unrelated recovery and overdue alerts.
			denial = ErrStartupReconciliation
			return nil
		}
		next, reason := "DISPATCHING", "PREFLIGHT_ALLOWED"
		if err != nil {
			denial = err
			next, reason = "ABORTED", err.Error()
		}
		if err = s.move(ctx, tx, c, next, reason, pre.at, version, pre.risk.capacity); err != nil {
			return err
		}
		c.intent.State = next
		claimed = next == "DISPATCHING"
		return nil
	})
	if err != nil {
		return Intent{}, err
	}
	if c.intent.ID == 0 {
		return Intent{}, ErrOutboxEmpty
	}
	if !claimed {
		return c.intent, denial
	}

	window, err := s.sendWindow(ctx, c, pre)
	if err != nil {
		if abortReason(err) {
			// This owning invocation has not entered the transport and can prove it did not write.
			return s.finish(ctx, c, "ABORTED", err.Error(), nil, err)
		}
		return c.intent, err
	}
	writeCtx, cancel := context.WithTimeout(ctx, window)
	answer, writeErr := s.submit(writeCtx, c.order)
	cancel()
	if writeErr == broker.ErrRejected && answer == (broker.ExternalOrder{}) {
		return s.finish(ctx, c, "REJECTED", "BROKER_REJECTED", nil, broker.ErrRejected)
	}
	if writeErr != nil || !matchesDispatch(s.scope, c.order, answer) {
		return s.finish(ctx, c, "SUBMISSION_UNKNOWN", "BROKER_OUTCOME_UNKNOWN", nil, broker.ErrOutcomeUnknown)
	}
	return s.finish(ctx, c, "ACKNOWLEDGED", "SUBMIT_ACK", &answer, nil)
}

// Recheck ownership and the revision actually committed before entering the transport.
// No transaction or epoch row lock is held across a venue request.
func (s *ReplaySender) sendWindow(ctx context.Context, c dispatchSelection, pre dispatchReview) (time.Duration, error) {
	// Read mutable sources first. The final clock sample must include time spent waiting for them.
	rules, err := s.rules(c.order.Symbol)
	if err != nil {
		return 0, err
	}
	if err := s.owner(ctx); err != nil {
		return 0, err
	}
	var version, observed int64
	err = s.conn.QueryRow(ctx, `SELECT e.portfolio_version,
		(SELECT max(observed_at) FROM account_snapshots WHERE mode=e.mode AND account_id=e.account_id AND epoch=e.epoch)
		FROM account_epochs e WHERE e.mode=$1 AND e.account_id=$2 AND e.epoch=$3 AND e.active
		AND EXISTS(SELECT 1 FROM order_intents WHERE intent_id=$4 AND state='DISPATCHING')`,
		s.binding.Environment, s.scope.AccountID, s.scope.Epoch, c.intent.ID).Scan(&version, &observed)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, evidence.ErrScope
	}
	if err != nil {
		return 0, err
	}
	r := pre.risk
	if version != r.PortfolioVersion+1 || observed != r.AccountAsOf {
		return 0, ErrRiskVersion
	}
	if err = checkLatestPrices(ctx, s.conn, r.quotes, s.now().UnixMilli()); err != nil {
		return 0, err
	}
	if err = s.checkRuntime(); err != nil {
		return 0, err
	}
	at := s.now().UnixMilli()
	if at < pre.at {
		return 0, proposal.ErrTime
	}
	if err = c.terms.CheckReview(c.terms.Reference(), c.terms.Payload.Binding, at, rules); err != nil {
		return 0, err
	}
	if err = r.checkInputs(c.terms, r.PortfolioVersion, at); err != nil {
		return 0, err
	}
	if reason := r.capacity.Drawdown.Admission(c.order.Side, observed, at); reason != risk.Allow {
		return 0, reason
	}
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	deadline := min(c.terms.Payload.ExpiresAt, r.AccountAsOf+evidence.FreshMillis+1, r.QuoteAsOf+evidence.FreshMillis+1)
	return time.Duration(deadline-at) * time.Millisecond, nil
}

func matchesDispatch(scope broker.Scope, r broker.LimitOrder, o broker.ExternalOrder) bool {
	if o.Scope != scope || o.ID < 1 || o.Symbol != r.Symbol || o.Side != r.Side || o.Type != r.Type ||
		o.TimeInForce != r.TimeInForce || o.ClientOrderID != r.ClientOrderID {
		return false
	}
	price, e1 := evidence.ParseAmount(o.Price, false)
	qty, e2 := evidence.ParseAmount(o.Quantity, false)
	done, e3 := evidence.ParseAmount(o.Executed, true)
	if e1 != nil || e2 != nil || e3 != nil || price.String() != r.Price || qty.String() != r.Quantity || done.GreaterThan(qty) {
		return false
	}
	switch o.Status {
	case "NEW", "PENDING_NEW":
		return done.IsZero()
	case "PARTIALLY_FILLED":
		return done.IsPositive() && done.LessThan(qty)
	case "FILLED":
		return done.Equal(qty)
	case "CANCELED", "PENDING_CANCEL", "EXPIRED", "EXPIRED_IN_MATCH":
		return true
	default:
		return false
	}
}

func (s *ReplaySender) finish(parent context.Context, c dispatchSelection, next, reason string, order *broker.ExternalOrder, business error) (Intent, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		if order != nil {
			if err := s.mapOrder(ctx, tx, c.intent.ID, *order); err != nil {
				return err
			}
		}
		return s.move(ctx, tx, c, next, reason, s.now().UnixMilli(), version, order)
	})
	if err != nil {
		return Intent{}, err
	}
	c.intent.State = next
	return c.intent, business
}

func (s *ReplaySender) mapOrder(ctx context.Context, tx pgx.Tx, intentID int64, order broker.ExternalOrder) error {
	tag, err := tx.Exec(ctx, `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id)
		VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(intent_id) DO NOTHING`, intentID, s.binding.Environment, s.scope.AccountID, s.scope.Epoch, order.Symbol, order.ID)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var same bool
	err = tx.QueryRow(ctx, `SELECT (mode,account_id,epoch,symbol,external_order_id)=($2,$3,$4,$5,$6)
		FROM intent_order_mappings WHERE intent_id=$1`, intentID, s.binding.Environment, s.scope.AccountID, s.scope.Epoch, order.Symbol, order.ID).Scan(&same)
	if err == nil && !same {
		return evidence.ErrConflict
	}
	return err
}

package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/shopspring/decimal"
)

var (
	ErrNoCancelDue   = errors.New("NO_CANCEL_DUE")
	ErrCancelPending = errors.New("CANCEL_ALREADY_ACTIVE")
	ErrOrderNotOpen  = errors.New("KNOWN_OPEN_ORDER_REQUIRED")
)

type CancelRequest struct {
	ID       int64  `json:"request_id"`
	IntentID int64  `json:"intent_id"`
	State    string `json:"cancel_state"`
	Reason   string `json:"reason"`
}

func scanCancel(row pgx.Row) (CancelRequest, error) {
	var r CancelRequest
	err := row.Scan(&r.ID, &r.IntentID, &r.State, &r.Reason)
	return r, err
}

// RequestReplayCancel queues one logical request. The operator, account and epoch come from the caller's server binding.
// Repeating a key retrieves its original outcome, including a rejection. It never sends a packet.
func (p Proposals) RequestReplayCancel(ctx context.Context, b proposal.Binding, intentID int64, key string) (CancelRequest, error) {
	if b.Environment != config.Replay || !config.ValidIdentifier(b.AccountID) || !config.ValidIdentifier(b.OwnerID) || b.Epoch < 1 || p.Pool == nil {
		return CancelRequest{}, evidence.ErrScope
	}
	if intentID < 1 || !config.ValidIdentifier(key) {
		return CancelRequest{}, evidence.ErrInvalid
	}
	if err := requireLocalDatabase(p.Pool.Config().ConnConfig); err != nil {
		return CancelRequest{}, err
	}
	var out CancelRequest
	err := pgx.BeginTxFunc(ctx, p.Pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := lockActionPortfolio(ctx, tx, b); err != nil {
			return err
		}
		var state string
		err := tx.QueryRow(ctx, `SELECT i.state FROM order_intents i JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
            WHERE i.intent_id=$1 AND (h.mode,h.account_id,h.epoch,h.owner_id)=($2,$3,$4,$5) AND a.actor=h.owner_id`, intentID, b.Environment, b.AccountID, b.Epoch, b.OwnerID).Scan(&state)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrScope
		}
		if err != nil {
			return err
		}
		if state != "ACKNOWLEDGED" {
			return ErrOrderNotOpen
		}
		out, err = scanCancel(tx.QueryRow(ctx, `SELECT request_id,intent_id,state,reason FROM replay_cancel_requests WHERE intent_id=$1 AND origin='MANUAL' AND request_key=$2`, intentID, key))
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		at := p.nowMillis()
		if !evidence.ValidTime(at) {
			return proposal.ErrTime
		}
		var live bool
		if err = tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM replay_cancel_requests WHERE intent_id=$1 AND state<>'REJECTED')", intentID).Scan(&live); err != nil {
			return err
		}
		if live {
			return ErrCancelPending
		}
		out, err = scanCancel(tx.QueryRow(ctx, `INSERT INTO replay_cancel_requests(intent_id,epoch,symbol,external_order_id,origin,actor,request_key,reason,requested_at,updated_at)
            SELECT m.intent_id,m.epoch,m.symbol,m.external_order_id,'MANUAL',$5,$6,'OPERATOR_REQUEST',$7,$7
            FROM intent_order_mappings m JOIN replay_dispatch_events d USING(intent_id) JOIN reservations r USING(intent_id)
            WHERE (m.intent_id,m.mode,m.account_id,m.epoch)=($1,$2,$3,$4) AND d.to_state='ACKNOWLEDGED' AND d.recorded_at<=$7
            AND d.facts->>'status' IN ('NEW','PENDING_NEW','PARTIALLY_FILLED')
            AND NOT EXISTS(SELECT 1 FROM replay_order_terminals t WHERE t.intent_id=m.intent_id)
            RETURNING request_id,intent_id,state,reason`, intentID, b.Environment, b.AccountID, b.Epoch, b.OwnerID, key, at))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrOrderNotOpen
		}
		return err
	})
	if err != nil {
		return CancelRequest{}, err
	}
	return out, nil
}

type cancelClaim struct {
	request CancelRequest
	ref     broker.OrderRef
	terms   broker.LimitOrder
	minimum decimal.Decimal
}

func (s *ReplaySender) claimCancel(ctx context.Context, tx pgx.Tx, claim *cancelClaim) error {
	at := s.now().UnixMilli()
	if !evidence.ValidTime(at) {
		return proposal.ErrTime
	}
	var event int64
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT q.request_id,q.intent_id,q.symbol,q.external_order_id,x.event_id,d.facts,
            COALESCE((SELECT sum(f.quantity) FROM replay_fills f WHERE f.intent_id=q.intent_id),0)::text
        FROM replay_cancel_requests q JOIN intent_order_mappings m USING(intent_id,epoch,symbol,external_order_id)
        JOIN outbox x USING(intent_id) JOIN replay_dispatch_events d ON d.intent_id=q.intent_id AND d.to_state='ACKNOWLEDGED'
        WHERE (m.mode,m.account_id,m.epoch)=($1,$2,$3) AND q.state='REQUESTED' AND q.claimed_at IS NULL AND q.requested_at<=$4
          AND NOT EXISTS(SELECT 1 FROM replay_order_terminals t WHERE t.intent_id=q.intent_id)
        ORDER BY q.request_id LIMIT 1 FOR UPDATE OF q`, s.binding.Environment, s.scope.AccountID, s.scope.Epoch, at).
		Scan(&claim.request.ID, &claim.request.IntentID, &claim.ref.Symbol, &claim.ref.OrderID, &event, &raw, &claim.minimum)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	c, err := s.selection(ctx, tx, event)
	if err != nil {
		return err
	}
	var ack broker.ExternalOrder
	if config.Decode(raw, &ack) != nil || ack.ID != claim.ref.OrderID || ack.Symbol != claim.ref.Symbol ||
		!matchesDispatch(s.scope, c.order, ack) || finalOrder(ack.Status) || c.intent.State != "ACKNOWLEDGED" || c.intent.ID != claim.request.IntentID {
		return evidence.ErrCorrupt
	}
	ackDone, _ := decimal.NewFromString(ack.Executed)
	claim.minimum = decimal.Max(ackDone, claim.minimum)
	claim.terms = c.order
	_, err = tx.Exec(ctx, `UPDATE replay_cancel_requests SET claimed_at=$2,updated_at=$2,reason='CANCEL_CLAIMED' WHERE request_id=$1`, claim.request.ID, at)
	return err
}

// NextCancel reserves exactly one write. A committed claim, even one whose reply went missing, is never dispatched again.
// Venue outcomes are returned in the request. An error denotes an idle queue or a local ownership/storage failure.
func (s *ReplaySender) NextCancel(ctx context.Context) (CancelRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.canceler == nil {
		return CancelRequest{}, evidence.ErrScope
	}
	var c cancelClaim
	err := s.withRecoveredAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error { return s.claimCancel(ctx, tx, &c) })
	if err != nil {
		return CancelRequest{}, err
	}
	if c.request.ID == 0 {
		return CancelRequest{}, ErrNoCancelDue
	}

	// A second scoped read confirms this exact durable claim after the commit, immediately before the write.
	if err = s.owner(ctx); err != nil {
		return CancelRequest{}, err
	}
	var valid bool
	err = s.conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM replay_cancel_requests q JOIN account_epochs e USING(epoch)
        WHERE e.active AND (e.mode,e.account_id,e.epoch)=($1,$2,$3) AND q.request_id=$4 AND q.state='REQUESTED'
        AND q.claimed_at IS NOT NULL AND (q.symbol,q.external_order_id)=($5,$6))`, s.binding.Environment, s.scope.AccountID, s.scope.Epoch, c.request.ID, c.ref.Symbol, c.ref.OrderID).Scan(&valid)
	if err != nil {
		return CancelRequest{}, err
	}
	if !valid {
		return CancelRequest{}, evidence.ErrScope
	}
	if err = s.checkRuntime(); err != nil {
		return CancelRequest{}, err
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	answer, writeErr := s.canceler.Cancel(writeCtx, c.ref)
	cancel()
	state, reason := "UNKNOWN", "CANCEL_OUTCOME_UNKNOWN"
	var raw []byte
	switch {
	case writeErr == broker.ErrRejected && answer == (broker.ExternalOrder{}):
		state, reason = "REJECTED", "BROKER_REJECTED"
	case writeErr == nil && answer.ID == c.ref.OrderID && answer.Status == "CANCELED" && matchesDispatch(s.scope, c.terms, answer):
		done, _ := decimal.NewFromString(answer.Executed)
		if !done.LessThan(c.minimum) {
			state, reason = "CONFIRMED", "CANCEL_ACK"
			raw, err = json.Marshal(answer)
			if err != nil {
				return CancelRequest{}, err
			}
		}
	}
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	at := s.now().UnixMilli()
	if !evidence.ValidTime(at) {
		return CancelRequest{}, proposal.ErrTime
	}
	err = s.withAccount(save, func(ctx context.Context, tx pgx.Tx, version int64) error {
		var err error
		c.request, err = scanCancel(tx.QueryRow(ctx, `UPDATE replay_cancel_requests SET state=$2,reason=$3,updated_at=greatest(updated_at,$4),reply=$5::jsonb
            WHERE request_id=$1 AND state='REQUESTED' AND claimed_at IS NOT NULL RETURNING request_id,intent_id,state,reason`, c.request.ID, state, reason, at, raw))
		if err != nil {
			return err
		}
		return s.markEventCheck(ctx, tx, version, at, "ACCOUNT_RECHECK_REQUIRED")
	})
	if err != nil {
		return CancelRequest{}, err
	}
	s.startup = StartupCheck{CheckedAt: at, Result: "ACCOUNT_RECHECK_REQUIRED"}
	return c.request, nil
}

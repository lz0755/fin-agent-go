package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/shopspring/decimal"
)

type dispatchSelection struct {
	intent     Intent
	terms      proposal.Version
	order      broker.LimitOrder
	approvedAt int64
}

func (s *ReplaySender) selection(ctx context.Context, tx pgx.Tx, eventID int64) (dispatchSelection, error) {
	var c dispatchSelection
	var ref proposal.Reference
	b := s.binding
	var actor string
	err := tx.QueryRow(ctx, `SELECT i.intent_id,i.state,i.client_order_id,a.proposal_id,a.version,a.payload_hash,h.owner_id,a.actor,a.approved_at
		FROM outbox o JOIN order_intents i USING(intent_id) JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
		WHERE o.event_id=$1 AND o.kind='INTENT_READY' AND h.mode=$2 AND h.account_id=$3 AND h.epoch=$4`,
		eventID, b.Environment, b.AccountID, b.Epoch).Scan(&c.intent.ID, &c.intent.State, &c.intent.ClientOrderID, &ref.ProposalID, &ref.Version, &ref.PayloadHash, &b.OwnerID, &actor, &c.approvedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, evidence.ErrScope
	}
	if err != nil {
		return c, err
	}
	h, err := readHead(ctx, tx, b, ref.ProposalID)
	if err != nil {
		return c, err
	}
	p := h.Version.Payload
	if actor != b.OwnerID || h.State != approved || ref != h.Version.Reference() || c.approvedAt < p.IssuedAt || c.approvedAt >= p.ExpiresAt {
		return c, proposal.ErrIntegrity
	}
	c.terms = h.Version
	c.order = broker.LimitOrder{Symbol: p.Symbol, ClientOrderID: c.intent.ClientOrderID, Side: p.Side, Type: p.OrderType, TimeInForce: p.TimeInForce, Price: p.LimitPrice, Quantity: p.Quantity}
	return c, c.order.Validate()
}

// An orphaned, mapped, reflected or altered reservation cannot be used as proof of an unsent order.
func (c dispatchSelection) verifiedHold(ctx context.Context, tx pgx.Tx) (decimal.Decimal, error) {
	var asset string
	var amount, fee, exposure decimal.Decimal
	err := tx.QueryRow(ctx, `SELECT asset,amount::text,fee_buffer_usdt::text,exposure_usdt::text FROM reservations r
		WHERE r.intent_id=$1 AND NOT r.reflected
		AND NOT EXISTS(SELECT 1 FROM intent_order_mappings m WHERE m.intent_id=r.intent_id)
		AND NOT EXISTS(SELECT 1 FROM replay_dispatch_events d WHERE d.intent_id=r.intent_id)`, c.intent.ID).Scan(&asset, &amount, &fee, &exposure)
	if errors.Is(err, pgx.ErrNoRows) {
		return fee, evidence.ErrCorrupt
	}
	if err != nil {
		return fee, err
	}
	price, qty, err := c.terms.Payload.Amounts()
	if err != nil {
		return fee, err
	}
	if c.order.Side == "BUY" {
		if asset != "USDT" || !exposure.Equal(price.Mul(qty)) || !amount.Equal(exposure.Add(fee)) {
			return fee, evidence.ErrCorrupt
		}
	} else if asset != strings.TrimSuffix(c.order.Symbol, "USDT") || !amount.Equal(qty) || !exposure.IsZero() {
		return fee, evidence.ErrCorrupt
	}
	return fee, nil
}

func (s *ReplaySender) checkTerms(c dispatchSelection, at int64) error {
	if at < c.approvedAt {
		return proposal.ErrTime
	}
	rules, err := s.rules(c.order.Symbol)
	if err != nil {
		return err
	}
	return c.terms.CheckReview(c.terms.Reference(), c.terms.Payload.Binding, at, rules)
}

type dispatchReview struct {
	risk ReviewedRisk
	at   int64
}

func (s *ReplaySender) review(ctx context.Context, tx pgx.Tx, c dispatchSelection, version int64, fee decimal.Decimal) (dispatchReview, error) {
	pre := dispatchReview{at: s.now().UnixMilli()}
	if err := s.checkTerms(c, pre.at); err != nil {
		return pre, err
	}
	r, err := reviewReplayOrder(ctx, tx, c.terms, pre.at, c.intent.ID)
	if err != nil {
		return pre, err
	}
	pre.risk = r
	observed, protection, err := latestProtection(ctx, tx, s.binding)
	if err != nil {
		return pre, err
	}
	if err = r.lockPrices(ctx, tx); err != nil {
		return pre, err
	}
	priceErr := checkLatestPrices(ctx, tx, r.quotes, s.now().UnixMilli())
	final := s.now().UnixMilli()
	if final < pre.at {
		return pre, proposal.ErrTime
	}
	pre.at = final
	if priceErr != nil {
		return pre, priceErr
	}
	if err = s.checkTerms(c, final); err != nil {
		return pre, err
	}
	if err = r.checkInputs(c.terms, version, final); err != nil {
		return pre, err
	}
	if observed != r.AccountAsOf {
		return pre, evidence.ErrStale
	}
	if err = r.applyReplayDrawdown(protection, c.order.Side, final); err != nil {
		return pre, err
	}
	if r.capacity.Reason != risk.Allow {
		return pre, r.capacity.Reason
	}
	if !fee.Equal(r.capacity.Fee) {
		return pre, ErrRiskReview
	}
	return pre, nil
}

// Only a proven pre-wire business failure or an explicit venue rejection permits release.
// A storage or integrity error rolls back and keeps the hold.
func abortReason(err error) bool {
	var reason risk.Reason
	return errors.As(err, &reason) || errors.Is(err, proposal.ErrExpired) || errors.Is(err, evidence.ErrStale) ||
		errors.Is(err, proposal.ErrTerms) || errors.Is(err, proposal.ErrRules) || errors.Is(err, ErrRiskVersion) || errors.Is(err, ErrRiskReview)
}

func (s *ReplaySender) move(ctx context.Context, tx pgx.Tx, c dispatchSelection, to, reason string, at, version int64, facts any) error {
	if !evidence.ValidTime(at) {
		return proposal.ErrTime
	}
	tag, err := tx.Exec(ctx, "UPDATE order_intents SET state=$3 WHERE intent_id=$1 AND state=$2", c.intent.ID, c.intent.State, to)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return evidence.ErrConflict
	}
	var asset, amount *string
	if to == "ABORTED" || to == "REJECTED" {
		err = tx.QueryRow(ctx, `DELETE FROM reservations r WHERE intent_id=$1 AND NOT reflected
			AND NOT EXISTS(SELECT 1 FROM intent_order_mappings m WHERE m.intent_id=r.intent_id)
			RETURNING asset,amount::text`, c.intent.ID).Scan(&asset, &amount)
		if err != nil {
			return err
		}
	}
	raw, err := json.Marshal(facts)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version,facts,released_asset,released_amount)
		VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9::text::numeric)`, c.intent.ID, c.intent.State, to, reason, at, version, raw, asset, amount)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", s.scope.Epoch)
	return err
}

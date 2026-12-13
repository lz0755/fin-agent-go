package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/shopspring/decimal"
)

// ConfirmReplayCapacity evaluates the offline allocation policy from durable data under the active epoch lock.
func (p Proposals) ConfirmReplayCapacity(ctx context.Context, b proposal.Binding, ref proposal.Reference, rules proposal.RuleSnapshot) (Intent, error) {
	if b.Environment != config.Replay {
		return Intent{}, evidence.ErrScope
	}
	return p.Confirm(ctx, b, ref, rules, reviewReplayCapacity)
}

func reviewReplayCapacity(ctx context.Context, db RiskReader, v proposal.Version, at int64) (ReviewedRisk, error) {
	r, err := reviewReplayOrder(ctx, db, v, at, 0)
	if err != nil || v.Payload.Side != "BUY" || r.capacity.Reason != risk.Allow {
		return r, err
	}
	var check StartupCheck
	err = db.QueryRow(ctx, `SELECT check_id,result,snapshot_at FROM replay_startup_checks
	    WHERE epoch=$1 ORDER BY check_id DESC LIMIT 1`, v.Payload.Epoch).Scan(&r.capacity.StartupCheckID, &check.Result, &check.SnapshotAt)
	r.capacity.StartupResult = check.Result
	if errors.Is(err, pgx.ErrNoRows) {
		return r, nil
	}
	if err == nil && !check.allows("BUY", r.AccountAsOf) {
		r.capacity.Reason = risk.ReconciliationRequired
	}
	return r, err
}

// At dispatch the current order is evaluated once as a new effect. The caller has
// separately verified its own complete READY reservation. Other holds still count.
func reviewReplayOrder(ctx context.Context, db RiskReader, v proposal.Version, at, ownIntent int64) (ReviewedRisk, error) {
	b := v.Payload.Binding
	if b.Environment != config.Replay {
		return ReviewedRisk{}, evidence.ErrScope
	}
	var snapshot ledger.Snapshot
	var raw []byte
	var observed, portfolio int64
	var stateHash string
	var nav decimal.Decimal
	err := db.QueryRow(ctx, `SELECT s.payload,s.observed_at,s.state_hash,s.managed_nav::text,e.portfolio_version
		FROM account_epochs e JOIN account_snapshots s USING(mode,account_id,epoch)
		WHERE e.mode=$1 AND e.account_id=$2 AND e.epoch=$3 AND e.active
		ORDER BY s.observed_at DESC LIMIT 1`, b.Environment, b.AccountID, b.Epoch).Scan(&raw, &observed, &stateHash, &nav, &portfolio)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReviewedRisk{}, evidence.ErrMissing
	}
	if err != nil {
		return ReviewedRisk{}, err
	}
	if err := config.Decode(raw, &snapshot); err != nil || observed != snapshot.ObservedAt {
		return ReviewedRisk{}, evidence.ErrCorrupt
	}
	holds, err := readRiskHolds(ctx, db, b, ownIntent)
	if err != nil {
		return ReviewedRisk{}, err
	}
	d, err := risk.ReplayCapacity(v.Payload, snapshot, holds, at)
	if err != nil {
		return ReviewedRisk{}, err
	}
	if !nav.Equal(d.ManagedNAV) || snapshot.BusinessHash() != stateHash {
		return ReviewedRisk{}, evidence.ErrCorrupt
	}
	return ReviewedRisk{Binding: b, Reference: v.Reference(), PortfolioVersion: portfolio, PolicyVersion: risk.PolicyVersion,
		AccountAsOf: observed, QuoteAsOf: d.QuoteAsOf, FeeBufferUSDT: d.Fee.String(), capacity: &d, quotes: snapshot.Quotes}, nil
}

func readRiskHolds(ctx context.Context, db RiskReader, b proposal.Binding, ownIntent int64) ([]risk.Hold, error) {
	rows, err := db.Query(ctx, `SELECT i.state,h.owner_id,a.proposal_id,a.version,a.payload_hash,v.payload,
		COALESCE(r.asset,''),COALESCE(r.amount::text,'0'),COALESCE(r.fee_buffer_usdt::text,'0'),
		COALESCE(r.exposure_usdt::text,'0'),COALESCE(r.reflected,false),
		COALESCE(m.external_order_id,0),COALESCE(m.reflected_at,0),COALESCE(m.symbol,''),
		(m.intent_id IS NULL OR (m.mode,m.account_id,m.epoch)=(h.mode,h.account_id,h.epoch))
		FROM proposal_heads h JOIN approvals a USING(proposal_id)
		JOIN proposal_versions v ON (v.proposal_id,v.version,v.payload_hash)=(a.proposal_id,a.version,a.payload_hash)
		JOIN order_intents i USING(approval_id)
		LEFT JOIN reservations r USING(intent_id) LEFT JOIN intent_order_mappings m USING(intent_id)
		WHERE h.mode=$1 AND h.account_id=$2 AND h.epoch=$3 AND i.intent_id<>$4
		AND (r.intent_id IS NOT NULL OR i.state IN ('READY','DISPATCHING','SUBMISSION_UNKNOWN') OR
		    (i.state='ACKNOWLEDGED' AND NOT EXISTS (SELECT 1 FROM replay_fill_settlements f
		        WHERE f.intent_id=i.intent_id AND f.settled_quantity=f.original_quantity)
		        AND NOT EXISTS(SELECT 1 FROM replay_terminal_releases z WHERE z.intent_id=i.intent_id AND z.epoch=h.epoch)))
		ORDER BY i.intent_id`, b.Environment, b.AccountID, b.Epoch, ownIntent)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var holds []risk.Hold
	for rows.Next() {
		var h risk.Hold
		var raw []byte
		var ref proposal.Reference
		var owner, mappedSymbol string
		var scopeOK bool
		err := rows.Scan(&h.State, &owner, &ref.ProposalID, &ref.Version, &ref.PayloadHash, &raw,
			&h.Asset, &h.Amount, &h.Fee, &h.NominalExposure, &h.Reflected, &h.ExternalOrderID, &h.ReflectedAt, &mappedSymbol, &scopeOK)
		if err != nil {
			return nil, err
		}
		original := proposal.Version{PayloadHash: ref.PayloadHash}
		ownerBinding := b
		ownerBinding.OwnerID = owner
		if err := config.Decode(raw, &original.Payload); err != nil || original.CheckReference(ref, ownerBinding) != nil ||
			!scopeOK || (h.ExternalOrderID > 0 && mappedSymbol != original.Payload.Symbol) || h.Asset == "" {
			return nil, evidence.ErrCorrupt
		}
		h.Symbol, h.Side = original.Payload.Symbol, original.Payload.Side
		h.Price, h.OriginalQuantity, err = original.Payload.Amounts()
		if err != nil {
			return nil, err
		}
		holds = append(holds, h)
	}
	return holds, rows.Err()
}

func recordCapacity(ctx context.Context, tx pgx.Tx, v proposal.Version, r ReviewedRisk, at int64, intentID *int64) error {
	facts, err := json.Marshal(r.capacity)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO risk_decisions(proposal_id,version,payload_hash,policy_version,portfolio_version,
		account_as_of,quote_as_of,reviewed_at,reason,facts,intent_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11)`,
		v.Payload.ProposalID, v.Payload.Version, v.PayloadHash, r.PolicyVersion, r.PortfolioVersion, r.AccountAsOf, r.QuoteAsOf,
		at, string(r.capacity.Reason), facts, intentID)
	return err
}

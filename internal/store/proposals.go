package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

const pending = "PENDING_APPROVAL"
const approved = "APPROVED"

var ErrProposalDecided = errors.New("PROPOSAL_ALREADY_DECIDED")

// Proposals persists manual proposal terms. The caller supplies an authenticated server binding.
// Now is the server clock, or the recording clock for replay. A nil clock uses wall time.
type Proposals struct {
	Pool          *pgxpool.Pool
	Now           func() time.Time
	tx            pgx.Tx // The caller owns the surrounding business transaction when set.
	ResearchCheck ResearchCheck
}

func (p Proposals) transaction(ctx context.Context, fn func(pgx.Tx) error) error {
	if p.tx != nil {
		return fn(p.tx)
	}
	return pgx.BeginTxFunc(ctx, p.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, fn)
}

func (p Proposals) nowMillis() int64 {
	if p.Now != nil {
		return p.Now().UnixMilli()
	}
	return time.Now().UnixMilli()
}

type ResearchCheck func(context.Context, pgx.Tx, string, string, proposal.Version) error

var ErrResearchIneligible = errors.New("RESEARCH_PROPOSAL_INELIGIBLE")

func (p Proposals) checkResearch(ctx context.Context, tx pgx.Tx, h ProposalHead) error {
	if h.ResearchRunID == "" {
		return nil
	}
	if p.ResearchCheck == nil {
		return ErrResearchIneligible
	}
	var hash string
	if err := tx.QueryRow(ctx, "SELECT report_hash FROM research_approval_handoffs WHERE run_id=$1 AND proposal_id=$2", h.ResearchRunID, h.Version.Payload.ProposalID).Scan(&hash); err != nil {
		return err
	}
	return p.ResearchCheck(ctx, tx, h.ResearchRunID, hash, h.Version)
}

type ProposalHead struct {
	Version       proposal.Version
	State         string
	ResearchRunID string
}

type rowReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func lockPortfolio(ctx context.Context, tx pgx.Tx, b proposal.Binding) (int64, error) {
	var version int64
	var paused bool
	err := tx.QueryRow(ctx, `SELECT portfolio_version,COALESCE((to_jsonb(e)->>'reset_paused')::boolean,false) FROM account_epochs e
		WHERE mode=$1 AND account_id=$2 AND epoch=$3 AND active FOR UPDATE`,
		b.Environment, b.AccountID, b.Epoch).Scan(&version, &paused)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, evidence.ErrScope
	}
	if err == nil && paused {
		return 0, ErrEpochPaused
	}
	if err == nil && version == 0 {
		return 0, evidence.ErrMissing
	}
	return version, err
}

func lockActionPortfolio(ctx context.Context, tx pgx.Tx, b proposal.Binding) (int64, error) {
	if err := requireOrdinaryDatabase(ctx, tx); err != nil {
		return 0, err
	}
	return lockPortfolio(ctx, tx, b)
}

func readHead(ctx context.Context, db rowReader, b proposal.Binding, id string) (ProposalHead, error) {
	var h ProposalHead
	var raw []byte
	var number int64
	err := db.QueryRow(ctx, `SELECT h.state,h.current_version,v.payload,v.payload_hash,COALESCE(to_jsonb(h)->>'research_run_id','')
		FROM proposal_heads h JOIN proposal_versions v ON (v.proposal_id,v.version)=(h.proposal_id,h.current_version)
		JOIN account_epochs e USING(mode,account_id,epoch)
		WHERE h.proposal_id=$1 AND h.mode=$2 AND h.account_id=$3 AND h.epoch=$4 AND h.owner_id=$5 AND e.active`,
		id, b.Environment, b.AccountID, b.Epoch, b.OwnerID).Scan(&h.State, &number, &raw, &h.Version.PayloadHash, &h.ResearchRunID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ProposalHead{}, evidence.ErrScope
	}
	if err != nil {
		return ProposalHead{}, err
	}
	if err := config.Decode(raw, &h.Version.Payload); err != nil {
		return ProposalHead{}, proposal.ErrIntegrity
	}
	ref := proposal.Reference{ProposalID: id, Version: number, PayloadHash: h.Version.PayloadHash}
	if err := h.Version.CheckReference(ref, b); err != nil {
		return ProposalHead{}, proposal.ErrIntegrity
	}
	return h, nil
}

func (p Proposals) Current(ctx context.Context, b proposal.Binding, id string) (ProposalHead, error) {
	return readHead(ctx, p.Pool, b, id)
}

func appendVersion(ctx context.Context, tx pgx.Tx, v proposal.Version) error {
	raw, err := json.Marshal(v.Payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO proposal_versions(proposal_id,version,payload,payload_hash)
		VALUES($1,$2,$3,$4)`, v.Payload.ProposalID, v.Payload.Version, raw, v.PayloadHash)
	return err
}

func auditProposal(ctx context.Context, tx pgx.Tx, v proposal.Version, action string, at int64, intentID *int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO audit_events(proposal_id,version,action,actor,recorded_at,intent_id)
		VALUES($1,$2,$3,$4,$5,$6)`, v.Payload.ProposalID, v.Payload.Version, action, v.Payload.OwnerID, at, intentID)
	return err
}

func (p Proposals) Create(ctx context.Context, b proposal.Binding, id string, d proposal.Draft, rules proposal.RuleSnapshot) (proposal.Version, error) {
	var v proposal.Version
	err := p.transaction(ctx, func(tx pgx.Tx) error {
		if _, err := lockActionPortfolio(ctx, tx, b); err != nil {
			return err
		}
		var err error
		v, err = proposal.New(id, b, p.nowMillis(), d, rules)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO proposal_heads(proposal_id,mode,account_id,epoch,owner_id,current_version,state)
			VALUES($1,$2,$3,$4,$5,1,'PENDING_APPROVAL')`, id, b.Environment, b.AccountID, b.Epoch, b.OwnerID); err != nil {
			return err
		}
		if err := appendVersion(ctx, tx, v); err != nil {
			return err
		}
		return auditProposal(ctx, tx, v, "CREATED", v.Payload.IssuedAt, nil)
	})
	if err != nil {
		return proposal.Version{}, err
	}
	return v, nil
}

// Every writer locks the active account epoch first, then reads the current head in a new statement.
func (p Proposals) onSelection(ctx context.Context, b proposal.Binding, ref proposal.Reference, work func(pgx.Tx, ProposalHead, int64) error) error {
	return p.transaction(ctx, func(tx pgx.Tx) error {
		portfolio, err := lockActionPortfolio(ctx, tx, b)
		if err != nil {
			return err
		}
		h, err := readHead(ctx, tx, b, ref.ProposalID)
		if err != nil {
			return err
		}
		if ref != h.Version.Reference() {
			return proposal.ErrReference
		}
		return work(tx, h, portfolio)
	})
}

// Every intent references an approval. An existing approval blocks mutation even with an inconsistent head.
func changePending(ctx context.Context, tx pgx.Tx, old proposal.Reference, nextVersion int64, state string) error {
	tag, err := tx.Exec(ctx, `UPDATE proposal_heads h SET current_version=$4,state=$5
		WHERE h.proposal_id=$1 AND h.current_version=$2 AND h.state='PENDING_APPROVAL'
		AND EXISTS (SELECT 1 FROM proposal_versions v WHERE v.proposal_id=h.proposal_id AND v.version=$2 AND v.payload_hash=$3)
		AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.proposal_id=h.proposal_id)`,
		old.ProposalID, old.Version, old.PayloadHash, nextVersion, state)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrProposalDecided
	}
	return err
}

func (p Proposals) ReviseAmount(ctx context.Context, b proposal.Binding, ref proposal.Reference, amount string, rules proposal.RuleSnapshot) (proposal.Version, error) {
	var next proposal.Version
	err := p.onSelection(ctx, b, ref, func(tx pgx.Tx, h ProposalHead, _ int64) error {
		if h.State != pending {
			return ErrProposalDecided
		}
		var err error
		if err = p.checkResearch(ctx, tx, h); err != nil {
			return err
		}
		next, err = h.Version.ReviseAmount(ref, b, p.nowMillis(), amount, rules)
		if err != nil {
			return err
		}
		if err := changePending(ctx, tx, ref, next.Payload.Version, pending); err != nil {
			return err
		}
		if err := appendVersion(ctx, tx, next); err != nil {
			return err
		}
		return auditProposal(ctx, tx, next, "AMOUNT_REVISED", next.Payload.IssuedAt, nil)
	})
	if err != nil {
		return proposal.Version{}, err
	}
	return next, nil
}

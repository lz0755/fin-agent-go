package store

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

var ErrResearchCheckpoint = errors.New("RESEARCH_CHECKPOINT_INVALID")

// The original reference belongs to the research pause. Current terms and order state
// are read from the business ledger even after a pause has been consumed.
type ResearchHandoff struct {
	RunID      string              `json:"run_id"`
	Initial    proposal.Reference  `json:"initial_proposal"`
	Current    proposal.Reference  `json:"current_proposal"`
	State      string              `json:"proposal_state"`
	Expires    int64               `json:"expires_at"`
	Stage      string              `json:"research_state"`
	Intent     *Intent             `json:"intent,omitempty"`
	ResumedAt  *time.Time          `json:"resumed_at,omitempty"`
	Resolution string              `json:"resolution,omitempty"`
	Resolved   *proposal.Reference `json:"resolved_proposal,omitempty"`

	RequestedAmount string `json:"requested_usdt"`
	ReportHash      string `json:"research_report_sha256"`
	Workflow        string `json:"workflow_version"`
	Checkpoint      string `json:"-"`
	Interrupt       string `json:"-"`
	CheckpointHash  string `json:"-"`
}

// WithResearchReview uses the same restore guard, epoch lock and business transaction
// as the operator console. An Eino checkpoint and the first pending proposal commit together.
func (r RiskResumer) WithResearchReview(ctx context.Context, fn func(pgx.Tx, proposal.Binding, Proposals) error) error {
	return r.withLockedPortfolio(ctx, func(tx pgx.Tx, b proposal.Binding, _ int64, _ *os.File) error {
		return fn(tx, b, Proposals{Pool: r.Accounts.Pool, Now: r.Now, tx: tx, ResearchCheck: r.ResearchCheck})
	})
}

// CreateResearchProposal selects a fresh quote and stages the initial terms. The caller
// saves the precheck after the checkpoint, before committing the surrounding transaction.
func (p Proposals) CreateResearchProposal(ctx context.Context, b proposal.Binding, runID, symbol, side, amount string) (proposal.Version, error) {
	var empty proposal.Version
	if p.tx == nil || !config.ValidIdentifier(runID) || (side != "BUY" && side != "SELL") {
		return empty, evidence.ErrInvalid
	}
	var raw []byte
	var at int64
	err := p.tx.QueryRow(ctx, `SELECT payload,observed_at FROM account_snapshots WHERE mode=$1 AND account_id=$2 AND epoch=$3 ORDER BY observed_at DESC LIMIT 1`, b.Environment, b.AccountID, b.Epoch).Scan(&raw, &at)
	if err != nil {
		return empty, err
	}
	snap, err := resumeSnapshot(raw, at)
	if err != nil {
		return empty, err
	}
	if _, err = checkResumePrices(ctx, p.tx, snap, p.nowMillis()); err != nil {
		return empty, err
	}
	draft := proposal.Draft{Symbol: symbol, Side: side, QuoteAmount: amount}
	for _, q := range snap.Quotes {
		if q.Symbol == symbol {
			draft.LimitPrice = q.Ask
			if side == "SELL" {
				draft.LimitPrice = q.Bid
			}
			break
		}
	}
	if draft.LimitPrice == "" {
		return empty, evidence.ErrMissing
	}
	rules, err := proposal.ReplayRules(symbol)
	if err != nil {
		return empty, err
	}
	v, err := p.Create(ctx, b, "p-"+rand.Text(), draft, rules)
	if err != nil {
		return empty, err
	}
	_, err = p.tx.Exec(ctx, "UPDATE proposal_heads SET research_run_id=$2 WHERE proposal_id=$1", v.Payload.ProposalID, runID)
	return v, err
}

// SaveResearchPreview makes the fresh business precheck the last write before commit.
func (p Proposals) SaveResearchPreview(ctx context.Context, v proposal.Version) error {
	if p.tx == nil {
		return evidence.ErrInvalid
	}
	return saveProposalPreview(ctx, p.tx, v, p.nowMillis())
}

func ReadResearchHandoff(ctx context.Context, tx pgx.Tx, b proposal.Binding, id string, byRun bool) (ResearchHandoff, error) {
	var v ResearchHandoff
	if !config.ValidIdentifier(id) {
		return v, evidence.ErrInvalid
	}
	var resolved proposal.Reference
	err := tx.QueryRow(ctx, `SELECT x.run_id,x.proposal_id,x.initial_version,x.initial_hash,x.requested_usdt::text,x.report_hash,x.workflow_version,x.checkpoint_id,x.interrupt_id,x.checkpoint_hash,x.resumed_at,COALESCE(x.resolved_version,0),COALESCE(x.resolved_hash,''),COALESCE(x.resolution,'')
      FROM research_approval_handoffs x JOIN proposal_heads h ON h.proposal_id=x.proposal_id AND h.research_run_id=x.run_id
      JOIN account_epochs e ON (e.mode,e.account_id,e.epoch)=(h.mode,h.account_id,h.epoch)
      WHERE (CASE WHEN $1 THEN x.run_id ELSE x.proposal_id END)=$2 AND (h.mode,h.account_id,h.epoch,h.owner_id)=($3,$4,$5,$6) AND e.active`,
		byRun, id, b.Environment, b.AccountID, b.Epoch, b.OwnerID).Scan(&v.RunID, &v.Initial.ProposalID, &v.Initial.Version, &v.Initial.PayloadHash, &v.RequestedAmount, &v.ReportHash, &v.Workflow, &v.Checkpoint, &v.Interrupt, &v.CheckpointHash, &v.ResumedAt, &resolved.Version, &resolved.PayloadHash, &v.Resolution)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, evidence.ErrMissing
	}
	if err != nil {
		return v, err
	}
	h, err := readHead(ctx, tx, b, v.Initial.ProposalID)
	if err != nil {
		return v, err
	}
	v.Current, v.State, v.Expires = h.Version.Reference(), h.State, h.Version.Payload.ExpiresAt
	v.Stage = "WAITING"
	if v.ResumedAt != nil {
		resolved.ProposalID = v.Initial.ProposalID
		v.Resolved = &resolved
		v.Stage = "RESUMED"
	}
	if h.State == approved {
		i, err := existingIntent(ctx, tx, v.Current)
		if err != nil {
			return v, err
		}
		v.Intent = &i
	}
	return v, nil
}

// ResearchHandoff is a status read and works independently of an Eino runtime or a compute service.
func (r RiskResumer) ResearchHandoff(ctx context.Context, b proposal.Binding, id string, byRun bool) (ResearchHandoff, error) {
	var result ResearchHandoff
	if b.OwnerID != r.Owner || b.AccountID != r.Accounts.AccountID || b.Environment != config.Replay || b.Environment != r.Accounts.Mode {
		return result, evidence.ErrScope
	}
	err := pgx.BeginTxFunc(ctx, r.Accounts.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		result, err = ReadResearchHandoff(ctx, tx, b, id, byRun)
		return err
	})
	return result, err
}

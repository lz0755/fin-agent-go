package research

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type ApprovalWorkflow struct {
	Archive  store.Archive
	Operator store.RiskResumer
}

// Prepare links at most one business proposal to a run. Losing the commit reply
// is safe because a repeat uses the committed run, exact amount, owner and epoch.
func (w ApprovalWorkflow) Prepare(ctx context.Context, runID, requested string) (store.ResearchHandoff, error) {
	var result store.ResearchHandoff
	amount, err := evidence.ParseAmount(requested, false)
	if err != nil || !config.ValidIdentifier(runID) {
		return result, evidence.ErrInvalid
	}
	err = w.Operator.WithResearchReview(ctx, func(tx pgx.Tx, b proposal.Binding, book store.Proposals) error {
		existing, err := store.ReadResearchHandoff(ctx, tx, b, runID, true)
		if err == nil {
			if existing.RequestedAmount != amount.String() {
				return evidence.ErrConflict
			}
			result = existing
			return nil
		}
		if !errors.Is(err, evidence.ErrMissing) {
			return err
		}
		var alreadyBound bool
		if err = tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM research_approval_handoffs WHERE run_id=$1)", runID).Scan(&alreadyBound); err != nil {
			return err
		}
		if alreadyBound {
			return evidence.ErrScope
		}
		report, hash, err := record.ApprovalEvidence(ctx, tx, w.Archive, b, runID)
		if err != nil {
			return err
		}
		err = book.CreateResearchProposal(ctx, b, runID, report.Spec.Scope.Symbol, report.Decision.Action, amount.String(), func(v proposal.Version) error {
			return saveResearchPause(ctx, tx, report, hash, amount.String(), v)
		})
		if err != nil {
			return err
		}
		result, err = store.ReadResearchHandoff(ctx, tx, b, runID, true)
		return err
	})
	if err != nil {
		return store.ResearchHandoff{}, err
	}
	return result, nil
}

func saveResearchPause(ctx context.Context, tx pgx.Tx, report record.Report, hash, amount string, v proposal.Version) error {
	saved, err := savedApproval(report, hash, v.Reference(), v.Payload.Binding)
	if err != nil {
		return err
	}
	cp := approvalCheckpoint{tx: tx, key: rand.Text()}
	interrupt, err := interruptApproval(ctx, &cp, saved)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO research_approval_handoffs(run_id,proposal_id,initial_version,initial_hash,report_hash,requested_usdt,workflow_version,checkpoint_id,interrupt_id,checkpoint_hash)
            VALUES($1,$2,$3,$4,$5,$6::text::numeric,$7,$8,$9,$10)`, report.ID, v.Payload.ProposalID, v.Payload.Version, v.PayloadHash, hash, amount, approvalWorkflow, cp.key, interrupt, cp.hash)
	return err
}

func (w ApprovalWorkflow) resolution(link store.ResearchHandoff) string {
	if link.State != "PENDING_APPROVAL" {
		return link.State
	}
	now := time.Now
	if w.Operator.Now != nil {
		now = w.Operator.Now
	}
	if now().UnixMilli() >= link.Expires {
		return "EXPIRED"
	}
	return ""
}

// Resume never approves, revises or dispatches. A duplicate successful wake only
// reads the existing resolution and the latest order intent in the active scope.
func (w ApprovalWorkflow) Resume(ctx context.Context, proposalID string, version int64) (store.ResearchHandoff, error) {
	var result store.ResearchHandoff
	if !config.ValidIdentifier(proposalID) || version < 1 {
		return result, evidence.ErrInvalid
	}
	err := w.Operator.WithResearchReview(ctx, func(tx pgx.Tx, b proposal.Binding, _ store.Proposals) error {
		link, err := store.ReadResearchHandoff(ctx, tx, b, proposalID, false)
		if err != nil {
			return err
		}
		result = link
		if link.Current.Version != version {
			return proposal.ErrReference
		}
		if link.ResumedAt != nil || w.resolution(link) == "" {
			return nil
		}
		if link.Workflow != approvalWorkflow {
			return errCheckpoint
		}
		report, hash, err := record.ApprovalEvidence(ctx, tx, w.Archive, b, link.RunID)
		if err != nil {
			return err
		}
		if hash != link.ReportHash {
			return errCheckpoint
		}
		saved, err := savedApproval(report, hash, link.Initial, b)
		if err != nil {
			return err
		}
		cp := approvalCheckpoint{tx: tx, key: link.Checkpoint, hash: link.CheckpointHash}
		outcome, err := resumeApproval(ctx, &cp, saved, link, func(ctx context.Context) (string, error) {
			current, err := store.ReadResearchHandoff(ctx, tx, b, proposalID, false)
			if err != nil {
				return "", err
			}
			if current.Current != link.Current {
				return "", proposal.ErrReference
			}
			return w.resolution(current), nil
		})
		if err != nil {
			return err
		}
		if outcome != w.resolution(link) {
			return errCheckpoint
		}
		tag, err := tx.Exec(ctx, `UPDATE research_approval_handoffs SET resumed_at=clock_timestamp(),resolved_version=$2,resolved_hash=$3,resolution=$4
            WHERE proposal_id=$1 AND resumed_at IS NULL`, proposalID, version, link.Current.PayloadHash, outcome)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
		result, err = store.ReadResearchHandoff(ctx, tx, b, proposalID, false)
		return err
	})
	// Never publish an uncommitted resume. A subsequent status read reconciles an ambiguous commit.
	if err != nil && result.ResumedAt != nil {
		return store.ResearchHandoff{}, err
	}
	return result, err
}

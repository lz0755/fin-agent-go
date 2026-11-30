package store

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/shopspring/decimal"
)

var ErrRiskReview = errors.New("RISK_REVIEW_REQUIRED")
var ErrRiskVersion = errors.New("PORTFOLIO_VERSION_CHANGED")

// ReviewedRisk identifies the inputs used by the server's final risk policy.
type ReviewedRisk struct {
	Binding                proposal.Binding
	Reference              proposal.Reference
	PortfolioVersion       int64
	PolicyVersion          string
	AccountAsOf, QuoteAsOf int64
	FeeBufferUSDT          string
	capacity               *risk.Decision
}

// RiskReader exposes transaction-local data for pending orders and unreflected reservations.
type RiskReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// FinalRiskReview evaluates prefetched observations and the locked database state.
// No default policy is installed. A reviewer must reject inadmissible terms and perform no external I/O.
type FinalRiskReview func(context.Context, RiskReader, proposal.Version, int64) (ReviewedRisk, error)

type Intent struct {
	ID            int64  `json:"intent_id"`
	ClientOrderID string `json:"client_order_id"`
	State         string `json:"state"`
}

type hold struct {
	asset, amount, fee, exposure string
}

func (r ReviewedRisk) checkInputs(v proposal.Version, portfolio, at int64) error {
	if r.Binding != v.Payload.Binding {
		return evidence.ErrScope
	}
	if r.Reference != v.Reference() {
		return proposal.ErrReference
	}
	if r.PortfolioVersion != portfolio {
		return ErrRiskVersion
	}
	if strings.TrimSpace(r.PolicyVersion) == "" {
		return ErrRiskReview
	}
	for _, observed := range []int64{r.AccountAsOf, r.QuoteAsOf} {
		if !evidence.ValidTime(observed) || observed > at || at-observed > evidence.FreshMillis {
			return evidence.ErrStale
		}
	}
	return nil
}

func (r ReviewedRisk) reservation(v proposal.Version) (hold, error) {
	fee, err := evidence.ParseAmount(r.FeeBufferUSDT, v.Payload.Side == "SELL")
	if err != nil {
		return hold{}, ErrRiskReview
	}
	if v.Payload.Side == "SELL" {
		return hold{strings.TrimSuffix(v.Payload.Symbol, "USDT"), v.Payload.Quantity, fee.String(), "0"}, nil
	}
	text, err := v.Payload.GrossNotional()
	if err != nil {
		return hold{}, err
	}
	gross, err := decimal.NewFromString(text)
	if err != nil {
		return hold{}, err
	}
	return hold{"USDT", gross.Add(fee).String(), fee.String(), gross.String()}, nil
}

func existingIntent(ctx context.Context, tx pgx.Tx, ref proposal.Reference) (Intent, error) {
	var i Intent
	err := tx.QueryRow(ctx, `SELECT i.intent_id,i.client_order_id,i.state
		FROM approvals a JOIN order_intents i USING(approval_id)
		WHERE a.proposal_id=$1 AND a.version=$2 AND a.payload_hash=$3`,
		ref.ProposalID, ref.Version, ref.PayloadHash).Scan(&i.ID, &i.ClientOrderID, &i.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return Intent{}, proposal.ErrIntegrity
	}
	return i, err
}

func persistApproval(ctx context.Context, tx pgx.Tx, v proposal.Version, risk ReviewedRisk, h hold, at int64) (Intent, error) {
	p := v.Payload
	if err := changePending(ctx, tx, v.Reference(), p.Version, approved); err != nil {
		return Intent{}, err
	}
	var approvalID int64
	err := tx.QueryRow(ctx, `INSERT INTO approvals(proposal_id,version,payload_hash,actor,approved_at,
		policy_version,reviewed_portfolio_version,account_as_of,quote_as_of)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING approval_id`,
		p.ProposalID, p.Version, v.PayloadHash, p.OwnerID, at, risk.PolicyVersion, risk.PortfolioVersion, risk.AccountAsOf, risk.QuoteAsOf).Scan(&approvalID)
	if err != nil {
		return Intent{}, err
	}
	var i Intent
	err = tx.QueryRow(ctx, `INSERT INTO order_intents(approval_id,state) VALUES($1,'READY')
		RETURNING intent_id,client_order_id,state`, approvalID).Scan(&i.ID, &i.ClientOrderID, &i.State)
	if err != nil {
		return Intent{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO reservations(intent_id,asset,amount,fee_buffer_usdt,exposure_usdt)
		VALUES($1,$2,$3::text::numeric,$4::text::numeric,$5::text::numeric)`, i.ID, h.asset, h.amount, h.fee, h.exposure)
	if err != nil {
		return Intent{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO outbox(intent_id,kind,created_at) VALUES($1,'INTENT_READY',$2)`, i.ID, at); err != nil {
		return Intent{}, err
	}
	if _, err := tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", p.Epoch); err != nil {
		return Intent{}, err
	}
	if err := auditProposal(ctx, tx, v, approved, at, &i.ID); err != nil {
		return Intent{}, err
	}
	return i, nil
}

// Confirm returns the committed intent. An exact replay reads the existing state, even after expiry.
// A pending proposal can only transition with a matching final review and all companion records.
func (p Proposals) Confirm(ctx context.Context, b proposal.Binding, ref proposal.Reference, rules proposal.RuleSnapshot, review FinalRiskReview) (Intent, error) {
	var result Intent
	var denied error
	err := p.onSelection(ctx, b, ref, func(tx pgx.Tx, h ProposalHead, portfolio int64) error {
		if h.State == approved {
			var err error
			result, err = existingIntent(ctx, tx, ref)
			return err
		}
		if h.State != pending {
			return ErrProposalDecided
		}
		at := p.nowMillis()
		if err := h.Version.CheckReview(ref, b, at, rules); err != nil {
			return err
		}
		if review == nil {
			return ErrRiskReview
		}
		reviewed, err := review(ctx, tx, h.Version, at)
		if err != nil {
			return err
		}
		// Quote-only snapshots can advance the observation time without changing the portfolio version.
		var latestAccount int64
		var protection risk.Drawdown
		if err := tx.QueryRow(ctx, `SELECT s.observed_at,`+drawdownColumns+` FROM account_risk_observations s
			WHERE s.mode=$1 AND s.account_id=$2 AND s.epoch=$3 ORDER BY s.observed_at DESC LIMIT 1`,
			b.Environment, b.AccountID, b.Epoch).Scan(&latestAccount, &protection.BaselineAt, &protection.BaselineNAV,
			&protection.HaltAt, &protection.HaltBaselineAt, &protection.HaltBaselineNAV, &protection.HaltNAV); err != nil {
			return err
		}
		finalAt := p.nowMillis()
		if finalAt < at {
			return proposal.ErrTime
		}
		if err := h.Version.CheckReview(ref, b, finalAt, rules); err != nil {
			return err
		}
		if err := reviewed.checkInputs(h.Version, portfolio, finalAt); err != nil {
			return err
		}
		if reviewed.AccountAsOf != latestAccount {
			return evidence.ErrStale
		}
		if err := reviewed.applyReplayDrawdown(protection, h.Version.Payload.Side, finalAt); err != nil {
			return err
		}
		if reviewed.capacity != nil && reviewed.capacity.Reason != risk.Allow {
			// Commit only this negative decision. Return its business reason after COMMIT succeeds.
			denied = reviewed.capacity.Reason
			return recordCapacity(ctx, tx, h.Version, reviewed, finalAt, nil)
		}
		reservation, err := reviewed.reservation(h.Version)
		if err != nil {
			return err
		}
		result, err = persistApproval(ctx, tx, h.Version, reviewed, reservation, finalAt)
		if err != nil || reviewed.capacity == nil {
			return err
		}
		return recordCapacity(ctx, tx, h.Version, reviewed, finalAt, &result.ID)
	})
	if err != nil {
		return Intent{}, err
	}
	return result, denied
}

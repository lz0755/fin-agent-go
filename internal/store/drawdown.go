package store

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
)

// The caller holds the active epoch lock. The foreign key binds this trip to the
// observation written in the same transaction. Repeats never retrigger or release twice.
func (a Accounts) tripReplayDrawdown(ctx context.Context, tx pgx.Tx, epoch, observed int64, nav string) (bool, error) {
	if a.Mode != config.Replay {
		return false, nil
	}
	tag, err := tx.Exec(ctx, `INSERT INTO replay_drawdown_halts(mode,account_id,epoch,utc_day,triggered_at)
		SELECT mode,account_id,epoch,utc_day,$4 FROM daily_baselines
		WHERE mode=$1 AND account_id=$2 AND epoch=$3 AND start_at<=$4 AND utc_day=$5::text::date
		AND replay_drawdown_reached(nav,$6::text::numeric) ON CONFLICT(epoch) DO NOTHING`,
		a.Mode, a.AccountID, epoch, observed, evidence.UTCDay(observed), nav)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	_, err = tx.Exec(ctx, "SELECT abort_replay_ready_buys($1)", epoch)
	return true, err
}

// All fields belong to the same archived snapshot and its account epoch.
const drawdownColumns = `s.baseline_at,s.baseline_nav,s.halt_at,s.halt_baseline_at,s.halt_baseline_nav,s.halt_nav`

func latestProtection(ctx context.Context, db rowReader, b proposal.Binding) (int64, risk.Drawdown, error) {
	var observed int64
	var p risk.Drawdown
	err := db.QueryRow(ctx, `SELECT s.observed_at,`+drawdownColumns+` FROM account_risk_observations s
		WHERE s.mode=$1 AND s.account_id=$2 AND s.epoch=$3 ORDER BY s.observed_at DESC LIMIT 1`,
		b.Environment, b.AccountID, b.Epoch).Scan(&observed, &p.BaselineAt, &p.BaselineNAV,
		&p.HaltAt, &p.HaltBaselineAt, &p.HaltBaselineNAV, &p.HaltNAV)
	return observed, p, err
}

func (r ReviewedRisk) applyReplayDrawdown(protection risk.Drawdown, side string, at int64) error {
	if r.Binding.Environment != config.Replay {
		return nil
	}
	reason := protection.Admission(side, r.AccountAsOf, at)
	if r.capacity != nil {
		r.capacity.Drawdown = &protection
		if reason != risk.Allow {
			r.capacity.Reason = reason
		}
		return nil
	}
	if reason != risk.Allow {
		return reason
	}
	// A reduction during a pause must verify available assets from the account ledger.
	if protection.HaltAt != 0 || protection.BaselineAt == 0 {
		return ErrRiskReview
	}
	return nil
}

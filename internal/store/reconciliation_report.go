package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type PendingLookup struct {
	IntentID        int64  `json:"intent_id"`
	ClientOrderID   string `json:"client_order_id"`
	UnknownSince    int64  `json:"unknown_since"`
	NextLookupAt    int64  `json:"next_lookup_at"`
	Attempts        int64  `json:"attempts_reserved"`
	LastAttemptAt   *int64 `json:"last_attempt_at,omitempty"`
	LastResult      string `json:"last_result"`
	ManualReviewDue int64  `json:"manual_review_due_at"`
	EscalatedAt     *int64 `json:"escalated_at,omitempty"`
	Status          string `json:"status"`
	Asset           string `json:"reserved_asset"`
	Amount          string `json:"reserved_amount"`
}

type ReconciliationReport struct {
	Account  string          `json:"account_id"`
	Epoch    int64           `json:"account_epoch"`
	Recovery *RestoreState   `json:"backup_recovery,omitempty"`
	Stream   *StreamStatus   `json:"last_stream_observation,omitempty"`
	Startup  *StartupCheck   `json:"startup,omitempty"`
	Total    int64           `json:"unknown_count"`
	Manual   int64           `json:"manual_review_count"`
	Pending  []PendingLookup `json:"pending"`
}

// Reconciliation reports durable worker observations. Reading status cannot claim a lookup or change an order.
func (a Accounts) Reconciliation(ctx context.Context) (ReconciliationReport, error) {
	r := ReconciliationReport{Account: a.AccountID, Pending: []PendingLookup{}}
	if a.Mode != config.Replay {
		return r, evidence.ErrScope
	}
	err := pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, "SELECT epoch FROM account_epochs WHERE mode=$1 AND account_id=$2 AND active", a.Mode, a.AccountID).Scan(&r.Epoch)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrMissing
		}
		if err != nil {
			return err
		}
		guardErr := requireOrdinaryDatabase(ctx, tx)
		if errors.Is(guardErr, ErrRecoveryRequired) {
			st, err := readRestoreState(ctx, tx)
			if err != nil {
				return err
			}
			if st.Account != r.Account || st.Epoch != r.Epoch {
				return evidence.ErrScope
			}
			r.Recovery = &st
		} else if guardErr != nil {
			return guardErr
		}
		var check StartupCheck
		err = tx.QueryRow(ctx, `SELECT checked_at,snapshot_at,portfolio_version,result FROM replay_startup_checks
            WHERE epoch=$1 ORDER BY check_id DESC LIMIT 1`, r.Epoch).Scan(&check.CheckedAt, &check.SnapshotAt, &check.PortfolioVersion, &check.Result)
		if err == nil {
			r.Startup = &check
			if r.Recovery != nil {
				err = tx.QueryRow(ctx, "SELECT COALESCE(restore_gaps,'[]'::jsonb) FROM replay_startup_checks WHERE epoch=$1 ORDER BY check_id DESC LIMIT 1", r.Epoch).Scan(&check.RestoreGaps)
				if err != nil {
					return err
				}
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var stream StreamStatus
		err = tx.QueryRow(ctx, `SELECT state,reason,observed_at,connections,failures,retry_after_ms,ready_cursor,
            COALESCE((SELECT last_cursor FROM replay_event_cursors WHERE epoch=$1),0),
		    (SELECT count(*) FROM replay_stream_quarantine WHERE receiver_epoch=$1) FROM replay_stream_status WHERE epoch=$1`, r.Epoch).
			Scan(&stream.State, &stream.Reason, &stream.ObservedAt, &stream.Connections, &stream.Failures, &stream.RetryAfter, &stream.Cursor, &stream.PersistedCursor, &stream.Quarantined)
		if err == nil {
			r.Stream = &stream
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT j.intent_id,i.client_order_id,j.unknown_since,j.next_lookup_at,j.attempts,
            j.last_attempt_at,j.last_result,j.unknown_since+60001,j.escalated_at,r.asset,r.amount::text,
            count(*) OVER(),count(j.escalated_at) OVER() FROM replay_unknown_schedule j
            JOIN order_intents i USING(intent_id) LEFT JOIN reservations r USING(intent_id)
            WHERE j.epoch=$1 AND j.resolved_at IS NULL ORDER BY j.escalated_at NULLS LAST,j.unknown_since,j.intent_id LIMIT 100`, r.Epoch)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p PendingLookup
			if err = rows.Scan(&p.IntentID, &p.ClientOrderID, &p.UnknownSince, &p.NextLookupAt, &p.Attempts, &p.LastAttemptAt,
				&p.LastResult, &p.ManualReviewDue, &p.EscalatedAt, &p.Asset, &p.Amount, &r.Total, &r.Manual); err != nil {
				return err
			}
			p.Status = "SUBMISSION_UNKNOWN"
			if p.EscalatedAt != nil {
				p.Status = "MANUAL_REVIEW_REQUIRED"
			}
			r.Pending = append(r.Pending, p)
		}
		return rows.Err()
	})
	return r, err
}

package record

import (
	"context"
	jsonv2 "encoding/json/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	DualWorkflow = "dual-agent/v1"
	Shared       = "shared"
	Intel        = "intel"
	Counter      = "counter"
)

type Branch struct {
	Actor       string     `json:"actor"`
	Status      string     `json:"status"`
	Reason      string     `json:"reason,omitempty"`
	Started     *time.Time `json:"started_at,omitempty"`
	Finished    *time.Time `json:"finished_at,omitempty"`
	Result      *Outcome   `json:"result"`
	RecordIssue string     `json:"record_issue,omitempty"`
}

func readBranches(ctx context.Context, tx pgx.Tx, id string) ([]Branch, error) {
	rows, err := tx.Query(ctx, `SELECT actor,status,reason,started_at,finished_at,result FROM research_branches
		WHERE run_id=$1 ORDER BY CASE actor WHEN 'intel' THEN 1 ELSE 2 END`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var branches []Branch
	for rows.Next() {
		var b Branch
		var raw []byte
		if err := rows.Scan(&b.Actor, &b.Status, &b.Reason, &b.Started, &b.Finished, &raw); err != nil {
			return nil, err
		}
		if raw != nil && jsonv2.Unmarshal(raw, &b.Result, jsonv2.RejectUnknownMembers(true)) != nil {
			b.Result = nil
			b.RecordIssue = ErrInvalidDecision.Error()
		}
		branches = append(branches, b)
	}
	return branches, rows.Err()
}

// Reconcile branch states in the same transaction as the run's final event.
// Already published branch results survive a sibling failure or owner loss.
func CloseBranches(ctx context.Context, tx pgx.Tx, id, state, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE research_branches SET status=$2,reason=$3,finished_at=clock_timestamp()
		WHERE run_id=$1 AND status IN ('PENDING','RUNNING')`, id, state, reason)
	return err
}

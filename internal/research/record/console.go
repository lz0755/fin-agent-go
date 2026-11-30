package record

import (
	"context"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"time"
)

type RunSummary struct {
	ID      string    `json:"run_id"`
	Symbol  string    `json:"symbol"`
	Status  string    `json:"status"`
	Started time.Time `json:"started_at"`
}

// The cookie-authenticated console always reads the active replay epoch.
const consoleRuns = ` FROM research_runs r JOIN account_epochs e ON
    e.mode='replay' AND e.account_id=r.account_id AND e.active
    AND r.spec->'bindings'->>'account_epoch'=e.epoch::text
    WHERE r.account_id=$1 AND e.epoch=$2`

func (j Reader) Recent(ctx context.Context, epoch int64) ([]RunSummary, error) {
	rows, err := j.Pool.Query(ctx, `SELECT run_id,spec->'bindings'->>'symbol',status,started_at`+consoleRuns+` ORDER BY started_at DESC,run_id LIMIT 30`, j.Account, epoch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RunSummary{}
	for rows.Next() {
		var s RunSummary
		if err := rows.Scan(&s.ID, &s.Symbol, &s.Status, &s.Started); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (j Reader) CheckConsoleRun(ctx context.Context, epoch int64, id string) error {
	if !config.ValidIdentifier(id) {
		return evidence.ErrInvalid
	}
	var allowed bool
	err := j.Pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1"+consoleRuns+" AND run_id=$3)", j.Account, epoch, id).Scan(&allowed)
	if err == nil && !allowed {
		return ErrNotFound
	}
	return err
}

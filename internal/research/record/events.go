package record

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

var ErrCursor = errors.New("RESEARCH_EVENT_CURSOR_AHEAD")

type Event struct {
	RunID    string    `json:"run_id"`
	Seq      int64     `json:"seq"`
	Kind     string    `json:"kind"`
	State    string    `json:"state"`
	Reason   string    `json:"reason,omitempty"`
	CallID   *int64    `json:"call_id,omitempty"`
	Actor    string    `json:"actor,omitempty"`
	CallKind string    `json:"call_kind,omitempty"`
	Name     string    `json:"name,omitempty"`
	At       time.Time `json:"occurred_at"`
}
type EventPage struct {
	Latest   int64
	Terminal bool
	Events   []Event
}

func (j Reader) Events(ctx context.Context, id string, after int64) (EventPage, error) {
	var page EventPage
	if !config.ValidIdentifier(id) || !config.ValidIdentifier(j.Account) || after < 0 {
		return page, evidence.ErrInvalid
	}
	if err := j.reconcile(ctx, id); err != nil {
		return page, err
	}
	err := pgx.BeginTxFunc(ctx, j.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT status<>'RUNNING',(SELECT COALESCE(max(seq),0) FROM research_events WHERE run_id=$1)
			FROM research_runs WHERE run_id=$1 AND account_id=$2`, id, j.Account).Scan(&page.Terminal, &page.Latest)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if after > page.Latest {
			return ErrCursor
		}
		rows, err := tx.Query(ctx, `SELECT run_id,seq,kind,state,reason,call_id,COALESCE(call_kind,''),COALESCE(name,''),occurred_at,COALESCE((SELECT c.actor FROM research_calls c WHERE c.id=e.call_id), CASE WHEN kind='branch' THEN name END,'')
			FROM research_events e WHERE run_id=$1 AND seq>$2 ORDER BY seq LIMIT 16`, id, after)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e Event
			if err := rows.Scan(&e.RunID, &e.Seq, &e.Kind, &e.State, &e.Reason, &e.CallID, &e.CallKind, &e.Name, &e.At, &e.Actor); err != nil {
				return err
			}
			page.Events = append(page.Events, e)
		}
		return rows.Err()
	})
	return page, err
}

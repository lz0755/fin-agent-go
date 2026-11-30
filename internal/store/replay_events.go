package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// SyncDeliveries records up to one page of scoped notifications. A notification wakes an independent
// inventory read. An older event snapshot can never overwrite a more recent fill or order observation.
func (s *ReplaySender) SyncDeliveries(ctx context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var after int64
	err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
		return tx.QueryRow(ctx, "SELECT COALESCE((SELECT last_cursor FROM replay_event_cursors WHERE epoch=$1),0)", s.scope.Epoch).Scan(&after)
	})
	if err != nil {
		return 0, err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	page, err := s.venue.Events(readCtx, after, 100)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, s.eventProblem(ctx, "EVENT_READ_UNAVAILABLE")
	}
	if page == nil {
		return 0, s.eventProblem(ctx, "EVENT_READ_UNAVAILABLE")
	}
	if len(page) == 0 {
		if s.startup.Result == "EVENT_READ_UNAVAILABLE" {
			_, err = s.reconcileStartup(ctx)
		}
		return 0, err
	}
	if len(page) > 100 {
		return 0, s.eventProblem(ctx, "EVENT_EVIDENCE_CONFLICT")
	}
	for i, d := range page {
		o := d.Event.Order
		if d.Cursor != after+int64(i)+1 || d.Event.ID <= 0 || o.Scope != s.scope || o.ID <= 0 || !evidence.Symbol(o.Symbol) {
			return 0, s.eventProblem(ctx, "EVENT_EVIDENCE_CONFLICT")
		}
		if f := d.Event.Fill; f != nil && (f.Scope != s.scope || f.Symbol != o.Symbol || f.OrderID != o.ID || f.TradeID < 1) {
			return 0, s.eventProblem(ctx, "EVENT_EVIDENCE_CONFLICT")
		}
	}
	at := s.now().UnixMilli()
	if !evidence.ValidTime(at) {
		return 0, evidence.ErrInvalid
	}
	err = s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		for _, d := range page {
			raw, err := json.Marshal(d.Event)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `INSERT INTO replay_order_events(epoch,event_id,first_cursor,received_at,payload)
                VALUES($1,$2,$3,$4,$5::jsonb) ON CONFLICT(epoch,event_id) DO NOTHING`, s.scope.Epoch, d.Event.ID, d.Cursor, at, raw)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				var same bool
				if err = tx.QueryRow(ctx, "SELECT payload=$3::jsonb FROM replay_order_events WHERE epoch=$1 AND event_id=$2", s.scope.Epoch, d.Event.ID, raw).Scan(&same); err != nil {
					return err
				}
				if !same {
					return evidence.ErrConflict
				}
			}
		}
		tag, err := tx.Exec(ctx, `INSERT INTO replay_event_cursors(epoch,last_cursor) VALUES($1,$2)
            ON CONFLICT(epoch) DO UPDATE SET last_cursor=EXCLUDED.last_cursor WHERE replay_event_cursors.last_cursor=$3`, s.scope.Epoch, page[len(page)-1].Cursor, after)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
		return s.markEventCheck(ctx, tx, version, at, "ACCOUNT_RECHECK_REQUIRED")
	})
	if errors.Is(err, evidence.ErrConflict) {
		return 0, s.eventProblem(ctx, "EVENT_EVIDENCE_CONFLICT")
	}
	if err != nil {
		return 0, err
	}
	_, err = s.reconcileStartup(ctx)
	return len(page), err
}

func (s *ReplaySender) markEventCheck(ctx context.Context, tx pgx.Tx, version, at int64, code string) error {
	_, err := tx.Exec(ctx, `INSERT INTO replay_startup_checks(epoch,checked_at,portfolio_version,snapshot_at,result)
        SELECT $1,$2,$3,max(observed_at),$4 FROM account_snapshots WHERE epoch=$1`, s.scope.Epoch, at, version, code)
	return err
}

func (s *ReplaySender) eventProblem(ctx context.Context, code string) error {
	if s.startup.Result == code {
		return nil
	}
	at := s.now().UnixMilli()
	err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		return s.markEventCheck(ctx, tx, version, at, code)
	})
	if err == nil {
		s.startup = StartupCheck{CheckedAt: at, Result: code}
	}
	return err
}

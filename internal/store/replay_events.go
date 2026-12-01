package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// SyncDeliveries records up to one page of scoped notifications. A notification wakes an independent
// inventory read. An older event snapshot can never overwrite a more recent fill or order observation.
func (s *ReplaySender) SyncDeliveries(ctx context.Context) (int, error) {
	return s.syncDeliveries(ctx, false)
}

func (s *ReplaySender) deliveryCursor(ctx context.Context) (int64, error) {
	var after int64
	err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
		return tx.QueryRow(ctx, "SELECT COALESCE((SELECT last_cursor FROM replay_event_cursors WHERE epoch=$1),0)", s.scope.Epoch).Scan(&after)
	})
	return after, err
}

// Recovery reads the authoritative inventory even if the notification history is empty or unavailable.
func (s *ReplaySender) syncDeliveries(ctx context.Context, forceInventory bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	after, err := s.deliveryCursor(ctx)
	if err != nil {
		return 0, err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	page, readErr := s.venue.Events(readCtx, after, 100)
	cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	problem := ""
	var fault *broker.StreamFault
	switch {
	case errors.As(readErr, &fault):
		problem = "EVENT_EVIDENCE_CONFLICT"
	case readErr != nil || page == nil:
		problem = "EVENT_READ_UNAVAILABLE"
	case len(page) > 100:
		problem = "EVENT_EVIDENCE_CONFLICT"
	default:
		for i, d := range page {
			if d.Cursor != after+int64(i)+1 || !broker.ValidDelivery(s.scope, d) {
				problem = "EVENT_EVIDENCE_CONFLICT"
				break
			}
		}
	}
	if problem == "" && len(page) > 0 {
		err = s.recordDeliveries(ctx, after, page, "HTTP")
		if errors.Is(err, evidence.ErrConflict) {
			problem = "EVENT_EVIDENCE_CONFLICT"
		} else if err != nil {
			return 0, err
		}
	}
	if forceInventory || problem == "" && (len(page) > 0 || s.startup.Result == "EVENT_READ_UNAVAILABLE" || s.startup.Result == "EVENT_EVIDENCE_CONFLICT") {
		if _, err = s.reconcileStartup(ctx); err != nil {
			return 0, err
		}
	}
	if problem != "" {
		if problem == "EVENT_EVIDENCE_CONFLICT" && fault == nil {
			fault = broker.DeliveryPageFault(page)
		}
		return 0, s.eventProblem(ctx, problem, fault)
	}
	return len(page), nil
}

// The caller has validated the complete page and holds the worker mutex. Transaction rollback leaves the old cursor intact.
func (s *ReplaySender) recordDeliveries(ctx context.Context, after int64, page []broker.Delivery, source string) error {
	at := s.now().UnixMilli()
	if !evidence.ValidTime(at) {
		return evidence.ErrInvalid
	}
	return s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		for _, d := range page {
			raw, err := json.Marshal(d.Event)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `INSERT INTO replay_order_events(epoch,event_id,first_cursor,received_at,payload,received_via)
                VALUES($1,$2,$3,$4,$5::jsonb,$6) ON CONFLICT(epoch,event_id) DO NOTHING`, s.scope.Epoch, d.Event.ID, d.Cursor, at, raw, source)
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
}

func (s *ReplaySender) markEventCheck(ctx context.Context, tx pgx.Tx, version, at int64, code string) error {
	_, err := tx.Exec(ctx, `INSERT INTO replay_startup_checks(epoch,checked_at,portfolio_version,snapshot_at,result)
        SELECT $1,$2,$3,max(observed_at),$4 FROM account_snapshots WHERE epoch=$1`, s.scope.Epoch, at, version, code)
	return err
}

func (s *ReplaySender) eventProblem(ctx context.Context, code string, fault *broker.StreamFault) error {
	changed := s.startup.Result != code
	if !changed && fault == nil {
		return nil
	}
	at := s.now().UnixMilli()
	err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		if err := s.quarantine(ctx, tx, at, fault); err != nil || !changed {
			return err
		}
		return s.markEventCheck(ctx, tx, version, at, code)
	})
	if err == nil && changed {
		s.startup = StartupCheck{CheckedAt: at, Result: code}
	}
	return err
}

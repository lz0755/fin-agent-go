package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

var ErrLookupNotDue = errors.New("NO_LOOKUP_DUE")

type lookupStep struct {
	intent   Intent
	outcome  error
	nextWake int64
}

// LookupUnknown shares the durable budget used by the background reconciliation loop.
func (s *ReplaySender) LookupUnknown(ctx context.Context, eventID int64) (Intent, error) {
	if eventID < 1 {
		return Intent{}, evidence.ErrInvalid
	}
	return s.lookup(ctx, eventID)
}

// NextLookup selects the oldest due read for this active account epoch.
func (s *ReplaySender) NextLookup(ctx context.Context) (Intent, error) { return s.lookup(ctx, 0) }

func (s *ReplaySender) lookup(ctx context.Context, eventID int64) (Intent, error) {
	step, err := s.stepLookup(ctx, eventID)
	if err != nil {
		return Intent{}, err
	}
	return step.intent, step.outcome
}

// RunReconciliation services due reads and escalation deadlines until shutdown. A broker
// read failure is saved on its intent. An ownership or persistence failure stops the loop.
func (s *ReplaySender) RunReconciliation(ctx context.Context) (result error) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return ErrSenderOwned
	}
	s.running = true
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.running = false; s.mu.Unlock() }()
	var updates <-chan streamNotice
	if source, ok := s.venue.(broker.ReplayStreamSource); ok {
		var stop func()
		updates, stop = watchReplayStream(ctx, source)
		defer func() {
			stop()
			if ctx.Err() != nil {
				save, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				defer done()
				if err := s.stopStream(save); err != nil && (result == nil || errors.Is(result, context.Canceled)) {
					result = err
				}
			}
		}()
	}
	period := 5 * time.Second
	nextSync := time.Now().Add(period)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		restDue := updates != nil && !time.Now().Before(nextSync)
		if !restDue {
			if err := s.refreshBlockedAccount(ctx); err != nil {
				return err
			}
		}
		step, err := s.stepLookup(ctx, 0)
		if err != nil {
			return err
		}
		handledCancel := false
		if s.canceler != nil {
			_, err := s.NextCancel(ctx)
			handledCancel = err == nil
			if err != nil && !errors.Is(err, ErrNoCancelDue) {
				return err
			}
		}
		var read int
		if updates == nil || restDue || handledCancel {
			read, err = s.syncDeliveries(ctx, updates != nil)
			if err != nil {
				return err
			}
			nextSync = time.Now().Add(period)
			if read == 100 {
				nextSync = time.Time{}
			}
		}
		// Cap idle polling so that newly enqueued intents are discovered within one second.
		delay := time.Second
		if step.nextWake > 0 {
			millis := step.nextWake - s.now().UnixMilli()
			delay = time.Duration(max(int64(1), min(int64(1000), millis))) * time.Millisecond
		}
		if handledCancel || !errors.Is(step.outcome, ErrLookupNotDue) || read == 100 {
			delay = 0
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case n := <-updates:
			timer.Stop()
			recoverNow, err := s.handleStream(ctx, n)
			if err != nil {
				return err
			}
			if recoverNow {
				period = 30 * time.Second
				if n.failure != nil {
					period = 5 * time.Second
				}
				nextSync = time.Time{}
			}
		case <-timer.C:
		}
	}
}

func (s *ReplaySender) refreshBlockedAccount(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.startup.Result == "EVENT_EVIDENCE_CONFLICT" || s.startup.Result == "EVENT_READ_UNAVAILABLE" {
		return nil
	}
	if s.startup.Result != "CONSISTENT" {
		var current int64
		if err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
			return tx.QueryRow(ctx, "SELECT max(observed_at) FROM account_snapshots WHERE epoch=$1", s.scope.Epoch).Scan(&current)
		}); err != nil {
			return err
		}
		if current != s.startup.SnapshotAt {
			_, err := s.reconcileStartup(ctx)
			return err
		}
	}
	if s.now().UnixMilli()-s.startup.CheckedAt < 30000 {
		return nil
	}
	_, err := s.reconcileStartup(ctx)
	return err
}

func (s *ReplaySender) stepLookup(ctx context.Context, eventID int64) (lookupStep, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var step lookupStep
	var c dispatchSelection
	var attempt int64
	directed := eventID != 0
	err := s.withRecoveredAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
		at := s.now().UnixMilli()
		if !evidence.ValidTime(at) {
			return proposal.ErrTime
		}
		var err error
		if eventID == 0 {
			err = tx.QueryRow(ctx, `SELECT o.event_id FROM replay_unknown_schedule j JOIN outbox o USING(intent_id)
                WHERE j.epoch=$1 AND j.resolved_at IS NULL AND j.next_lookup_at<=$2
                ORDER BY j.next_lookup_at,j.intent_id LIMIT 1`, s.scope.Epoch, at).Scan(&eventID)
			if errors.Is(err, pgx.ErrNoRows) {
				step.outcome = ErrLookupNotDue
				return tx.QueryRow(ctx, `SELECT COALESCE(min(LEAST(next_lookup_at,
                    CASE WHEN escalated_at IS NULL THEN unknown_since+60001 END)),0)
                    FROM replay_unknown_schedule WHERE epoch=$1 AND resolved_at IS NULL`, s.scope.Epoch).Scan(&step.nextWake)
			}
			if err != nil {
				return err
			}
		}
		c, err = s.selection(ctx, tx, eventID)
		if err != nil {
			return err
		}
		step.intent = c.intent
		if c.intent.State != "SUBMISSION_UNKNOWN" {
			if !directed {
				return evidence.ErrCorrupt
			}
			return nil
		}
		var due, count int64
		err = tx.QueryRow(ctx, `SELECT next_lookup_at,attempts FROM replay_unknown_schedule
            WHERE epoch=$1 AND intent_id=$2 AND resolved_at IS NULL FOR UPDATE`, s.scope.Epoch, c.intent.ID).Scan(&due, &count)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrCorrupt
		}
		if err != nil {
			return err
		}
		if at < due {
			step.outcome, step.nextWake = ErrLookupNotDue, due
			return nil
		}
		// Reserve the next slot before I/O. A crash or lost COMMIT reply can consume a slot,
		// but restarting cannot replay the just-claimed read in a tight loop.
		delays := [...]int64{2000, 4000, 8000, 30000}
		next := at + delays[min(count, int64(len(delays)-1))]
		err = tx.QueryRow(ctx, `UPDATE replay_unknown_schedule SET attempts=attempts+1,last_attempt_at=$3,
            next_lookup_at=$4,last_result='STARTED' WHERE epoch=$1 AND intent_id=$2 RETURNING attempts`,
			s.scope.Epoch, c.intent.ID, at, next).Scan(&attempt)
		return err
	})
	if err != nil || attempt == 0 {
		return step, err
	}
	if err = s.owner(ctx); err != nil {
		return step, err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	answer, readErr := s.venue.Lookup(readCtx, broker.OrderRef{Symbol: c.order.Symbol, ClientOrderID: c.order.ClientOrderID})
	cancel()
	if (readErr != nil && answer != (broker.ExternalOrder{})) || (readErr == nil && !matchesDispatch(s.scope, c.order, answer)) {
		readErr = evidence.ErrConflict
	}
	if readErr == nil {
		result, err := s.finish(ctx, c, "ACKNOWLEDGED", "LOOKUP_CONFIRMED", &answer, nil)
		if err == nil {
			step.intent = result
			_, err = s.reconcileStartup(ctx)
			return step, err
		}
		if !errors.Is(err, evidence.ErrConflict) {
			return step, err
		}
		readErr = err
	}
	code := "UNAVAILABLE"
	switch {
	case errors.Is(readErr, broker.ErrOrderNotFound):
		code = "NOT_FOUND"
	case errors.Is(readErr, evidence.ErrConflict), errors.Is(readErr, evidence.ErrScope):
		code = "CONFLICT"
	}
	saveCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer done()
	err = s.withAccount(saveCtx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
		finished := s.now().UnixMilli()
		if !evidence.ValidTime(finished) {
			return proposal.ErrTime
		}
		// A slow read still gets its full delay after failure. A backwards clock
		// cannot move the original, already committed next slot earlier.
		tag, err := tx.Exec(ctx, `UPDATE replay_unknown_schedule SET last_result=$4,
		    next_lookup_at=GREATEST(next_lookup_at,$5::bigint+(next_lookup_at-last_attempt_at))
            WHERE epoch=$1 AND intent_id=$2 AND attempts=$3 AND last_result='STARTED' AND resolved_at IS NULL`, s.scope.Epoch, c.intent.ID, attempt, code, finished)
		if err == nil && tag.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
		return err
	})
	step.outcome = readErr
	return step, err
}

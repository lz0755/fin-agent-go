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

// One goroutine owns the connection and its backoff. Only the reconciliation loop writes the database.
// The reply prevents a read-ahead queue of callbacks from surviving a disconnect or an epoch change.
type streamNotice struct {
	frame   broker.ReplayStreamFrame
	failure error
	retry   time.Duration
	reply   chan error
}

func watchReplayStream(parent context.Context, source broker.ReplayStreamSource) (<-chan streamNotice, func()) {
	ctx, stop := context.WithCancel(parent)
	notices := make(chan streamNotice)
	done := make(chan struct{})
	go func() {
		defer close(done)
		delay := time.Second
		for ctx.Err() == nil {
			since := time.Now()
			err := source.Watch(ctx, func(frame broker.ReplayStreamFrame) error {
				n := streamNotice{frame: frame, reply: make(chan error, 1)}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case notices <- n:
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case err := <-n.reply:
					return err
				}
			})
			if ctx.Err() != nil {
				return
			}
			if time.Since(since) >= 30*time.Second {
				delay = time.Second
			}
			if err == nil {
				err = broker.ErrUnavailable
			}
			select {
			case <-ctx.Done():
				return
			case notices <- streamNotice{failure: err, retry: delay}:
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			delay = min(2*delay, 15*time.Second)
		}
	}()
	return notices, func() { stop(); <-done }
}

type StreamStatus struct {
	State           string `json:"state"`
	Reason          string `json:"reason"`
	ObservedAt      int64  `json:"observed_at"`
	Connections     int64  `json:"connections"`
	Failures        int64  `json:"failed_sessions_or_dials"`
	RetryAfter      int64  `json:"retry_after_ms"`
	Cursor          *int64 `json:"last_ready_cursor,omitempty"`
	PersistedCursor int64  `json:"persisted_delivery_cursor"`
	Quarantined     int64  `json:"distinct_quarantined_messages"`
}

func frameFault(frame broker.ReplayStreamFrame, reason string) error {
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	return &broker.StreamFault{Reason: reason, Payload: raw}
}

// HTTP catch-up can overtake a greeting while its socket handshake is in flight.
func (s *ReplaySender) checkStreamGreeting(ctx context.Context, remote int64) error {
	local, err := s.deliveryCursor(ctx)
	if err != nil || remote >= local {
		return err
	}
	greeting := broker.ReplayStreamFrame{Kind: "READY", Scope: s.scope, Cursor: remote}
	read, cancel := context.WithTimeout(ctx, 5*time.Second)
	page, err := s.venue.Events(read, local-1, 1)
	cancel()
	if err != nil && !errors.Is(err, evidence.ErrInvalid) {
		return err
	}
	if len(page) != 1 || page[0].Cursor != local || !broker.ValidDelivery(s.scope, page[0]) {
		return frameFault(greeting, "STREAM_CURSOR_REGRESSION")
	}
	return s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
		same, err := recordedDelivery(ctx, tx, s.scope.Epoch, page[0])
		if err == nil && !same {
			return frameFault(greeting, "STREAM_CURSOR_REGRESSION")
		}
		return err
	})
}

func recordedDelivery(ctx context.Context, tx pgx.Tx, epoch int64, d broker.Delivery) (bool, error) {
	raw, err := json.Marshal(d.Event)
	if err != nil {
		return false, err
	}
	var same bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM replay_order_events WHERE epoch=$1 AND event_id=$2 AND first_cursor<=$3 AND payload=$4::jsonb)`, epoch, d.Event.ID, d.Cursor, raw).Scan(&same)
	return same, err
}

func (s *ReplaySender) quarantine(ctx context.Context, tx pgx.Tx, at int64, fault *broker.StreamFault) error {
	if fault == nil {
		return nil
	}
	data := fault.Payload
	if len(data) > broker.MaxStreamFrame || data == nil {
		data = []byte{}
	}
	_, err := tx.Exec(ctx, `INSERT INTO replay_stream_quarantine(receiver_epoch,reason,payload,first_seen_at)
            VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, s.scope.Epoch, fault.Reason, data, at)
	return err
}

func (s *ReplaySender) streamStatus(ctx context.Context, state, reason string, retry time.Duration, ready *int64, fault *broker.StreamFault) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ready != nil {
		if err := s.checkStreamGreeting(ctx, *ready); err != nil {
			return err
		}
	}
	at := s.now().UnixMilli()
	if !evidence.ValidTime(at) {
		return evidence.ErrInvalid
	}
	err := s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		if err := s.quarantine(ctx, tx, at, fault); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO replay_stream_status(epoch,state,reason,observed_at,connections,failures,retry_after_ms,ready_cursor,worker_instance)
            VALUES($1,$2,$3,$4,($2='CONNECTED')::int,($2 IN ('DISCONNECTED','QUARANTINED'))::int,$5,$6,$7)
            ON CONFLICT(epoch) DO UPDATE SET worker_instance=EXCLUDED.worker_instance,state=EXCLUDED.state,reason=EXCLUDED.reason,observed_at=EXCLUDED.observed_at,
            connections=replay_stream_status.connections+EXCLUDED.connections,failures=replay_stream_status.failures+EXCLUDED.failures,
            retry_after_ms=EXCLUDED.retry_after_ms,ready_cursor=COALESCE(EXCLUDED.ready_cursor,replay_stream_status.ready_cursor)`,
			s.scope.Epoch, state, reason, at, retry.Milliseconds(), ready, s.streamInstance)
		if err != nil || state == "STOPPED" {
			return err
		}
		return s.markEventCheck(ctx, tx, version, at, "ACCOUNT_RECHECK_REQUIRED")
	})
	if err == nil && state != "STOPPED" {
		s.startup = StartupCheck{CheckedAt: at, Result: "ACCOUNT_RECHECK_REQUIRED"}
	}
	return err
}

// Keep the last diagnostic accurate if pgx closed the pinned session while stopping an in-flight query.
func (s *ReplaySender) stopStream(ctx context.Context) error {
	if err := s.streamStatus(ctx, "STOPPED", "WORKER_STOPPED", 0, nil, nil); err == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkRuntime(); err != nil {
		return err
	}
	if s.pool == nil {
		return ErrSenderStopped
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := requireOrdinaryDatabase(ctx, tx); err != nil {
			return err
		}
		// This can only update the diagnostic written by this worker. It never reacquires a send claim.
		_, err := tx.Exec(ctx, `UPDATE replay_stream_status st SET state='STOPPED',reason='WORKER_STOPPED',observed_at=$3,retry_after_ms=0
			FROM account_epochs e WHERE e.epoch=st.epoch AND e.active AND e.account_id=$4 AND e.mode='replay'
			AND st.epoch=$1 AND st.worker_instance=$2`, s.scope.Epoch, s.streamInstance, s.now().UnixMilli(), s.scope.AccountID)
		return err
	})
}

// A live frame can overlap independently recovered history. Verify overlapping payloads against the
// durable event and the exact HTTP delivery slot before appending only the new contiguous suffix.
func (s *ReplaySender) liveDeliveries(ctx context.Context, frame broker.ReplayStreamFrame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	after, err := s.deliveryCursor(ctx)
	if err != nil {
		return err
	}
	page := frame.Deliveries
	if len(page) == 0 || len(page) > 100 || frame.Cursor != page[len(page)-1].Cursor {
		return frameFault(frame, "INVALID_STREAM_PAGE")
	}
	first := page[0].Cursor
	for i, d := range page {
		if !broker.ValidDelivery(s.scope, d) || d.Cursor != first+int64(i) {
			return frameFault(frame, "INVALID_STREAM_DELIVERY")
		}
	}
	if first > after+1 {
		return frameFault(frame, "STREAM_CURSOR_GAP")
	}
	if first <= after {
		overlap := int(min(int64(len(page)), after-first+1))
		read, cancel := context.WithTimeout(ctx, 5*time.Second)
		history, err := s.venue.Events(read, first-1, overlap)
		cancel()
		if err != nil {
			return err
		}
		if len(history) != overlap {
			return frameFault(frame, "DELIVERY_HISTORY_CONFLICT")
		}
		err = s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, _ int64) error {
			for i, d := range page[:overlap] {
				expected, got := history[i], d
				if expected.Cursor != got.Cursor || expected.Event.ID != got.Event.ID || expected.Event.Order != got.Event.Order ||
					!sameFill(expected.Event.Fill, got.Event.Fill) {
					return frameFault(frame, "DELIVERY_HISTORY_CONFLICT")
				}
				same, err := recordedDelivery(ctx, tx, s.scope.Epoch, d)
				if err != nil {
					return err
				}
				if !same {
					return frameFault(frame, "DELIVERY_HISTORY_CONFLICT")
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		page = page[overlap:]
	}
	if len(page) == 0 {
		return nil
	}
	if err = s.recordDeliveries(ctx, after, page, "WEBSOCKET"); errors.Is(err, evidence.ErrConflict) {
		return frameFault(frame, "DELIVERY_HISTORY_CONFLICT")
	} else if err != nil {
		return err
	}
	_, err = s.reconcileStartup(ctx)
	return err
}

func sameFill(a, b *broker.Fill) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// Return whether independent HTTP history and inventory must be read immediately.
func (s *ReplaySender) handleStream(ctx context.Context, n streamNotice) (bool, error) {
	if n.failure != nil {
		state, reason := "DISCONNECTED", "STREAM_UNAVAILABLE"
		var fault *broker.StreamFault
		if errors.As(n.failure, &fault) {
			state, reason = "QUARANTINED", fault.Reason
		}
		return true, s.streamStatus(ctx, state, reason, n.retry, nil, fault)
	}
	f := n.frame
	var err error
	switch {
	case f.Scope != s.scope:
		err = frameFault(f, "STREAM_SCOPE_MISMATCH")
	case f.Kind == "READY" && f.Cursor >= 0 && len(f.Deliveries) == 0:
		err = s.streamStatus(ctx, "CONNECTED", "STREAM_READY", 0, &f.Cursor, nil)
	case f.Kind == "EVENTS":
		err = s.liveDeliveries(ctx, f)
	default:
		err = frameFault(f, "INVALID_FRAME_KIND")
	}
	n.reply <- err
	var fault *broker.StreamFault
	if errors.As(err, &fault) || errors.Is(err, broker.ErrUnavailable) {
		return false, nil
	} // Watch exits and reports the failed session once.
	return f.Kind == "READY", err
}

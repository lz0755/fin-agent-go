//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayEpochDelayedWireFill(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := newEpochFixture(t, fakebroker.Script{})
	old := f.open(t)
	fillSubmit(t, f.senderFixture, old)
	// Capture a genuine old WebSocket delivery before rollover and withhold it until the new worker starts.
	listening := make(chan struct{})
	frame := make(chan broker.ReplayStreamFrame, 1)
	done := make(chan error, 1)
	held := errors.New("frame captured")
	go func() {
		done <- f.venue.Watch(ctx, func(msg broker.ReplayStreamFrame) error {
			if msg.Kind == "READY" {
				close(listening)
				return nil
			}
			frame <- msg
			return held
		})
	}()
	select {
	case <-listening:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.1", "99", "0.0099", "USDT", f.clock.Add(1)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, held) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	saved := <-frame
	if len(saved.Deliveries) != 1 || saved.Deliveries[0].Event.Fill == nil {
		t.Fatal(saved)
	}
	old.Close()
	r := f.begin(t)
	_, next, path := f.replacement(t, r, capacityBalances("5000", "0"))
	r = f.review(t, path)
	f.confirm(t, path, r.ReviewHash)
	var tries atomic.Int32
	recv := callbackVenue{next, func(ctx context.Context, fn func(broker.ReplayStreamFrame) error) error {
		switch tries.Add(1) {
		case 1:
			return fn(saved)
		case 2:
			nested := saved
			nested.Scope = next.Scope()
			return fn(nested)
		default:
			return next.Watch(ctx, fn)
		}
	}}
	cfg := f.cfg
	cfg.Now = time.Now
	s, err := store.OpenReplaySender(ctx, cfg, recv)
	if err != nil {
		t.Fatal(err)
	}
	stop := runStreamWorker(t, ctx, s)
	waitStream(t, ctx, "delayed old wire frame quarantined at both scope boundaries", func() bool {
		status, err := f.a.accounts.Reconciliation(ctx)
		return err == nil && status.Stream != nil && status.Stream.State == "CONNECTED" && status.Stream.Quarantined == 2
	})
	if err = stop(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	fill, err := f.a.accounts.Fills(ctx)
	if err != nil || fill.Epoch != r.Next || fill.Cursor != 0 || fill.Events != 0 || fill.Total != 0 || len(f.audit(t, r.Previous, "fills")) != 0 {
		t.Fatal(fill, err)
	}
	newOrders, err := f.a.accounts.Orders(ctx)
	if err != nil || newOrders.Total != 0 {
		t.Fatal(newOrders, err)
	}
	if len(r.Evidence.Findings) != 1 || r.Evidence.Findings[0].Reason != "UNBOOKED_ARCHIVED_TRADE" || len(r.Evidence.Archived.Fills) != 1 || r.Evidence.Archived.Fills[0].Quantity != "0.1" || f.audit(t, r.Previous, "orders")[0]["held_amount"] != "20.02" {
		t.Fatal(r)
	}
	t.Log("real_old_WS_fill=0.1 retained_as_venue_evidence=true new_quarantine_rows=2 new_cursor=0 new_order_events=0 new_trades=0 new_intents=0 old_held_USDT=20.02")
}

func TestReplayEpochSerializesApprovalAndPaginatesHistory(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 12*time.Second)
	defer stop()
	f := newEpochFixture(t, fakebroker.Script{})
	pool := f.a.book.Pool
	pending := f.a.create(t, "queued", atPar("BUY", "0.1"))
	for n := 0; n < 54; n++ {
		f.a.create(t, fmt.Sprintf("p-%d", n), atPar("BUY", "0.1"))
	}
	pinned, pinID := dedicatedSession(t, pool)
	tx, err := pinned.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT 1 FROM account_epochs WHERE epoch=$1 FOR UPDATE", f.a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	resetPool, resetID := dedicatedSession(t, pool)
	approvePool, approveID := dedicatedSession(t, pool)
	a := f.a.accounts
	a.Pool = resetPool
	as := f.a.book
	as.Pool = approvePool
	started := make(chan error, 1)
	go func() { _, err := a.BeginEpochReset(ctx, f.cfg.RuntimeDir, f.a.b.OwnerID, "reset-1"); started <- err }()
	waitForDatabaseLock(t, ctx, pool, pinID, resetID)
	approved := make(chan error, 1)
	go func() { _, err := pending.confirm(ctx, as); approved <- err }()
	waitForDatabaseLock(t, ctx, pool, resetID, approveID)
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-started; err != nil {
		t.Fatal(err)
	}
	if err = <-approved; !errors.Is(err, store.ErrEpochPaused) {
		t.Fatal(err)
	}
	r := f.begin(t)
	_, _, path := f.replacement(t, r, capacityBalances("5000", "0"))
	r = f.review(t, path)
	f.confirm(t, path, r.ReviewHash)
	after := int64(0)
	total := 0
	for {
		p, err := a.EpochAudit(ctx, r.Actor, r.Previous, "proposals", after)
		if err != nil || p.Active {
			t.Fatal(p, err)
		}
		for _, raw := range p.Records {
			var e struct {
				ID int64 `json:"event_id"`
			}
			if err = json.Unmarshal(raw, &e); err != nil || e.ID <= after {
				t.Fatal(e, after, err)
			}
			after = e.ID
			total++
		}
		if p.NextAfter == nil {
			break
		}
		if len(p.Records) != 100 || after != *p.NextAfter {
			t.Fatal(len(p.Records), after, p.NextAfter)
		}
	}
	if total != 112 || len(f.audit(t, r.Previous, "orders")) != 1 {
		t.Fatal(total)
	}
	t.Log("queued_approval_refused=1 archived_proposal_events=112 history_page_sizes=100,12 distinct_approved_intents=1")
}

func TestReplayEpochShutdownReleasesSenderBeforePause(t *testing.T) {
	ctx, timeout := context.WithTimeout(t.Context(), 12*time.Second)
	defer timeout()
	f := newEpochFixture(t, fakebroker.Script{})
	s := f.open(t)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.RunReconciliation(run) }()
	waitStream(t, ctx, "worker reports connected", func() bool {
		r, err := f.a.accounts.Reconciliation(ctx)
		return err == nil && r.Stream != nil && r.Stream.State == "CONNECTED"
	})
	var worker int
	if err := f.a.book.Pool.QueryRow(ctx, `SELECT pid FROM pg_locks WHERE locktype='advisory' AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
		AND classid=781350106 AND objid=4 AND objsubid=2 AND granted`).Scan(&worker); err != nil {
		t.Fatal(err)
	}
	other, holder := dedicatedSession(t, f.a.book.Pool)
	tx, err := other.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT epoch FROM account_epochs WHERE epoch=$1 FOR UPDATE", f.a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	// Cancel while the single PG session is inside a blocked database query.
	waitForDatabaseLock(t, ctx, f.a.book.Pool, holder, worker)
	cancel()
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s.Close()
	status, err := f.a.accounts.Reconciliation(ctx)
	if err != nil || status.Stream.State != "STOPPED" || status.Stream.Connections != 1 {
		t.Fatal(status, err)
	}
	r := f.begin(t)
	if r.Old.Ready != 1 || r.Old.Reserved != 1 || f.venue.submits.Load() != 0 {
		t.Fatal(r)
	}
	t.Log("canceled_blocked_DB_read=true stream_status=STOPPED next_owner_pause=true preserved_READY_hold=20.02")
}

func TestReplayEpochArchivesCommittedDispatchClaim(t *testing.T) {
	ctx := t.Context()
	f := newEpochFixture(t, fakebroker.Script{})
	var fault commitReplyLoss
	cfg := f.cfg
	cfg.Accounts.Pool = commitFaultPool(t, f.senderFixture, &fault)
	s, err := store.OpenReplaySender(ctx, cfg, f.venue)
	if err != nil {
		t.Fatal(err)
	}
	fault.armed.Store(true)
	if _, err = s.Wake(ctx, f.event); err == nil || fault.discarded.Load() == 0 {
		t.Fatal(err)
	}
	s.Close()
	r := f.begin(t)
	if r.Old.Dispatching != 1 || r.Old.Reserved != 1 || r.Old.Ready != 0 {
		t.Fatal(r)
	}
	_, _, path := f.replacement(t, r, capacityBalances("5000", "0"))
	r = f.review(t, path)
	if len(r.Evidence.Findings) != 1 || r.Evidence.Findings[0].Reason != "ARCHIVED_ORDER_NOT_FOUND" {
		t.Fatal(r)
	}
	f.confirm(t, path, r.ReviewHash)
	old := f.audit(t, r.Previous, "orders")
	if old[0]["state"] != "DISPATCHING" || old[0]["held_amount"] != "20.02" || len(f.audit(t, r.Next, "orders")) != 0 {
		t.Fatal(old)
	}
	stats, err := f.exchange.Counts(ctx)
	if err != nil || stats.SubmitReceipts != 0 || f.venue.submits.Load() != 0 {
		t.Fatal(stats, err)
	}
	t.Log("claim_commit_reply_lost=1 archived_DISPATCHING=1 held_USDT=20.02 old_submit_calls=0 new_intents=0")
}

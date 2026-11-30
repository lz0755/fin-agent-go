//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type countedVenue struct {
	*fakebroker.Client
	submits atomic.Int64
	cancels atomic.Int64
}

func (v *countedVenue) Submit(ctx context.Context, order broker.LimitOrder) (broker.ExternalOrder, error) {
	v.submits.Add(1)
	return v.Client.Submit(ctx, order)
}

func (v *countedVenue) Cancel(ctx context.Context, ref broker.OrderRef) (broker.ExternalOrder, error) {
	v.cancels.Add(1)
	return v.Client.Cancel(ctx, ref)
}

type senderFixture struct {
	a        capacityAccount
	cfg      store.ReplaySenderConfig
	exchange *fakebroker.Book
	venue    *countedVenue
	socket   string
	event    int64
	intent   store.Intent
	clock    *atomic.Int64
}

func replayRules(r proposal.RuleSnapshot) func(string) (proposal.RuleSnapshot, error) {
	return func(symbol string) (proposal.RuleSnapshot, error) {
		snapshot := r
		snapshot.Market.Symbol, snapshot.Market.Base = symbol, strings.TrimSuffix(symbol, "USDT")
		return snapshot, nil
	}
}

func newSenderFixture(t *testing.T, side string, script fakebroker.Script) senderFixture {
	t.Helper()
	return newSenderFixtureAt(t, side, script, capacityAt)
}

func newSenderFixtureAt(t *testing.T, side string, script fakebroker.Script, at int64) senderFixture {
	t.Helper()
	balances := []ledger.Balance{{Asset: "USDT", Free: "60.06", Locked: "0"}, {Asset: "ETH", Free: "9.3994", Locked: "0"}}
	qty := "0.6"
	if side == "SELL" {
		balances = capacityBalances("900", "1")
		qty = "1"
	}
	a := newNamedCapacityAccount(t, "s-"+rand.Text(), balances, at)
	return senderForAccount(t, a, side, qty, script)
}

func senderForAccount(t *testing.T, a capacityAccount, side, qty string, script fakebroker.Script) senderFixture {
	t.Helper()
	p := a.create(t, "send", atPar(side, qty))
	i, err := p.confirm(t.Context(), a.book)
	if err != nil {
		t.Fatal(err)
	}
	var event int64
	if err = a.book.Pool.QueryRow(t.Context(), "SELECT event_id FROM outbox WHERE intent_id=$1", i.ID).Scan(&event); err != nil {
		t.Fatal(err)
	}
	scope := broker.Scope{Venue: config.Replay.Venue(), AccountID: a.b.AccountID, Epoch: a.b.Epoch}
	book, err := fakebroker.Open(t.Context(), exchangeDB(t), scope, script)
	if err != nil {
		t.Fatal(err)
	}
	if err = book.SetOpeningBalances(t.Context(), a.snapshot.Balances); err != nil {
		t.Fatal(err)
	}
	client, socket, _ := listenBook(t, book, scope)
	clock := new(atomic.Int64)
	clock.Store(a.snapshot.ObservedAt + 1)
	cfg := store.ReplaySenderConfig{Accounts: a.accounts, RuntimeDir: t.TempDir(), Now: func() time.Time { return time.UnixMilli(clock.Load()) }, Rules: replayRules(a.rules)}
	return senderFixture{a: a, cfg: cfg, exchange: book, venue: &countedVenue{Client: client}, socket: socket, event: event, intent: i, clock: clock}
}

func (f senderFixture) open(t *testing.T) *store.ReplaySender {
	t.Helper()
	s, err := store.OpenReplaySender(t.Context(), f.cfg, f.venue)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

type senderRows struct {
	state    string
	intents  int
	holds    int
	claims   int
	mappings int
	held     string
}

func (f senderFixture) rows(t *testing.T) senderRows {
	t.Helper()
	var r senderRows
	err := f.a.book.Pool.QueryRow(t.Context(), `SELECT i.state,(SELECT count(*) FROM order_intents),
		(SELECT count(*) FROM reservations),(SELECT count(*) FROM replay_dispatch_events WHERE to_state='DISPATCHING'),
		(SELECT count(*) FROM intent_order_mappings),COALESCE((SELECT amount::text FROM reservations WHERE intent_id=i.intent_id),'0')
		FROM order_intents i WHERE i.intent_id=$1`, f.intent.ID).Scan(&r.state, &r.intents, &r.holds, &r.claims, &r.mappings, &r.held)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (f senderFixture) check(t *testing.T, want senderRows, calls, receipts, orders, lookups int) {
	t.Helper()
	got := f.rows(t)
	stats, err := f.exchange.Counts(t.Context())
	if err != nil || got != want || f.venue.submits.Load() != int64(calls) || stats.SubmitReceipts != receipts || stats.ExternalOrders != orders || stats.LookupReceipts != lookups {
		t.Fatalf("ledger=%+v want=%+v calls=%d broker=%+v error=%v", got, want, f.venue.submits.Load(), stats, err)
	}
}

func TestReplaySenderTenDeliveries(t *testing.T) {
	for _, side := range []string{"BUY", "SELL"} {
		t.Run(side, func(t *testing.T) {
			f := newSenderFixture(t, side, fakebroker.Script{})
			s := f.open(t)
			got, err := s.Wake(t.Context(), f.event)
			if err != nil || got.ID != f.intent.ID || got.State != "ACKNOWLEDGED" {
				t.Fatal(got, err)
			}
			qty, held := "0.6", "60.06"
			if side == "SELL" {
				qty, held = "1", "1"
			}
			// After a complete fill, this venue would accept the same ClientOrderID again.
			fill, err := f.exchange.Fill(t.Context(), broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, qty, "100")
			if err != nil || fill.OrderID != 1 {
				t.Fatal(fill, err)
			}
			var wg sync.WaitGroup
			for range 9 {
				wg.Go(func() {
					replay, err := s.Wake(t.Context(), f.event)
					if err != nil || replay != got {
						t.Errorf("duplicate wake: %+v %v", replay, err)
					}
				})
			}
			wg.Wait()
			f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, held}, 1, 1, 1, 0)
			var decision string
			if err = f.a.book.Pool.QueryRow(t.Context(), "SELECT facts->>'reason' FROM replay_dispatch_events WHERE to_state='DISPATCHING'").Scan(&decision); err != nil || decision != "ALLOW" {
				t.Fatal(decision, err)
			}
			t.Logf("side=%s deliveries=10 active_submits=1 receipts=1 external_orders=1 fills=1 claims=1 intents=1 holds=1 reserved=%s", side, held)
		})
	}
}

func TestReplaySenderDroppedReplyAndLookup(t *testing.T) {
	raw, err := os.ReadFile("../evals/fixtures/broker-response-loss-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var script fakebroker.Script
	if err = config.Decode(raw, &script); err != nil {
		t.Fatal(err)
	}
	f := newSenderFixture(t, "BUY", script)
	s := f.open(t)
	unknown := senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}
	i, err := s.Wake(t.Context(), f.event)
	if !errors.Is(err, broker.ErrOutcomeUnknown) || i.State != unknown.state {
		t.Fatal(i, err)
	}
	f.check(t, unknown, 1, 1, 1, 0)
	s.Close()
	s = f.open(t)
	replay, err := s.Wake(t.Context(), f.event)
	if err != nil || replay != i {
		t.Fatal(replay, err)
	}
	f.clock.Add(1000)
	replay, err = s.LookupUnknown(t.Context(), f.event)
	if !errors.Is(err, broker.ErrOrderNotFound) || replay != i {
		t.Fatal(replay, err)
	}
	f.check(t, unknown, 1, 1, 1, 1)
	if _, err = f.exchange.Fill(t.Context(), broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "100"); err != nil {
		t.Fatal(err)
	}
	f.clock.Add(2000)
	i, err = s.LookupUnknown(t.Context(), f.event)
	if err != nil || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	if _, err = s.LookupUnknown(t.Context(), f.event); err != nil {
		t.Fatal(err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 2)
	var status, done string
	err = f.a.book.Pool.QueryRow(t.Context(), "SELECT facts->>'status',facts->>'executed_qty' FROM replay_dispatch_events WHERE reason='LOOKUP_CONFIRMED'").Scan(&status, &done)
	if err != nil || status != "PARTIALLY_FILLED" || done != "0.2" {
		t.Fatal(status, done, err)
	}
	t.Log("lost_reply=UNKNOWN first_lookup=NOT_FOUND second_lookup=PARTIALLY_FILLED executed=0.2 active_submits=1 receipts=1 external_orders=1 intents=1 holds=1 reserved=60.06")
}

func TestReplaySenderExplicitRejection(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.Reject}}})
	s := f.open(t)
	i, err := s.Wake(t.Context(), f.event)
	if !errors.Is(err, broker.ErrRejected) || i.State != "REJECTED" {
		t.Fatal(i, err)
	}
	if retry, err := s.Wake(t.Context(), f.event); err != nil || i != retry {
		t.Fatal(retry, err)
	}
	f.check(t, senderRows{"REJECTED", 1, 0, 1, 0, "0"}, 1, 1, 0, 0)
	var amount, asset string
	if err = f.a.book.Pool.QueryRow(t.Context(), "SELECT released_asset,released_amount::text FROM replay_dispatch_events WHERE to_state='REJECTED'").Scan(&asset, &amount); err != nil || asset != "USDT" || amount != "60.06" {
		t.Fatal(asset, amount, err)
	}
	t.Log("response=explicit_reject active_submits=1 receipts=1 external_orders=0 intents=1 holds=0 released_usdt=60.06")
}

func TestReplaySenderOwnershipAndRecoveryMarker(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	cfg := f.cfg
	for range 2 {
		other, err := store.OpenReplaySender(t.Context(), cfg, f.venue)
		if !errors.Is(err, store.ErrSenderOwned) || other != nil {
			t.Fatal("second sender", other, err)
		}
		cfg.RuntimeDir = t.TempDir() // DB session lock also excludes a mismatched runtime path.
	}
	marker := filepath.Join(f.cfg.RuntimeDir, "RECOVERY_REQUIRED")
	if err := os.WriteFile(marker, []byte("restore"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Wake(t.Context(), f.event); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
	s.Close()
	if reopened, err := store.OpenReplaySender(t.Context(), f.cfg, f.venue); !errors.Is(err, store.ErrRecoveryRequired) || reopened != nil {
		t.Fatal(reopened, err)
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	cfg = f.cfg
	cfg.Accounts.Mode = config.Testnet
	if opened, err := store.OpenReplaySender(t.Context(), cfg, f.venue); !errors.Is(err, evidence.ErrScope) || opened != nil {
		t.Fatal(opened, err)
	}
	s = f.open(t)
	if _, err := s.Wake(t.Context(), f.event+100); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
}

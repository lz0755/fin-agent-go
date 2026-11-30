//go:build integration

package integration

import (
	"errors"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplaySenderRechecksReady(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *senderFixture)
		want   error
		retain bool
	}{
		{"expired", func(_ *testing.T, f *senderFixture) { f.cfg.Now = replayClock(capacityAt + 120000) }, proposal.ErrExpired, false},
		{"stale_oldest_quote", func(_ *testing.T, f *senderFixture) { f.cfg.Now = replayClock(capacityAt + 4991) }, evidence.ErrStale, false},
		{"rules_changed", func(_ *testing.T, f *senderFixture) {
			r := f.a.rules
			r.Market.Status = "BREAK"
			f.cfg.Rules = replayRules(r)
		}, proposal.ErrRules, false},
		{"wrong_rule_venue", func(_ *testing.T, f *senderFixture) {
			r := f.a.rules
			r.Venue = "another_venue"
			f.cfg.Rules = replayRules(r)
		}, evidence.ErrScope, true},
		{"lower_cash", func(t *testing.T, f *senderFixture) {
			s := drawdownSnapshot(f.a.snapshot, capacityAt+1, "100")
			s.Balances[0].Free = "60.05"
			if err := f.a.accounts.Record(t.Context(), s, s.ObservedAt, false); err != nil {
				t.Fatal(err)
			}
		}, risk.InsufficientCash, false},
		{"moved_price", func(t *testing.T, f *senderFixture) { f.a.mark(t, capacityAt+1, "110", false) }, risk.PriceDeviation, false},
		{"unmapped_order", func(t *testing.T, f *senderFixture) {
			s := drawdownSnapshot(f.a.snapshot, capacityAt+1, "100")
			s.Balances[0].Free, s.Balances[0].Locked = "50.06", "10"
			s.OpenOrders = []ledger.Order{{Symbol: "BTCUSDT", ID: 94, Side: "BUY", Type: "LIMIT", Status: "NEW", Price: "100", Quantity: "0.1", Executed: "0"}}
			if err := f.a.accounts.Record(t.Context(), s, s.ObservedAt, false); err != nil {
				t.Fatal(err)
			}
		}, risk.ReconciliationRequired, false},
		{"unverified_reservation", func(t *testing.T, f *senderFixture) {
			if _, err := f.a.book.Pool.Exec(t.Context(), "UPDATE reservations SET reflected=true WHERE intent_id=$1", f.intent.ID); err != nil {
				t.Fatal(err)
			}
		}, evidence.ErrCorrupt, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			tc.change(t, &f)
			i, err := f.open(t).Wake(t.Context(), f.event)
			if !errors.Is(err, tc.want) {
				t.Fatal(i, err)
			}
			if tc.retain {
				if i != (store.Intent{}) {
					t.Fatal(i)
				}
				f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
			} else {
				if i.State != "ABORTED" {
					t.Fatal(i)
				}
				f.check(t, senderRows{"ABORTED", 1, 0, 0, 0, "0"}, 0, 0, 0, 0)
				var amount string
				if err = f.a.book.Pool.QueryRow(t.Context(), "SELECT released_amount::text FROM replay_dispatch_events WHERE to_state='ABORTED'").Scan(&amount); err != nil || amount != "60.06" {
					t.Fatal(amount, err)
				}
			}
		})
	}
}

func TestReplaySenderHaltBeforeWake(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	s := f.open(t)
	snap := drawdownSnapshot(f.a.snapshot, capacityAt+1, "100")
	for n := range snap.Quotes {
		if snap.Quotes[n].Symbol == "ETHUSDT" {
			snap.Quotes[n].Bid, snap.Quotes[n].Ask = "80", "80"
		}
	}
	if err := f.a.accounts.Record(t.Context(), snap, snap.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	i, err := s.Wake(t.Context(), f.event)
	if err != nil || i.State != "ABORTED" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ABORTED", 1, 0, 0, 0, "0"}, 0, 0, 0, 0)
}

func TestReplaySenderExpiryAfterConfirmedCommit(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	f.cfg.Now = func() time.Time {
		if f.rows(t).claims == 1 {
			return time.UnixMilli(capacityAt + 120000)
		}
		return time.UnixMilli(capacityAt + 1)
	}
	i, err := f.open(t).Wake(t.Context(), f.event)
	if !errors.Is(err, proposal.ErrExpired) || i.State != "ABORTED" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ABORTED", 1, 0, 1, 0, "0"}, 0, 0, 0, 0)
	t.Log("committed_claim=1 expired_before_transport=true active_submits=0 receipts=0 external_orders=0 intents=1 holds=0")
}

func TestReplaySenderFinalRuleReadUsesFreshClock(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	at := capacityAt + 1
	f.cfg.Now = func() time.Time { return time.UnixMilli(at) }
	getRules := f.cfg.Rules
	f.cfg.Rules = func(symbol string) (proposal.RuleSnapshot, error) {
		// A published market-rules read completes after the approved terms expire.
		if f.rows(t).claims == 1 {
			at = capacityAt + 120000
		}
		return getRules(symbol)
	}
	i, err := f.open(t).Wake(t.Context(), f.event)
	if !errors.Is(err, proposal.ErrExpired) || i.State != "ABORTED" {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ABORTED", 1, 0, 1, 0, "0"}, 0, 0, 0, 0)
}

//go:build integration

package integration

import (
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func independentQuote(t *testing.T, a capacityAccount, symbol string, changed bool) {
	t.Helper()
	q := evidence.Quote{Symbol: symbol, Venue: config.Replay.Venue(), Bid: "99.90", Ask: "100.10", BidQty: "10", AskQty: "10", ReceivedAt: capacityAt + 1000, SourceTime: capacityAt + 1000}
	if changed {
		q.Bid, q.Ask = "104.9", "105.1"
	}
	ar := store.Archive{Pool: a.book.Pool, Mode: config.Replay}
	if err := ar.SaveQuotes(t.Context(), []evidence.Quote{q}, q.ReceivedAt); err != nil {
		t.Fatal(err)
	}
}

func TestReplayCapacityIndependentQuote(t *testing.T) {
	for _, tc := range []struct {
		name, symbol string
		changed      bool
	}{
		{"same", "BTCUSDT", false}, {"moved", "BTCUSDT", true}, {"other_nav_price", "ETHUSDT", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newCapacityAccount(t, capacityBalances("900", "1"), capacityAt)
			selection := a.create(t, "quotecheck", atPar("BUY", "0.3"))
			independentQuote(t, a, tc.symbol, tc.changed)
			a.book.Now = replayClock(capacityAt + 2000)
			intent, err := selection.confirm(t.Context(), a.book)
			if tc.changed {
				if !errors.Is(err, evidence.ErrStale) || intent.ID != 0 {
					t.Fatal(intent, err)
				}
				checkCapacityRows(t, a, 0, 0)
			} else {
				if err != nil || intent.State != "READY" {
					t.Fatal(intent, err)
				}
				checkCapacityRows(t, a, 1, 1)
			}
		})
	}
}

func TestReplaySenderIndependentQuote(t *testing.T) {
	for _, phase := range []string{"same", "before_claim", "after_claim"} {
		t.Run(phase, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			f.clock.Store(capacityAt + 2000)
			if phase == "after_claim" {
				rules := f.cfg.Rules
				f.cfg.Rules = func(symbol string) (proposal.RuleSnapshot, error) {
					if f.rows(t).claims == 1 {
						independentQuote(t, f.a, symbol, true)
					}
					return rules(symbol)
				}
			} else {
				independentQuote(t, f.a, "BTCUSDT", phase != "same")
			}
			intent, err := f.open(t).NextReady(t.Context())
			if phase == "same" {
				if err != nil || intent.State != "ACKNOWLEDGED" {
					t.Fatal(intent, err)
				}
				f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 0)
				return
			}
			if !errors.Is(err, evidence.ErrStale) || intent.State != "ABORTED" {
				t.Fatal(intent, err)
			}
			claims := 0
			if phase == "after_claim" {
				claims = 1
			}
			f.check(t, senderRows{"ABORTED", 1, 0, claims, 0, "0"}, 0, 0, 0, 0)
		})
	}
}

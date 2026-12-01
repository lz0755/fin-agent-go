//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"reflect"
	"sync"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type fillCase struct {
	Side   string
	Trades []struct {
		Quantity, Price, Commission, Asset, Booked, Hold string
		FreeCash                                         string `json:"free_cash"`
		LockedCash                                       string `json:"locked_cash"`
		FreeBTC                                          string `json:"free_btc"`
		LockedBTC                                        string `json:"locked_btc"`
		CashDelta                                        string `json:"cash_delta"`
		BTCDelta                                         string `json:"btc_delta"`
	}
	FinalNAV string `json:"final_nav"`
	FinalPnL string `json:"final_pnl"`
}

func filledReport(t *testing.T, f senderFixture, want int) store.FillReport {
	t.Helper()
	r, err := f.a.accounts.Fills(t.Context())
	if err != nil || r.Epoch != f.a.b.Epoch || r.Account != f.a.b.AccountID || r.Total != int64(want) || len(r.Recent) != min(want, 100) {
		t.Fatal(r, err)
	}
	return r
}

func fillCheck(t *testing.T, s *store.ReplaySender, want string) {
	t.Helper()
	r, err := s.ReconcileStartup(t.Context())
	if err != nil || r.Result != want {
		t.Fatal(r, err, "want", want)
	}
}

func fillSubmit(t *testing.T, f senderFixture, s *store.ReplaySender) {
	t.Helper()
	if i, err := s.NextReady(t.Context()); err != nil || i.ID != f.intent.ID || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
}

func TestReplayFillFrozenAccounting(t *testing.T) {
	bytes, err := os.ReadFile("../evals/fixtures/replay-fill-accounting-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []fillCase
	if err = json.Unmarshal(bytes, &cases); err != nil || len(cases) != 2 {
		t.Fatal(cases, err)
	}
	for _, tc := range cases {
		t.Run(tc.Side, func(t *testing.T) {
			ctx := t.Context()
			f := newSenderFixture(t, tc.Side, fakebroker.Script{})
			s := f.open(t)
			fillSubmit(t, f, s)
			before := f.rows(t).held
			for n, step := range tc.Trades {
				at := f.clock.Add(1)
				fill, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, step.Quantity, step.Price, step.Commission, step.Asset, at)
				if err != nil {
					t.Fatal(err)
				}
				// Until a fresh independent observation also matches, the original outstanding hold remains.
				fillCheck(t, s, "ACCOUNT_DIFFERENCE")
				r := filledReport(t, f, n+1)
				last := r.Recent[0]
				if last.Fill != fill || last.ReservedAmount != before || last.BookedQuantity != step.Booked {
					t.Fatal(last, before, step)
				}
				if err = f.exchange.Redeliver(ctx, int64(n+2)); err != nil {
					t.Fatal(err)
				}
				inv := observeInventory(t, &f)
				read, err := s.SyncDeliveries(ctx)
				if err != nil || read < 2 {
					t.Fatal(read, err)
				}
				startupResult(t, f, "FILLS_RECONCILED")
				r = filledReport(t, f, n+1)
				last = r.Recent[0]
				if last.SettledQuantity != step.Booked || last.ReservedAmount != step.Hold || r.Events != int64(n+2) || r.Cursor != int64(1+2*(n+1)) {
					t.Fatal(r, step)
				}
				bs := map[string]ledger.Balance{}
				for _, b := range inv.Balances {
					bs[b.Asset] = b
				}
				if bs["USDT"].Free != step.FreeCash || bs["USDT"].Locked != step.LockedCash || bs["BTC"].Free != step.FreeBTC || bs["BTC"].Locked != step.LockedBTC {
					t.Fatal(bs, step)
				}
				changes := []store.AssetChange{{Asset: "BTC", Delta: step.BTCDelta}, {Asset: "USDT", Delta: step.CashDelta}}
				if !reflect.DeepEqual(r.Postings, changes) {
					t.Fatal(r.Postings, changes)
				}
				if tc.Side == "BUY" && n == 0 {
					f.a.book.Now = f.cfg.Now
					p := f.a.create(t, "partial-cash-check", atPar("BUY", "0.1"))
					f.a.expectDecision(t, p, risk.InsufficientCash)
					d, _, _ := decisionFor(t, f.a, p)
					if d.HeldCash.String() != "0.04" || d.AvailableCash.String() != "0.2002" || d.OpenBuys.String() != "40" || !d.LocalBuys.IsZero() {
						t.Fatal(d)
					}
				}
				if n+1 < len(tc.Trades) {
					var reflection bool
					if err = f.a.book.Pool.QueryRow(ctx, `SELECT r.reflected AND m.reflected_at=$2 FROM reservations r JOIN intent_order_mappings m USING(intent_id) WHERE r.intent_id=$1`, f.intent.ID, f.a.snapshot.ObservedAt).Scan(&reflection); err != nil || !reflection {
						t.Fatal(reflection, err)
					}
				}
				t.Logf("side=%s trade=%d quantity=%s fee=%s %s booked=%s reserved=%s cash_delta=%s btc_delta=%s", tc.Side, fill.TradeID, fill.Quantity, fill.Commission, fill.CommissionAsset, last.BookedQuantity, last.ReservedAmount, step.CashDelta, step.BTCDelta)
				var prior, remaining string
				var proofs int
				err = f.a.book.Pool.QueryRow(ctx, `SELECT trim_scale(previous_amount)::text,trim_scale(remaining_amount)::text,count(*) OVER()
                    FROM replay_fill_settlements WHERE intent_id=$1 ORDER BY settled_quantity DESC LIMIT 1`, f.intent.ID).Scan(&prior, &remaining, &proofs)
				if err != nil || prior != before || remaining != step.Hold || proofs != n+1 {
					t.Fatal(prior, remaining, proofs, err)
				}
				before = step.Hold
			}
			account, err := f.a.accounts.Current(ctx)
			if err != nil || account.Valuation.NAV != tc.FinalNAV || account.DayPnL == nil || *account.DayPnL != tc.FinalPnL {
				t.Fatal(account, err)
			}
			// Multiple readers/wakeups after a full fill must not repost fees, recreate a reserve or bump risk version.
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					if r, err := s.ReconcileStartup(ctx); err != nil || r.Result != "FILLS_RECONCILED" {
						t.Error(r, err)
					}
				})
			}
			wg.Wait()
			again, err := f.a.accounts.Current(ctx)
			if err != nil || again.Version != account.Version {
				t.Fatal(account.Version, again, err)
			}
			f.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 1, 1, "0"}, 1, 1, 1, 0)
			if tc.Side == "BUY" {
				f.a.book.Now = f.cfg.Now
				f.a.expectDecision(t, f.a.create(t, "post-fill-reduction", atPar("SELL", "0.5")), risk.Allow)
			} else {
				// A fully settled receipt with no hold may fund a new buy only with a current account proof.
				observeInventory(t, &f)
				f.a.book.Now = f.cfg.Now
				p := f.a.create(t, "post-sale-buy", atPar("BUY", "0.2"))
				f.a.expectDecision(t, p, risk.ReconciliationRequired)
				fillCheck(t, s, "FILLS_RECONCILED")
				f.a.expectDecision(t, p, risk.Allow)
			}
		})
	}
}

func TestReplayFillUnmanagedCommission(t *testing.T) {
	ctx := t.Context()
	f := newSenderFixture(t, "SELL", fakebroker.Script{})
	balances := append(append([]ledger.Balance{}, f.a.snapshot.Balances...), ledger.Balance{Asset: "BNB", Free: "1", Locked: "0"})
	if err := f.exchange.SetOpeningBalances(ctx, balances); err != nil {
		t.Fatal(err)
	}
	f.a.snapshot.Balances = balances
	f.a.mark(t, f.clock.Add(1), "100", false)
	s := f.open(t)
	fillSubmit(t, f, s)
	_, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.4", "101", "0.001", "BNB", f.clock.Add(1))
	if err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f)
	fillCheck(t, s, "FEE_RECONCILIATION_REQUIRED")
	r := filledReport(t, f, 1)
	if r.Recent[0].ReservedAmount != "1" || r.Recent[0].SettledQuantity != "0" || !reflect.DeepEqual(r.Postings, []store.AssetChange{{Asset: "BNB", Delta: "-0.001"}, {Asset: "BTC", Delta: "-0.4"}, {Asset: "USDT", Delta: "40.4"}}) {
		t.Fatal(r)
	}
	state, err := f.a.accounts.Current(ctx)
	if err != nil || len(state.Valuation.Outside) != 1 || state.Valuation.Outside[0].Free != "0.999" || state.Valuation.NAV != "1000.4" {
		t.Fatal(state, err)
	}
	f.a.book.Now = f.cfg.Now
	f.a.expectDecision(t, f.a.create(t, "unpriced-fee", atPar("BUY", "0.1")), risk.ReconciliationRequired)
	t.Log("raw_fee=0.001_BNB outside_balance=0.999_BNB cash_delta=40.4_USDT managed_nav=1000.4 buy=RECONCILIATION_REQUIRED")
}

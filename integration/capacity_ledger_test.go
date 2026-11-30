//go:build integration

package integration

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func capacityBalances(cash, btc string) []ledger.Balance {
	return []ledger.Balance{{Asset: "USDT", Free: cash, Locked: "0"}, {Asset: "BTC", Free: btc, Locked: "0"}}
}

func atPar(side, qty string) proposal.Draft {
	return proposal.Draft{Symbol: "BTCUSDT", Side: side, LimitPrice: "100", Quantity: qty}
}

// Supply a frozen upstream reconciliation result. This does not contact a broker or reconcile a fill.
func seedCapacityMapping(t *testing.T, a capacityAccount, i store.Intent, reflectedAt *int64) {
	t.Helper()
	ctx := t.Context()
	err := pgx.BeginFunc(ctx, a.book.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT epoch FROM account_epochs WHERE epoch=$1 AND active FOR UPDATE", a.b.Epoch); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE order_intents SET state='ACKNOWLEDGED' WHERE intent_id=$1", i.ID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id,reflected_at)
			VALUES($1,$2,$3,$4,'BTCUSDT',17,$5) ON CONFLICT (intent_id) DO UPDATE SET reflected_at=EXCLUDED.reflected_at`,
			i.ID, a.b.Environment, a.b.AccountID, a.b.Epoch, reflectedAt); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE reservations SET reflected=$1 WHERE intent_id=$2", reflectedAt != nil, i.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", a.b.Epoch)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReplayCapacityPartialOrderEvidence(t *testing.T) {
	a, ctx := newCapacityAccount(t, capacityBalances("900", "1"), capacityAt), t.Context()
	first := a.create(t, "first-buy", atPar("BUY", "0.8"))
	i, err := first.confirm(ctx, a.book)
	if err != nil {
		t.Fatal(err)
	}
	s := a.snapshot
	s.ObservedAt += 100
	s.Balances = capacityBalances("820", "1.3")
	s.Balances[0].Locked = "50"
	s.OpenOrders = []ledger.Order{{Symbol: "BTCUSDT", ID: 17, Side: "BUY", Type: "LIMIT", Status: "PARTIALLY_FILLED", Price: "100", Quantity: "0.8", Executed: "0.3"}}
	if err := a.accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	a.snapshot, a.book.Now = s, replayClock(s.ObservedAt)
	second := a.create(t, "second-buy", atPar("BUY", "0.7"))
	if _, err := second.confirm(ctx, a.book); !errors.Is(err, risk.ReconciliationRequired) {
		t.Fatal("unknown external order", err)
	}
	seedCapacityMapping(t, a, i, nil)
	if _, err := second.confirm(ctx, a.book); !errors.Is(err, risk.SymbolExposureLimit) {
		t.Fatal("identifier alone released a hold", err)
	}
	old := s.ObservedAt
	seedCapacityMapping(t, a, i, &old)
	s.ObservedAt++
	if err := a.accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	a.snapshot, a.book.Now = s, replayClock(s.ObservedAt)
	if _, err := second.confirm(ctx, a.book); !errors.Is(err, risk.SymbolExposureLimit) {
		t.Fatal("older snapshot released a current hold", err)
	}
	before, _, link := decisionFor(t, a, second)
	if link != nil || before.UnmappedOrders != 0 || before.LocalBuys.String() != "30" || before.AvailableCash.String() != "739.92" || before.Projected.String() != "280" {
		t.Fatal(before)
	}
	seedCapacityMapping(t, a, i, &s.ObservedAt)
	if _, err := second.confirm(ctx, a.book); err != nil {
		t.Fatal(err)
	}
	after, _, link := decisionFor(t, a, second)
	if link == nil || after.Position.String() != "130" || after.OpenBuys.String() != "50" || !after.LocalBuys.IsZero() ||
		after.HeldCash.String() != "0.08" || after.AvailableCash.String() != "819.92" || after.Projected.String() != "250" {
		t.Fatal(after)
	}
	checkCapacityRows(t, a, 2, 5)
	t.Logf("partial_order=17 executed=0.3 remaining=0.5 old_proof_projected=%s current_proof_projected=%s kept_fee=%s decisions=5 approvals=2", before.Projected, after.Projected, after.HeldCash)
}

func TestReplayCapacityUnknownSellAndScope(t *testing.T) {
	a, ctx := newCapacityAccount(t, capacityBalances("900", "1"), capacityAt), t.Context()
	one := a.create(t, "unknown-sell", atPar("SELL", "0.6"))
	i, err := one.confirm(ctx, a.book)
	if err != nil {
		t.Fatal(err)
	}
	// Inject the state observed by the reviewer. The dispatch barrier is a later package.
	if _, err := a.book.Pool.Exec(ctx, "UPDATE order_intents SET state='SUBMISSION_UNKNOWN' WHERE intent_id=$1", i.ID); err != nil {
		t.Fatal(err)
	}
	a.b.OwnerID = "second-operator"
	buy := a.create(t, "buy", atPar("BUY", "0.1"))
	if _, err := buy.confirm(ctx, a.book); !errors.Is(err, risk.UnknownSubmission) {
		t.Fatal(err)
	}
	sell := a.create(t, "sell-too-much", atPar("SELL", "0.5"))
	if _, err := sell.confirm(ctx, a.book); !errors.Is(err, risk.InsufficientAsset) {
		t.Fatal(err)
	}
	allowed := a.create(t, "reduce-free", atPar("SELL", "0.4"))
	if _, err := allowed.confirm(ctx, a.book); err != nil {
		t.Fatal(err)
	}
	d, _, _ := decisionFor(t, a, allowed)
	if d.UnknownIntents != 1 || d.AvailableBase.String() != "0.4" {
		t.Fatal(d)
	}
	checkCapacityRows(t, a, 2, 4)
	// Another account in the same venue and a fresh epoch have independent reservations.
	other := a
	other.accounts.AccountID = "independent"
	createNew := func(a capacityAccount, id string) capacitySelection {
		if err := a.accounts.Record(ctx, a.snapshot, a.snapshot.ObservedAt, false); err != nil {
			t.Fatal(err)
		}
		state, err := a.accounts.Current(ctx)
		if err != nil {
			t.Fatal(err)
		}
		a.b.AccountID, a.b.Epoch = a.accounts.AccountID, state.Epoch
		next := a.create(t, id, atPar("SELL", "1"))
		if _, err := next.confirm(ctx, a.book); err != nil {
			t.Fatal(err)
		}
		d, pv, _ := decisionFor(t, a, next)
		if pv != 1 || d.UnknownIntents != 0 || d.AvailableBase.String() != "1" {
			t.Fatal(pv, d)
		}
		return next
	}
	createNew(other, "other-account")
	if _, err := a.book.Pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", a.b.Epoch); err != nil {
		t.Fatal(err)
	}
	createNew(a, "new-epoch")
	if _, err := buy.confirm(ctx, a.book); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("old epoch", err)
	}
}

func TestReplayCapacityRiskAuditCommitFailure(t *testing.T) {
	for _, tc := range []struct {
		name, qty string
		want      risk.Reason
		approvals int
	}{
		{"admit", "0.5", risk.Allow, 1}, {"decline", "2", risk.SingleBuyLimit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, ctx := newCapacityAccount(t, capacityBalances("1000", "0"), capacityAt), t.Context()
			proposal := a.create(t, "trial", atPar("BUY", tc.qty))
			_, err := a.book.Pool.Exec(ctx, `CREATE FUNCTION fixture_risk_failure() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'risk decision commit failed'; END; $$;
				CREATE CONSTRAINT TRIGGER reject_risk AFTER INSERT ON risk_decisions DEFERRABLE INITIALLY DEFERRED
				FOR EACH ROW EXECUTE FUNCTION fixture_risk_failure()`)
			if err != nil {
				t.Fatal(err)
			}
			i, err := proposal.confirm(ctx, a.book)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "P0001" || i != (store.Intent{}) {
				t.Fatal("result escaped before COMMIT", i, err)
			}
			checkCapacityRows(t, a, 0, 0)
			state, err := a.accounts.Current(ctx)
			if err != nil || state.Version != 1 {
				t.Fatal(state.Version, err)
			}
			if _, err := a.book.Pool.Exec(ctx, "DROP TRIGGER reject_risk ON risk_decisions"); err != nil {
				t.Fatal(err)
			}
			_, err = proposal.confirm(ctx, a.book)
			if tc.want == risk.Allow && err != nil || tc.want != risk.Allow && !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			checkCapacityRows(t, a, tc.approvals, 1)
		})
	}
}

func TestReplayCapacityRequiresCheckableInputs(t *testing.T) {
	a, ctx := newCapacityAccount(t, capacityBalances("1000", "0"), capacityAt), t.Context()
	p := a.create(t, "manual", atPar("BUY", "0.5"))
	b := a.b
	b.Environment = config.Testnet
	if _, err := a.book.ConfirmReplayCapacity(ctx, b, p.v.Reference(), p.rules); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	a.book.Now = replayClock(capacityAt + 4991)
	if _, err := p.confirm(ctx, a.book); !errors.Is(err, evidence.ErrStale) {
		t.Fatal("stale quote accepted", err)
	}
	checkCapacityRows(t, a, 0, 0)
	a.book.Now = replayClock(capacityAt + 4990)
	if _, err := p.confirm(ctx, a.book); err != nil {
		t.Fatal("5s inclusive", err)
	}
	checkCapacityRows(t, a, 1, 1)
}

func TestReplayCapacityAuditsLargeRejectedNotional(t *testing.T) {
	a, ctx := newCapacityAccount(t, capacityBalances("1000", "0"), capacityAt), t.Context()
	const maximum = "99999999999999999999"
	a.rules.Market.Filters = []broker.Filter{
		{Type: "PRICE_FILTER", MinPrice: "1", MaxPrice: maximum, Tick: "1"},
		{Type: "LOT_SIZE", MinQty: "1", MaxQty: maximum, Step: "1"},
		{Type: "MIN_NOTIONAL", MinNotional: "1"},
	}
	p := a.create(t, "outside-capacity", proposal.Draft{Symbol: "BTCUSDT", Side: "BUY", LimitPrice: maximum, Quantity: maximum})
	if _, err := p.confirm(ctx, a.book); !errors.Is(err, risk.PriceDeviation) {
		t.Fatal("lost reason on a wire-valid, oversized proposal", err)
	}
	d, _, link := decisionFor(t, a, p)
	if link != nil || d.Gross.String() != "9999999999999999999800000000000000000001" {
		t.Fatal(d.Gross, link)
	}
	checkCapacityRows(t, a, 0, 1)
}

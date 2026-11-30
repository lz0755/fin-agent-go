//go:build integration

package integration

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type drawdownSeries struct {
	StartAt      int64  `json:"start_at"`
	StartingCash string `json:"starting_usdt"`
	StartingBTC  string `json:"starting_btc"`
	Baseline     string `json:"baseline_nav"`
	Observations []struct {
		Offset  int64       `json:"offset_ms"`
		Price   string      `json:"btc_mid"`
		NAV     string      `json:"nav"`
		PnL     string      `json:"pnl"`
		Halted  bool        `json:"halted"`
		Reason  risk.Reason `json:"buy_reason"`
		Version int64       `json:"version_after_record"`
	} `json:"observations"`
}

func drawdownSnapshot(base ledger.Snapshot, at int64, btcMid string) ledger.Snapshot {
	base.ObservedAt = at
	base.Quotes = append([]evidence.Quote(nil), base.Quotes...)
	for n := range base.Quotes {
		q := &base.Quotes[n]
		q.SourceTime, q.ReceivedAt = at, at
		if q.Symbol == "BTCUSDT" {
			q.Bid, q.Ask = btcMid, btcMid
		}
	}
	return base
}

func (a *capacityAccount) mark(t *testing.T, at int64, btcMid string, reconciled bool) store.AccountState {
	t.Helper()
	a.snapshot = drawdownSnapshot(a.snapshot, at, btcMid)
	if err := a.accounts.Record(t.Context(), a.snapshot, at, reconciled); err != nil {
		t.Fatal(err)
	}
	a.book.Now = replayClock(at)
	state, err := a.accounts.Current(t.Context())
	if err != nil || state.Drawdown == nil {
		t.Fatal(state, err)
	}
	return state
}

func etherBuy() proposal.Draft {
	return proposal.Draft{Symbol: "ETHUSDT", Side: "BUY", LimitPrice: "100", Quantity: "0.25"}
}

func (a capacityAccount) expectDecision(t *testing.T, selection capacitySelection, reason risk.Reason) store.Intent {
	t.Helper()
	intent, err := selection.confirm(t.Context(), a.book)
	if reason == risk.Allow {
		if err != nil || intent.State != "READY" {
			t.Fatal("expected admitted intent", intent, err)
		}
	} else if !errors.Is(err, reason) || intent != (store.Intent{}) {
		t.Fatal("expected denial", reason, intent, err)
	}
	d, _, link := decisionFor(t, a, selection)
	if d.Reason != reason || d.Drawdown == nil || (link == nil) != (reason != risk.Allow) {
		t.Fatal(d, link)
	}
	return intent
}

func TestReplayDrawdownThresholdAndRebound(t *testing.T) {
	raw, err := os.ReadFile("../evals/fixtures/replay-drawdown-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var f drawdownSeries
	if err := config.Decode(raw, &f); err != nil || len(f.Observations) != 4 {
		t.Fatal(f, err)
	}
	a := newCapacityAccount(t, capacityBalances(f.StartingCash, f.StartingBTC), f.StartAt)
	var firstHalt int64
	for idx, step := range f.Observations {
		at := f.StartAt + step.Offset
		state := a.mark(t, at, step.Price, false)
		if state.Valuation.NAV != step.NAV || state.DayPnL == nil || *state.DayPnL != step.PnL ||
			state.Baseline == nil || state.Baseline.Start != f.StartAt || state.Baseline.NAV != f.Baseline || state.Version != step.Version {
			t.Fatalf("observation %d: %+v", idx, state)
		}
		if step.Halted && firstHalt == 0 {
			firstHalt = at
		}
		d := state.Drawdown
		if d.HaltAt != firstHalt || (step.Halted && (d.HaltNAV != "950" || d.HaltBaselineAt != f.StartAt || d.HaltBaselineNAV != f.Baseline)) {
			t.Fatal("incorrect trigger evidence", d)
		}
		// Use ETH to keep existing BTC concentration out of the new buy's independent checks.
		buy := a.create(t, []string{"near", "at-limit", "lower", "rebound"}[idx], etherBuy())
		a.expectDecision(t, buy, step.Reason)
		t.Logf("mid=%s nav=%s pnl=%s version=%d halt_at=%d buy=%s", step.Price, state.Valuation.NAV, *state.DayPnL, state.Version, d.HaltAt, step.Reason)
	}
	reduce := proposal.Draft{Symbol: "BTCUSDT", Side: "SELL", LimitPrice: "101", Quantity: "2"}
	manual := a.create(t, "manual-reduce", reduce)
	i := a.expectDecision(t, manual, risk.Allow)
	reduce.Quantity = "3.25"
	a.expectDecision(t, a.create(t, "oversell", reduce), risk.InsufficientAsset)
	d, _, _ := decisionFor(t, a, manual)
	if d.Gross.String() != "202" || d.SingleCeiling.String() != "100.5" || d.Drawdown.HaltAt != firstHalt {
		t.Fatal(d)
	}
	var state, released string
	err = a.book.Pool.QueryRow(t.Context(), `SELECT i.state,b.released_usdt::text FROM replay_drawdown_aborts b JOIN order_intents i USING(intent_id)`).Scan(&state, &released)
	if err != nil || state != "ABORTED" || released != "25.025" {
		t.Fatal(state, released, err)
	}
	t.Logf("aborted_buy_release=%s sell_intent=%d manual_sell_usdt=202 verified_base=5 oversell=INSUFFICIENT_ASSET", released, i.ID)
}

func TestReplayDrawdownUTCDayAndEpoch(t *testing.T) {
	midnight := time.UnixMilli(capacityAt).UTC().Truncate(24 * time.Hour).Add(24 * time.Hour).UnixMilli()
	a := newCapacityAccount(t, capacityBalances("500", "5"), midnight-1000)
	a.mark(t, midnight-500, "100", false)
	crossing := a.create(t, "across-midnight", etherBuy())
	// Both the account and quote are fresh. UTC changes between the two final review reads.
	calls := 0
	a.book.Now = func() time.Time {
		calls++
		if calls == 1 {
			return time.UnixMilli(midnight - 1)
		}
		return time.UnixMilli(midnight)
	}
	a.expectDecision(t, crossing, risk.BaselineRequired)
	state := a.mark(t, midnight+100, "90", false)
	if state.Baseline != nil || state.Drawdown.HaltAt != 0 {
		t.Fatal(state)
	}
	a.expectDecision(t, crossing, risk.BaselineRequired)
	// Current spot balances are sufficient to verify a reduction during the baseline pause.
	reduce := proposal.Draft{Symbol: "BTCUSDT", Side: "SELL", LimitPrice: "90", Quantity: "1"}
	a.expectDecision(t, a.create(t, "day-gap-sell", reduce), risk.Allow)
	state = a.mark(t, midnight+100, "90", true)
	if state.Baseline == nil || state.Baseline.Start != midnight+100 || state.Baseline.NAV != "950" {
		t.Fatal(state)
	}
	a.expectDecision(t, crossing, risk.Allow)
	state = a.mark(t, midnight+200, "80.5", false) // 902.5 is exactly 95% of 950.
	if state.Drawdown.HaltNAV != "902.5" || state.Drawdown.HaltBaselineAt != midnight+100 {
		t.Fatal(state.Drawdown)
	}
	tomorrow := midnight + 86400000
	state = a.mark(t, tomorrow, "110", false)
	if state.Baseline == nil || state.Baseline.NAV != "1050" || state.Drawdown.HaltAt != midnight+200 {
		t.Fatal(state)
	}
	a.expectDecision(t, a.create(t, "new-day-buy", etherBuy()), risk.DrawdownHalt)
	state = a.mark(t, tomorrow, "110", true)
	if state.Drawdown.HaltAt != midnight+200 {
		t.Fatal("baseline reconciliation cleared halt", state)
	}
	oldEpoch := a.b.Epoch
	if _, err := a.book.Pool.Exec(t.Context(), "UPDATE account_epochs SET active=false WHERE epoch=$1", oldEpoch); err != nil {
		t.Fatal(err)
	}
	state = a.mark(t, tomorrow+1, "110", false)
	if state.Epoch == oldEpoch || state.Version != 1 || state.Drawdown.HaltAt != 0 {
		t.Fatal(state)
	}
	if _, err := crossing.confirm(t.Context(), a.book); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("archived scope", err)
	}
	a.b.Epoch = state.Epoch
	a.expectDecision(t, a.create(t, "new-epoch-buy", etherBuy()), risk.Allow)
	var at int64
	if err := a.book.Pool.QueryRow(t.Context(), "SELECT triggered_at FROM replay_drawdown_halts WHERE epoch=$1", oldEpoch).Scan(&at); err != nil || at != midnight+200 {
		t.Fatal(at, err)
	}
	t.Logf("missing_baseline=DENY reconciled_baseline=950 next_day_baseline=1050 carry_halt=true archived_epoch=%d new_epoch=%d new_epoch_buy=ALLOW", oldEpoch, a.b.Epoch)
}

func TestReplayDrawdownTransactionRollback(t *testing.T) {
	a := newCapacityAccount(t, capacityBalances("500", "5"), capacityAt)
	buy := a.create(t, "ready-buy", etherBuy())
	intent := a.expectDecision(t, buy, risk.Allow)
	// Fail at COMMIT after the snapshot, halt, intent transition, release and audit were staged.
	_, err := a.book.Pool.Exec(t.Context(), `CREATE FUNCTION fail_trip_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected trip commit error'; END; $$;
		CREATE CONSTRAINT TRIGGER fail_at_commit AFTER INSERT ON replay_drawdown_halts
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_trip_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	breach := drawdownSnapshot(a.snapshot, capacityAt+1, "90")
	err = a.accounts.Record(t.Context(), breach, breach.ObservedAt, false)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" {
		t.Fatal(err)
	}
	state, err := a.accounts.Current(t.Context())
	if err != nil || state.Version != 2 || state.Snapshot.ObservedAt != capacityAt || state.Drawdown.HaltAt != 0 {
		t.Fatal(state, err)
	}
	var ok bool
	err = a.book.Pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM replay_drawdown_aborts)=0
		AND (SELECT count(*) FROM order_intents WHERE intent_id=$1 AND state='READY')=1
		AND (SELECT count(*) FROM reservations WHERE intent_id=$1 AND amount=25.025)=1`, intent.ID).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err = a.book.Pool.Exec(t.Context(), "DROP TRIGGER fail_at_commit ON replay_drawdown_halts"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		state = a.mark(t, breach.ObservedAt, "90", false)
	}
	if state.Version != 3 || state.Drawdown.HaltAt != breach.ObservedAt {
		t.Fatal(state)
	}
	retry, err := buy.confirm(t.Context(), a.book)
	if err != nil || retry.ID != intent.ID || retry.State != "ABORTED" {
		t.Fatal(retry, err)
	}
	t.Log("commit_failure=P0001 prior_ready=1 prior_hold=25.025 retry_same_intent=ABORTED")
}

func TestReplayDrawdownRequiresValidEvidence(t *testing.T) {
	a := newCapacityAccount(t, capacityBalances("500", "5"), capacityAt)
	breach := drawdownSnapshot(a.snapshot, capacityAt+1, "90")
	bad := drawdownSnapshot(a.snapshot, capacityAt+1, "-90")
	for _, tc := range []struct {
		snapshot ledger.Snapshot
		now      int64
		want     error
	}{
		{bad, bad.ObservedAt, evidence.ErrInvalid},
		{breach, breach.ObservedAt + 5001, evidence.ErrStale},
		{drawdownSnapshot(a.snapshot, capacityAt-1, "90"), capacityAt, evidence.ErrStale},
		{drawdownSnapshot(a.snapshot, capacityAt, "90"), capacityAt, evidence.ErrConflict},
	} {
		if err := a.accounts.Record(t.Context(), tc.snapshot, tc.now, false); !errors.Is(err, tc.want) {
			t.Fatal("invalid observation entered ledger", err)
		}
	}
	state, err := a.accounts.Current(t.Context())
	if err != nil || state.Drawdown.HaltAt != 0 || state.Version != 1 || state.Valuation.NAV != "1000" {
		t.Fatal(state, err)
	}
	// Total loss with an established baseline is a breach. An empty new account has no positive baseline.
	a.snapshot.Balances = capacityBalances("0", "0")
	state = a.mark(t, capacityAt+2, "100", false)
	if state.Drawdown.HaltAt != capacityAt+2 || state.Drawdown.HaltNAV != "0" || state.Version != 2 {
		t.Fatal(state)
	}
	a.accounts.AccountID = "empty"
	state = a.mark(t, capacityAt+2, "100", false)
	if state.Baseline != nil || state.Drawdown.HaltAt != 0 || state.Version != 1 {
		t.Fatal(state)
	}
	a.b.AccountID, a.b.Epoch = a.accounts.AccountID, state.Epoch
	a.expectDecision(t, a.create(t, "zero-baseline-buy", etherBuy()), risk.BaselineRequired)
	state = a.mark(t, capacityAt+3, "100", true)
	if state.Baseline != nil || state.Drawdown.HaltAt != 0 {
		t.Fatal(state)
	}
}

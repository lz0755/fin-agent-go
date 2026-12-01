//go:build integration

package integration

import (
	"encoding/json"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayDrawdownMigrationFindsHistoricalBreach(t *testing.T) {
	ctx, pool := t.Context(), isolatedPool(t)
	schemaThrough(t, pool, "007_replay_capacity.sql")
	// A 007 ledger with a rebound, an unrelated late baseline, an archived epoch and the other mode.
	var activeEpoch int64
	for _, acct := range []struct {
		id             string
		mode           config.Mode
		active         bool
		baselineOffset int64
		baselineNAV    string
	}{
		{"migrated", config.Replay, true, 0, "1000"}, {"late-start", config.Replay, true, 3, "1005"},
		{"archived", config.Replay, false, 0, "1000"}, {"migrated", config.Testnet, true, 0, "1000"},
	} {
		var epoch int64
		err := pool.QueryRow(ctx, "INSERT INTO account_epochs(mode,account_id,active,portfolio_version) VALUES($1,$2,$3,7) RETURNING epoch",
			acct.mode, acct.id, acct.active).Scan(&epoch)
		if err != nil {
			t.Fatal(err)
		}
		if acct.mode == config.Replay && acct.id == "migrated" {
			activeEpoch = epoch
		}
		s := ledger.Snapshot{Schema: "account/v1", Venue: acct.mode.Venue(), Balances: capacityBalances("500", "5"), OpenOrders: []ledger.Order{},
			Quotes: []evidence.Quote{{Venue: acct.mode.Venue(), Symbol: "BTCUSDT", BidQty: "10", AskQty: "10"}}}
		for offset, mid := range []string{"100", "90", "89", "101"} {
			at := capacityAt + int64(offset)
			s = drawdownSnapshot(s, at, mid)
			view, err := s.Value(acct.mode, at)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			_, err = pool.Exec(ctx, `INSERT INTO account_snapshots(mode,account_id,epoch,observed_at,portfolio_version,state_hash,payload,managed_nav)
				VALUES($1,$2,$3,$4,7,$5,$6::jsonb,$7::text::numeric)`, acct.mode, acct.id, epoch, at, s.BusinessHash(), raw, view.NAV)
			if err != nil {
				t.Fatal(err)
			}
		}
		_, err = pool.Exec(ctx, `INSERT INTO daily_baselines(mode,account_id,epoch,utc_day,start_at,nav)
			VALUES($1,$2,$3,$4::text::date,$5,$6::text::numeric)`, acct.mode, acct.id, epoch, evidence.UTCDay(capacityAt), capacityAt+acct.baselineOffset, acct.baselineNAV)
		if err != nil {
			t.Fatal(err)
		}
	}
	_, rules := manualTerms(t)
	b := proposal.Binding{OwnerID: "operator-1", AccountID: "migrated", Epoch: activeEpoch, Environment: config.Replay}
	book := store.Proposals{Pool: pool, Now: replayClock(capacityAt + 3)}
	v, err := book.Create(ctx, b, "pre-upgrade", atPar("BUY", "0.25"), rules)
	if err != nil {
		t.Fatal(err)
	}
	// A committed, unsent approval made before this policy existed.
	_, err = pool.Exec(ctx, `WITH a AS (
		INSERT INTO approvals(proposal_id,version,payload_hash,actor,approved_at,policy_version,reviewed_portfolio_version,account_as_of,quote_as_of)
		VALUES('pre-upgrade',1,$1,'operator-1',$2,'replay-spot-capacity/v1',6,$2,$2) RETURNING approval_id
	), i AS (INSERT INTO order_intents(approval_id,state) SELECT approval_id,'READY' FROM a RETURNING intent_id),
	r AS (INSERT INTO reservations(intent_id,asset,amount,fee_buffer_usdt,exposure_usdt) SELECT intent_id,'USDT',25.025,0.025,25 FROM i),
	o AS (INSERT INTO outbox(intent_id,kind,created_at) SELECT intent_id,'INTENT_READY',$2 FROM i),
	audit AS (INSERT INTO audit_events(proposal_id,version,action,actor,recorded_at,intent_id)
		SELECT 'pre-upgrade',1,'APPROVED','operator-1',$2,intent_id FROM i)
	UPDATE proposal_heads SET state='APPROVED' WHERE proposal_id='pre-upgrade'`, v.PayloadHash, capacityAt+3)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	var ok bool
	err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM replay_drawdown_halts)=2
		AND (SELECT count(*) FROM replay_drawdown_halts WHERE triggered_at=$1)=2
		AND (SELECT count(*) FROM account_snapshots WHERE portfolio_version=7)=16
		AND (SELECT count(*) FROM account_epochs WHERE portfolio_version=7)=3
		AND (SELECT count(*) FROM replay_drawdown_aborts WHERE released_usdt=25.025)=1
		AND (SELECT count(*) FROM order_intents WHERE state='ABORTED')=1 AND (SELECT count(*) FROM reservations)=0`, capacityAt+1).Scan(&ok)
	if err != nil || !ok {
		t.Fatal("backfill changed history or skipped a trip", ok, err)
	}
	accounts := store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "migrated"}
	state, err := accounts.Current(ctx)
	if err != nil || state.Version != 8 || state.Valuation.NAV != "1005" || state.Drawdown.HaltNAV != "950" || state.Drawdown.HaltBaselineNAV != "1000" {
		t.Fatal(state, err)
	}
	accounts.AccountID = "late-start"
	late, err := accounts.Current(ctx)
	if err != nil || late.Drawdown.HaltAt != 0 || late.Baseline.Start != capacityAt+3 {
		t.Fatal(late, err)
	}
	accounts.AccountID, accounts.Mode = "migrated", config.Testnet
	external, err := accounts.Current(ctx)
	if err != nil || external.Drawdown != nil || external.Version != 7 {
		t.Fatal(external, err)
	}
	t.Log("upgrade=007 first_breach=950 latest_nav=1005 halted_active=1 halted_archived=1 old_ready_aborted=1 released=25.025 historical_snapshots_preserved=16")
}

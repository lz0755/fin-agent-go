//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"path/filepath"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type recoveryObservation struct {
	store.ReplayReadClient
	alter func(*broker.ReplayInventory)
}

func (v recoveryObservation) Inventory(ctx context.Context) (broker.ReplayInventory, error) {
	inv, err := v.ReplayReadClient.Inventory(ctx)
	if err == nil {
		v.alter(&inv)
	}
	return inv, err
}

func TestReplayRestoreConflictingEvidenceRollsBack(t *testing.T) {
	r := newRecoveryFixture(t)
	r.fill(t)
	r.restore(t)
	f := r.targetFixture()
	for _, c := range []struct {
		name   string
		change func(*broker.ReplayInventory)
		reason string
	}{
		{"terms", func(v *broker.ReplayInventory) { v.ClosedOrders[0].Price = "101" }, "APPROVED_TERMS_DIFFER"},
		{"missing_trade", func(v *broker.ReplayInventory) { v.Fills = v.Fills[:0] }, "MISSING_TRADE_EVIDENCE"},
		// The mapping was inserted in the savepoint; the independent balance check must roll it back.
		{"balance", func(v *broker.ReplayInventory) { v.Balances[0].Free = "-1" }, "INVALID_INVENTORY"},
	} {
		t.Run(c.name, func(t *testing.T) {
			report, err := store.ReviewRestoredReplay(t.Context(), f.a.accounts, f.cfg.RuntimeDir, recoveryObservation{r.f.venue, c.change})
			gaps := report.Check.RestoreGaps
			if err != nil || len(gaps) == 0 || gaps[0].Reason != c.reason {
				t.Fatal(report, err)
			}
			f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 0, 0, "60.06"}, 1, 1, 1, 0)
			var resolved int64
			if err = r.target.QueryRow(t.Context(), "SELECT count(*) FROM replay_unknown_schedule WHERE resolved_at IS NOT NULL").Scan(&resolved); err != nil || resolved != 0 {
				t.Fatal(resolved, err)
			}
		})
	}
	valid := r.review(t, "RESTORE_INCOMPLETE")
	if valid.Check.Result != "ACCOUNT_DIFFERENCE" || filledReport(t, f, 1).Recent[0].ReservedAmount != "60.06" {
		t.Fatal(valid)
	}
}

func TestReplayRestoreUpgradeFrom013(t *testing.T) {
	source, dsn := recoveryDatabase(t)
	target, targetDSN := recoveryDatabase(t)
	schemaThrough(t, source, "013_replay_stream.sql")
	accounts := store.Accounts{Pool: source, AccountID: "old-" + rand.Text(), Mode: config.Replay}
	a := historicalAccount(t, accounts)
	intent, err := approveOld(t, a, "prior", "BUY", "0.2", "0.02")
	if err != nil {
		t.Fatal(err)
	}
	old := a.create(t, "pending", atPar("BUY", "0.1"))
	cfg := recoveryConfig(t, accounts.AccountID, t.TempDir())
	bundle := filepath.Join(t.TempDir(), "from-013")
	var m store.BackupManifest
	cliJSON(t, recoveryCommand(t.Context(), dsn, cfg, "backup-replay", bundle), &m, "")
	if len(m.Artifacts) != 0 {
		t.Fatal(m)
	}
	configPath := recoveryConfig(t, accounts.AccountID, t.TempDir())
	runtimeDir := t.TempDir()
	var state store.RestoreState
	for range 2 {
		cliJSON(t, recoveryCommand(t.Context(), targetDSN, configPath, "restore-replay", bundle, runtimeDir), &state, "")
	}
	if !state.Required || state.FrozenReady != 1 || state.Invalidated != 1 {
		t.Fatal(state)
	}
	var migrated, srcVersion, targetVersion int64
	var frozen, client, amount string
	if err = target.QueryRow(t.Context(), `SELECT i.state,i.client_order_id,r.amount::text,(SELECT count(*) FROM schema_migrations WHERE name='014_replay_restore.sql')
        FROM order_intents i JOIN reservations r USING(intent_id) WHERE i.intent_id=$1`, intent.ID).Scan(&frozen, &client, &amount, &migrated); err != nil || migrated != 1 || frozen != "SUBMISSION_UNKNOWN" || amount != "20.02" || client != intent.ClientOrderID {
		t.Fatal(frozen, client, amount, migrated, err)
	}
	if err = source.QueryRow(t.Context(), "SELECT count(*) FROM schema_migrations").Scan(&srcVersion); err != nil {
		t.Fatal(err)
	}
	if err = target.QueryRow(t.Context(), "SELECT count(*) FROM schema_migrations").Scan(&targetVersion); err != nil || srcVersion != 13 || targetVersion < 14 {
		t.Fatal(srcVersion, targetVersion, err)
	}
	h, err := (store.Proposals{Pool: target}).Current(t.Context(), a.b, old.v.Payload.ProposalID)
	if err != nil || h.State != "INVALIDATED_BY_RESTORE" || h.Version != old.v {
		t.Fatal(h, err)
	}
	t.Log("source_schema=013 restored_schema=014 migrations_retried=true original_client_order_id_preserved=true reserved_USDT=20.02 approved_intents=1 invalidated_heads=1 submissions=0")
}

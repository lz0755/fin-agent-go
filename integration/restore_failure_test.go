//go:build integration

package integration

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayRestoreKilledBeforeFreeze(t *testing.T) {
	ctx, end := context.WithTimeout(t.Context(), 30*time.Second)
	defer end()
	r := newRecoveryFixture(t)
	gate, err := r.target.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	if _, err = gate.Exec(ctx, "SELECT pg_advisory_lock(781350106812)"); err != nil {
		t.Fatal(err)
	}
	defer gate.Exec(context.Background(), "SELECT pg_advisory_unlock_all()")
	// Pause after the actual pg_restore COMMIT, before migrations/sealing, without changing the restore program.
	app := r.cmd(ctx, "restore-replay", r.bundle, r.f.cfg.RuntimeDir)
	if err = app.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if app.ProcessState == nil {
			_ = app.Process.Kill()
			_ = app.Wait()
		}
	})
	waitStream(t, ctx, "archived application tables are visible", func() bool {
		var imported bool
		if err := r.target.QueryRow(ctx, "SELECT to_regclass('public.order_intents') IS NOT NULL").Scan(&imported); err != nil {
			t.Fatal(err)
		}
		return imported
	})
	fixed := r.targetFixture()
	fixed.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
	var before store.RestoreState
	cliJSON(t, r.cmd(ctx, "recovery-status", r.f.cfg.RuntimeDir), &before, "")
	if before.Phase != "IMPORTING" || !before.Required {
		t.Fatal(before)
	}
	if _, err = fixed.a.book.Create(ctx, fixed.a.b, "racing-approval", atPar("BUY", "0.1"), fixed.a.rules); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if err = fixed.a.accounts.Record(ctx, fixed.a.snapshot, fixed.a.snapshot.ObservedAt, false); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if err = app.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = app.Wait(); err == nil {
		t.Fatal("expected terminated restore")
	}
	if _, err = gate.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	fixed.cfg.RuntimeDir = t.TempDir()
	if sender, err := store.OpenReplaySender(ctx, fixed.cfg, fixed.venue); sender != nil || !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(sender, err)
	}
	cliJSON(t, r.cmd(ctx, "review-restored-replay", r.f.socket, r.f.cfg.RuntimeDir), nil, "RESTORE_INCOMPLETE")
	after := r.restore(t)
	if before.Bundle != after.Bundle {
		t.Fatal(before, after)
	}
	review := r.review(t, "RESTORE_INCOMPLETE")
	if len(review.Check.RestoreGaps) != 1 || review.Check.RestoreGaps[0].Reason != "RESTORED_ORDER_NOT_FOUND" || review.Check.RestoreGaps[0].IntentID != r.f.intent.ID {
		t.Fatal(review)
	}
	fixed.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
	t.Log("kill_after_database_commit=true visible_state_before_freeze=READY alternate_directory_send_blocked=true resumed_same_bundle=true missing_external_order=1 preserved_hold=60.06 submissions=0 venue_receipts=0")
}

func TestReplayRestoreMissingAndDamagedSnapshots(t *testing.T) {
	r := newRecoveryFixture(t)
	ctx := t.Context()
	missing, damaged := r.manifest.Artifacts[0], r.manifest.Artifacts[1]
	snapshot := func(id string) string { return filepath.Join(r.bundle, "snapshots", id+".json") }
	if err := os.Remove(snapshot(missing.ID)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapshot(damaged.ID), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	var blocked store.RestoreState
	cliJSON(t, r.cmd(ctx, "restore-replay", r.bundle, r.f.cfg.RuntimeDir), &blocked, "RESTORE_INCOMPLETE")
	if !blocked.Required || blocked.Phase != "AWAITING_SNAPSHOTS" || blocked.Invalidated != 1 || len(blocked.Issues) != 2 ||
		blocked.Issues[0].BackupArtifact != missing || blocked.Issues[0].Problem != "SNAPSHOT_MISSING" || blocked.Issues[1].BackupArtifact != damaged || blocked.Issues[1].Problem != "SNAPSHOT_CORRUPT" {
		t.Fatal(blocked)
	}
	var persisted store.RestoreState
	cliJSON(t, r.cmd(ctx, "recovery-status", r.f.cfg.RuntimeDir), &persisted, "")
	otherDir := recoveryConfig(t, r.f.a.b.AccountID, t.TempDir())
	cliJSON(t, recoveryCommand(ctx, r.targetDSN, otherDir, "restore-replay", r.bundle, r.f.cfg.RuntimeDir), nil, evidence.ErrConflict.Error())
	if len(persisted.Issues) != 2 {
		t.Fatal(persisted)
	}
	cliJSON(t, r.cmd(ctx, "review-restored-replay", r.f.socket, r.f.cfg.RuntimeDir), nil, "RESTORE_INCOMPLETE")
	for _, item := range []store.BackupArtifact{missing, damaged} {
		if _, _, err := r.restored.Read(ctx, item.Kind, item.ID); !errors.Is(err, evidence.ErrMissing) {
			t.Fatal(item, err)
		}
		_, original, err := r.origin.Read(ctx, item.Kind, item.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(snapshot(item.ID), original, 0600); err != nil {
			t.Fatal(err)
		}
	}
	s := r.restore(t)
	if s.Bundle != blocked.Bundle || len(s.Issues) != 0 {
		t.Fatal(s)
	}
	r.targetFixture().check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
	t.Logf("snapshot_manifest=%d missing=%s damaged=%s restored_verified=2 automatic_network_fetches=0 old_READY_frozen=1", len(r.manifest.Artifacts), missing.ID, damaged.ID)
}

func TestReplayRestoreRejectsOtherTargetsAndCorruptDump(t *testing.T) {
	r := newRecoveryFixture(t)
	ctx := t.Context()
	cliJSON(t, recoveryCommand(ctx, r.sourceDSN, r.sourceConfig, "restore-replay", r.bundle, r.f.cfg.RuntimeDir), nil, "empty dedicated")
	wrong := recoveryConfig(t, "other-account", r.restored.Dir)
	cliJSON(t, recoveryCommand(ctx, r.targetDSN, wrong, "restore-replay", r.bundle, r.f.cfg.RuntimeDir), nil, evidence.ErrScope.Error())
	if _, err := r.origin.BackupReplay(ctx, r.f.a.b.AccountID, r.bundle); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(r.bundle, "database.dump"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteString("damaged"); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	cliJSON(t, r.cmd(ctx, "restore-replay", r.bundle, r.f.cfg.RuntimeDir), nil, evidence.ErrCorrupt.Error())
	if _, err = os.Lstat(filepath.Join(r.f.cfg.RuntimeDir, "RECOVERY_REQUIRED")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var untouched bool
	if err = r.target.QueryRow(ctx, "SELECT to_regclass('finagent_restore.control') IS NULL AND to_regclass('public.order_intents') IS NULL").Scan(&untouched); err != nil || !untouched {
		t.Fatal(untouched, err)
	}
	r.f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
}

func TestReplayRestoreAmbiguousOrdersAndUnmappedTrades(t *testing.T) {
	r := newRecoveryFixture(t)
	ctx := t.Context()
	r.fill(t)
	// The fixture accepts the same client ID again after the first order has filled.
	order := broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: r.f.intent.ClientOrderID, Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "100", Quantity: "0.6"}
	again, err := r.f.venue.Client.Submit(ctx, order)
	if err != nil || again.ID != 2 {
		t.Fatal(again, err)
	}
	if _, err = r.f.venue.Client.Cancel(ctx, broker.OrderRef{Symbol: again.Symbol, OrderID: again.ID}); err != nil {
		t.Fatal(err)
	}
	order.ClientOrderID = "venue-only"
	third, err := r.f.venue.Client.Submit(ctx, order)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.f.venue.Client.Cancel(ctx, broker.OrderRef{Symbol: third.Symbol, OrderID: third.ID}); err != nil {
		t.Fatal(err)
	}
	r.restore(t)
	check := r.review(t, "RESTORE_INCOMPLETE").Check
	gaps := map[string]int{}
	for _, g := range check.RestoreGaps {
		gaps[g.Reason]++
		if g.Reason == "UNMAPPED_EXTERNAL_ORDER" && (g.OrderID != third.ID || g.ClientID != "venue-only") {
			t.Fatal(g)
		}
		if g.Reason == "UNMAPPED_TRADE" && (g.TradeID != 1 || g.OrderID != 1) {
			t.Fatal(g)
		}
	}
	if check.Result != "RESTORE_EVIDENCE_GAP" || len(check.RestoreGaps) != 4 || gaps["AMBIGUOUS_CLIENT_ORDER_ID"] != 2 || gaps["UNMAPPED_EXTERNAL_ORDER"] != 1 || gaps["UNMAPPED_TRADE"] != 1 {
		t.Fatal(check)
	}
	f := r.targetFixture()
	report := streamReport(t, f)
	if report.Recovery == nil || len(report.Startup.RestoreGaps) != 4 || f.rows(t) != (senderRows{"SUBMISSION_UNKNOWN", 1, 1, 0, 0, "60.06"}) {
		t.Fatal(report, f.rows(t))
	}
	if fills := filledReport(t, f, 0); fills.Total != 0 {
		t.Fatal(fills)
	}
	stats, err := r.f.exchange.Counts(ctx)
	if err != nil || stats.ExternalOrders != 3 || stats.SubmitReceipts != 3 || stats.CancelReceipts != 2 || stats.Fills != 1 {
		t.Fatal(stats, err)
	}
	t.Log("deliberate_fixture_orders_after_backup=3 duplicate_client_id_orders=2 unmapped_closed_cancel=1 unmapped_trade=1 recovery_writes_to_venue=0 restored_mappings=0 booked_fills=0 preserved_hold=60.06")
}

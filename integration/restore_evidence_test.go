//go:build integration

package integration

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type backupDuringSubmit struct {
	*countedVenue
	snapshot  func() error
	loseReply bool
}

func (v backupDuringSubmit) Submit(ctx context.Context, order broker.LimitOrder) (broker.ExternalOrder, error) {
	if v.snapshot != nil {
		if err := v.snapshot(); err != nil {
			return broker.ExternalOrder{}, err
		}
	}
	o, err := v.countedVenue.Submit(ctx, order)
	if err == nil && v.loseReply {
		return broker.ExternalOrder{}, broker.ErrOutcomeUnknown
	}
	return o, err
}

func TestReplayRestoreKnownAndInFlightIntents(t *testing.T) {
	for _, atBackup := range []string{"DISPATCHING", "SUBMISSION_UNKNOWN", "ACKNOWLEDGED"} {
		t.Run(atBackup, func(t *testing.T) {
			r := newRecoveryFixture(t)
			ctx := t.Context()
			r.bundle = filepath.Join(t.TempDir(), "while-dispatching")
			snapshot := func() error { _, err := r.origin.BackupReplay(ctx, r.f.a.b.AccountID, r.bundle); return err }
			v := backupDuringSubmit{countedVenue: r.f.venue, loseReply: atBackup == "SUBMISSION_UNKNOWN"}
			if atBackup == "DISPATCHING" {
				v.snapshot = snapshot
			}
			sender, err := store.OpenReplaySender(ctx, r.f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer sender.Close()
			it, err := sender.Wake(ctx, r.f.event)
			if v.loseReply {
				if !errors.Is(err, broker.ErrOutcomeUnknown) || it.State != "SUBMISSION_UNKNOWN" {
					t.Fatal(it, err)
				}
			} else if err != nil || it.State != "ACKNOWLEDGED" {
				t.Fatal(it, err)
			}
			sender.Close()
			if atBackup != "DISPATCHING" {
				if err = snapshot(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = r.f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", time.Now().UnixMilli()); err != nil {
				t.Fatal(err)
			}
			var state store.RestoreState
			cliJSON(t, r.cmd(ctx, "restore-replay", r.bundle, r.f.cfg.RuntimeDir), &state, "")
			expected := int64(0)
			if atBackup == "DISPATCHING" {
				expected = 1
			}
			if state.FrozenReady != 0 || state.FrozenDispatching != expected || !state.Required || state.Invalidated != 1 {
				t.Fatal(state)
			}
			first := r.review(t, "RESTORE_INCOMPLETE")
			f := r.targetFixture()
			fill := filledReport(t, f, 1)
			if first.Check.Result != "ACCOUNT_DIFFERENCE" || fill.Postings[1].Delta != "-19.8198" || fill.Recent[0].ReservedAmount != "60.06" {
				t.Fatal(first, fill)
			}
			f.clock.Store(time.Now().UnixMilli())
			observeInventory(t, &f)
			final := r.review(t, "")
			if final.Check.Result != "FILLS_RECONCILED" || f.rows(t).held != "40.04" {
				t.Fatal(final, f.rows(t))
			}
			stats, err := r.f.exchange.Counts(ctx)
			if err != nil || stats.SubmitReceipts != 1 || stats.ExternalOrders != 1 || stats.Fills != 1 || stats.CancelReceipts != 0 {
				t.Fatal(stats, err)
			}
			t.Logf("backed_up=%s partial_fill_BTC=0.2 fee_USDT=0.0198 verified_hold_USDT=40.04 venue_submits=1 restore_submits=0", atBackup)
		})
	}
}

func TestReplayRestoreExportedSnapshot(t *testing.T) {
	r := newRecoveryFixture(t)
	ctx, end := context.WithTimeout(t.Context(), 20*time.Second)
	defer end()
	// Stop pg_dump after exporting the MVCC snapshot but before it can read a table.
	latch, err := r.source.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer latch.Rollback(context.Background())
	if _, err = latch.Exec(ctx, "LOCK TABLE public.research_checkpoints IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	r.bundle = filepath.Join(t.TempDir(), "simultaneous-publication")
	cmd := recoveryCommand(ctx, r.sourceDSN, r.sourceConfig, "backup-replay", r.bundle)
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	waitStream(t, ctx, "pg_dump waiting on checkpoint table", func() bool {
		var waiting bool
		if err := r.source.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation='public.research_checkpoints'::regclass AND mode='AccessShareLock' AND NOT granted)").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting
	})
	_, _, fixture := setup(t)
	newer := fixture.Dataset
	newer.AsOf++
	added, err := r.origin.SaveDataset(ctx, newer)
	if err != nil {
		t.Fatal(err)
	}
	if err = latch.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	r.restore(t)
	if _, _, err = r.restored.Read(ctx, "dataset", added.ID); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal(added, err)
	}
	var count int64
	if err = r.target.QueryRow(ctx, "SELECT count(*) FROM public.artifacts").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
	for _, a := range r.manifest.Artifacts {
		if _, _, err := r.restored.Read(ctx, a.Kind, a.ID); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("exported_database_snapshot=true source_artifacts_after_publication=3 backup_manifest_and_restored_database_artifacts=2")
}

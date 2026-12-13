//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestReplayRetentionAndDailyBackup(t *testing.T) {
	ctx := t.Context()
	pool, dsn := recoveryDatabase(t)
	ar, accounts, fx := setupOn(t, pool)
	fixed, err := ar.Import(ctx, accounts, fx)
	if err != nil {
		t.Fatal(err)
	}
	config := recoveryConfig(t, accounts.AccountID, ar.Dir)
	root := t.TempDir()
	makeOld := func(id string) {
		at := time.Now().AddDate(0, 0, -31)
		if err := os.Chtimes(filepath.Join(ar.Dir, id+".json"), at, at); err != nil {
			t.Fatal(err)
		}
	}
	makeOld(fixed.Dataset)
	makeOld(fixed.News)
	add := func(volume string) string {
		fx.Dataset.Bars[0].Volume = volume
		m, err := ar.SaveDataset(ctx, fx.Dataset)
		if err != nil {
			t.Fatal(err)
		}
		return m.ID
	}
	live, old, fresh := add("173.25"), add("174.25"), add("175.25")
	makeOld(live)
	makeOld(old)
	if _, err = pool.Exec(ctx, `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,status)
        VALUES('live',$1,repeat('a',64),jsonb_build_object('bindings',jsonb_build_object('bars',jsonb_build_array(
        jsonb_build_object('dataset_id',$2::text)))),1,now(),now()+interval '1 hour','RUNNING')`, accounts.AccountID, live); err != nil {
		t.Fatal(err)
	}
	policy := store.RetentionPolicy{Development: []string{fixed.Dataset, fixed.News, old, live, fresh}, Protected: []string{fixed.Dataset, fixed.News}}
	preview, err := ar.RetainReplay(ctx, accounts.AccountID, policy, "")
	if err != nil || preview.Days != 30 || !slices.Equal(preview.Eligible, []string{old}) || len(preview.Archived) != 0 {
		t.Fatal(preview, err)
	}
	policy.Days = 32
	longer, err := ar.RetainReplay(ctx, accounts.AccountID, policy, "")
	if err != nil || len(longer.Eligible) != 0 {
		t.Fatal(longer, err)
	}
	policy.Days = 30
	if _, err := ar.RetainReplay(ctx, accounts.AccountID, policy, root); err == nil {
		t.Fatal("existing destination accepted")
	}
	// Run exactly the script invoked by the timer against this dedicated DB.
	backup := exec.CommandContext(ctx, "sh", "scripts/daily-backup.sh")
	backup.Dir = ".."
	backup.Env = []string{"PATH=" + os.Getenv("PATH"), "FIN_DATABASE_URL=" + dsn, "FIN_REPLAY_CONFIG=" + config, "FIN_BACKUP_DIR=" + filepath.Join(root, "daily"), "GORACE=atexit_sleep_ms=0"}
	var daily store.BackupManifest
	cliJSON(t, backup, &daily, "")
	if daily.Account != accounts.AccountID || len(daily.Artifacts) != 5 || len(daily.DumpSHA256) != 64 {
		t.Fatal(daily)
	}
	file := filepath.Join(root, "policy.json")
	raw, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(root, "archive")
	var report store.RetentionReport
	cliJSON(t, recoveryCommand(ctx, dsn, config, "retain-replay", file, "--apply", dest), &report, "")
	if !slices.Equal(report.Archived, []string{old}) || report.Backup != dest {
		t.Fatal(report)
	}
	archived, err := os.ReadFile(filepath.Join(dest, "snapshots", old+".json"))
	if err != nil || evidence.Hash(archived) != old {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(ar.Dir, old+".json")); !os.IsNotExist(err) {
		t.Fatal("expired file", err)
	}
	for _, id := range []string{live, fresh, fixed.Dataset} {
		if _, _, err = ar.Read(ctx, "dataset", id); err != nil {
			t.Fatal(id, err)
		}
	}
	if _, err = ar.ReadNewsSnapshot(ctx, fixed.News); err != nil {
		t.Fatal(err)
	}
	var ids string
	if err = pool.QueryRow(ctx, "SELECT string_agg(id,',') FROM artifacts").Scan(&ids); err != nil || strings.Contains(ids, old) {
		t.Fatal(ids, err)
	}
	t.Log("daily bundle=5 snapshots, archived=1, live=1, fresh=1, pinned=2")
}

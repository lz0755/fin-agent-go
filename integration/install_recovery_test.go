//go:build integration && install_drill

package integration

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/migrations"
)

type installedMigration struct {
	Name    string
	Digest  string
	Applied time.Time
}

func installedMigrations(t *testing.T, db *pgxpool.Pool) []installedMigration {
	t.Helper()
	rows, err := db.Query(t.Context(), "SELECT name,sha256,applied_at FROM schema_migrations ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	history, err := pgx.CollectRows(rows, pgx.RowToStructByPos[installedMigration])
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range history {
		raw, err := migrations.Files.ReadFile(m.Name)
		if err != nil || evidence.Hash(raw) != m.Digest || m.Applied.IsZero() {
			t.Fatalf("migration %s differs from the shipped SQL: %v", m.Name, err)
		}
	}
	return history
}

func installedCLI(t *testing.T, bin, dsn, name string, out any, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), filepath.Join(bin, name), args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "FIN_DATABASE_URL=" + dsn}
	cliJSON(t, cmd, out, "")
}

func interruptedPayload(t *testing.T, db *pgxpool.Pool, id string) []byte {
	t.Helper()
	raw, ok, err := (research.Checkpoints{Pool: db}).Get(t.Context(), id)
	if err != nil || !ok || len(raw) == 0 {
		t.Fatalf("missing interrupted checkpoint: %v", err)
	}
	return raw
}

func drillFile(t *testing.T, dir, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func requireEmptyInstallDB(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	var tables int
	if err := db.QueryRow(t.Context(), "SELECT count(*) FROM pg_tables WHERE schemaname='public'").Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("expected empty database: tables=%d err=%v", tables, err)
	}
}

func requireNoTradeAuthority(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	var grants, intents, holds int
	if err := db.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM approvals),
		(SELECT count(*) FROM order_intents),(SELECT count(*) FROM reservations)`).Scan(&grants, &intents, &holds); err != nil || grants != 0 || intents != 0 || holds != 0 {
		t.Fatalf("approvals=%d intents=%d reservations=%d err=%v", grants, intents, holds, err)
	}
}

// The historical executable creates its own schema and writes the original account,
// artifacts and Eino checkpoint. Only the current install runs after that point.
func TestInstalledUpgradeAndSameVersionRestore(t *testing.T) {
	old := os.Getenv("FIN_DRILL_PREVIOUS_BIN")
	if !filepath.IsAbs(old) {
		t.Fatal("historical installation required via make test-install-recovery")
	}
	const current = "../bin"
	const account = "install-drill"
	source, sourceDSN := recoveryDatabase(t)
	requireEmptyInstallDB(t, source)
	origin := store.Archive{Pool: source, Dir: t.TempDir(), Mode: config.Replay}
	sourceCfg := recoveryConfig(t, account, origin.Dir)

	installedCLI(t, old, sourceDSN, "fin-agent", nil, "-config", sourceCfg, "migrate")
	before := installedMigrations(t, source)
	if len(before) != 24 || before[23].Name != "024_dual_research.sql" {
		t.Fatalf("unexpected historical schema: %v", before)
	}
	var ids store.ImportResult
	installedCLI(t, old, sourceDSN, "fin-agent", &ids, "-config", sourceCfg, "import-fixture",
		filepath.Join(old, "..", "evals", "fixtures", "replay-v1.json"))
	var original store.AccountState
	installedCLI(t, old, sourceDSN, "fin-agent", &original, "-config", sourceCfg, "account")
	if original.Account != account || original.Epoch < 1 || original.Baseline == nil || original.Baseline.NAV != "35000" || original.Valuation.NAV != "35000" {
		t.Fatal(original)
	}
	var interrupted research.ProbeResult
	installedCLI(t, old, sourceDSN, "capability", &interrupted, "start")
	if interrupted.Status != "INTERRUPTED" || interrupted.Interrupt == "" || interrupted.Checkpoint == "" {
		t.Fatal(interrupted)
	}
	payload := interruptedPayload(t, source, interrupted.Checkpoint)
	refs := []store.BackupArtifact{{ID: ids.Dataset, Kind: "dataset"}, {ID: ids.News, Kind: "news"}}
	saved := make(map[string][]byte)
	for _, ref := range refs {
		meta, raw, err := origin.Read(t.Context(), ref.Kind, ref.ID)
		if err != nil || meta.SHA256 != ref.ID || evidence.Hash(raw) != ref.ID {
			t.Fatal(ref, err)
		}
		saved[ref.ID] = raw
	}

	cmd := func(args ...string) *exec.Cmd { return recoveryCommand(t.Context(), sourceDSN, sourceCfg, args...) }
	cliJSON(t, cmd("migrate"), nil, "")
	after := installedMigrations(t, source)
	if len(after) != 25 || !slices.Equal(after[:24], before) || after[24].Name != "025_research_approval.sql" {
		t.Fatalf("unexpected upgrade: before=%v after=%v", before, after)
	}
	cliJSON(t, cmd("migrate"), nil, "")
	if !slices.Equal(installedMigrations(t, source), after) {
		t.Fatal("repeated migration changed history")
	}

	bundle := filepath.Join(t.TempDir(), "backup")
	var manifest store.BackupManifest
	cliJSON(t, cmd("backup-replay", bundle), &manifest, "")
	if manifest.Account != account || manifest.Epoch != original.Epoch || len(manifest.Artifacts) != len(refs) ||
		manifest.DumpSHA256 != evidence.Hash(drillFile(t, bundle, "database.dump")) {
		t.Fatal(manifest)
	}
	for _, ref := range refs {
		if !slices.Contains(manifest.Artifacts, ref) || !bytes.Equal(saved[ref.ID], drillFile(t, filepath.Join(bundle, "snapshots"), ref.ID+".json")) {
			t.Fatal("missing or changed backup snapshot", ref)
		}
	}
	// Move the test-owned source files out of reach before restoring in another process.
	if err := os.Rename(origin.Dir, filepath.Join(t.TempDir(), "offline-source")); err != nil {
		t.Fatal(err)
	}
	target, targetDSN := recoveryDatabase(t)
	requireEmptyInstallDB(t, target)
	restored := store.Archive{Pool: target, Dir: t.TempDir(), Mode: config.Replay}
	targetCfg, runtimeDir := recoveryConfig(t, account, restored.Dir), t.TempDir()
	var state store.RestoreState
	cliJSON(t, recoveryCommand(t.Context(), targetDSN, targetCfg, "restore-replay", bundle, runtimeDir), &state, "")
	var status store.RestoreState
	cliJSON(t, recoveryCommand(t.Context(), targetDSN, targetCfg, "recovery-status", runtimeDir), &status, "")
	if !reflect.DeepEqual(state, status) || !status.Required || !status.DatabaseFenced || status.Marker != "MATCHED" ||
		status.Phase != "ISOLATED" || status.Bundle != evidence.Hash(drillFile(t, bundle, "manifest.json")) ||
		status.Epoch != original.Epoch || status.Account != account || len(status.Issues) != 0 ||
		string(drillFile(t, runtimeDir, "RECOVERY_REQUIRED")) != status.Bundle+"\n" {
		t.Fatalf("restore=%+v status=%+v", state, status)
	}
	if !slices.Equal(installedMigrations(t, target), after) {
		t.Fatal("restored migration history changed")
	}
	for _, ref := range refs {
		meta, raw, err := restored.Read(t.Context(), ref.Kind, ref.ID)
		if err != nil || meta.SHA256 != ref.ID || !bytes.Equal(raw, saved[ref.ID]) {
			t.Fatal("restored snapshot differs", ref, err)
		}
	}
	var onSource, onTarget store.AccountState
	cliJSON(t, cmd("account"), &onSource, "")
	cliJSON(t, recoveryCommand(t.Context(), targetDSN, targetCfg, "account"), &onTarget, "")
	if !reflect.DeepEqual(original, onSource) {
		t.Fatalf("source account changed during upgrade: original=%+v current=%+v", original, onSource)
	}
	// Sealing the restored ledger advances its risk-view version once, even with no orders.
	wantTarget := original
	wantTarget.Version++
	if !reflect.DeepEqual(wantTarget, onTarget) {
		t.Fatalf("restored account: want=%+v got=%+v", wantTarget, onTarget)
	}
	var retry store.AccountState
	cliJSON(t, recoveryCommand(t.Context(), targetDSN, targetCfg, "restore-replay", bundle, runtimeDir), nil, "")
	cliJSON(t, recoveryCommand(t.Context(), targetDSN, targetCfg, "account"), &retry, "")
	if !reflect.DeepEqual(onTarget, retry) {
		t.Fatal("repeating restore changed the account", retry)
	}
	if !bytes.Equal(payload, interruptedPayload(t, target, interrupted.Checkpoint)) {
		t.Fatal("restored checkpoint differs from original bytes")
	}
	var resumed research.ProbeResult
	installedCLI(t, current, sourceDSN, "capability", &resumed, "resume", interrupted.Checkpoint, interrupted.Interrupt)
	if resumed.Status != "RESUMED" || resumed.Checkpoint != interrupted.Checkpoint || resumed.Report != "fixture-quote-1|counter:BTCUSDT" {
		t.Fatal(resumed)
	}
	requireNoTradeAuthority(t, source)
	requireNoTradeAuthority(t, target)
	receipt, err := json.Marshal(map[string]any{
		"previous_migrations": len(before), "current_migrations": len(after), "added_migration": after[24],
		"epoch": original.Epoch, "source_portfolio_version": onSource.Version, "restored_portfolio_version": onTarget.Version,
		"retry_portfolio_version": retry.Version, "nav_usdt": onTarget.Valuation.NAV, "snapshots": refs, "bundle_sha256": status.Bundle,
		"dump_sha256": manifest.DumpSHA256, "checkpoint_sha256": evidence.Hash(payload), "source_resume": resumed.Status,
		"restored_phase": status.Phase, "deployment_marker": status.Marker, "database_fenced": status.DatabaseFenced,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("install_recovery=%s", receipt)
}

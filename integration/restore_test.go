//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

// The dump and restore use distinct application databases, both separate from the durable venue.
func recoveryDatabase(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	admin, err := store.Open(t.Context(), os.Getenv("FIN_TEST_DATABASE_URL"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := "restore_" + strings.ToLower(rand.Text())
	if _, err = admin.Exec(t.Context(), "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	db := admin.Config().ConnConfig
	u := url.URL{Scheme: "postgresql", Path: "/" + name, User: url.User(db.User)}
	q := url.Values{"host": {db.Host}, "sslmode": {"disable"}}
	u.RawQuery = q.Encode()
	p, err := store.Open(t.Context(), u.String(), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p, u.String()
}

type recoveryFixture struct {
	source, target                                           *pgxpool.Pool
	sourceDSN, targetDSN, sourceConfig, targetConfig, bundle string
	origin, restored                                         store.Archive
	f                                                        senderFixture
	pending                                                  capacitySelection
	manifest                                                 store.BackupManifest
}

func recoveryConfig(t *testing.T, account, snapDir string) string {
	t.Helper()
	cfg := filepath.Join(t.TempDir(), "replay.json")
	raw, err := json.Marshal(config.Config{Mode: config.Replay, AccountID: account, OwnerID: "operator-1", Listen: "127.0.0.1:8080", SnapshotDir: snapDir})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(cfg, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func recoveryCommand(ctx context.Context, dsn, cfg string, args ...string) *exec.Cmd {
	c := exec.CommandContext(ctx, "../bin/fin-agent", append([]string{"-config", cfg}, args...)...)
	c.Env = []string{"PATH=" + os.Getenv("PATH"), "FIN_DATABASE_URL=" + dsn}
	return c
}
func cliJSON(t *testing.T, cmd *exec.Cmd, out any, wantErr string) {
	t.Helper()
	var b, diag bytes.Buffer
	cmd.Stdout, cmd.Stderr = &b, &diag
	err := cmd.Run()
	if wantErr == "" && err != nil || wantErr != "" && (err == nil || !strings.Contains(diag.String(), wantErr)) {
		t.Fatalf("command %v, err=%v stdout=%s stderr=%s", cmd.Args, err, &b, &diag)
	}
	if out != nil && json.Unmarshal(b.Bytes(), out) != nil {
		t.Fatal("invalid JSON:", b.String(), diag.String())
	}
}

func newRecoveryFixture(t *testing.T) recoveryFixture {
	t.Helper()
	var r recoveryFixture
	r.source, r.sourceDSN = recoveryDatabase(t)
	r.target, r.targetDSN = recoveryDatabase(t)
	origin, accounts, fixture := setupOn(t, r.source)
	accounts.AccountID = "backup-" + rand.Text()
	at := time.Now().UnixMilli() - 50
	a := seedCapacity(t, accounts, fixture.Account, []ledger.Balance{{Asset: "USDT", Free: "60.06", Locked: "0"}, {Asset: "ETH", Free: "9.3994", Locked: "0"}}, at)
	r.f = senderForAccount(t, a, "BUY", "0.6", fakebroker.Script{})
	r.pending = a.create(t, "pending-at-backup", atPar("BUY", "0.1"))
	if _, err := origin.SaveDataset(t.Context(), fixture.Dataset); err != nil {
		t.Fatal(err)
	}
	if _, err := origin.SaveNews(t.Context(), evidence.News{Schema: "news/v1", Source: "tavily", Class: "fixture", Venue: config.Replay.Venue(), FirstSeen: fixture.AsOf, FetchedAt: fixture.AsOf, Raw: fixture.NewsResponse}); err != nil {
		t.Fatal(err)
	}
	r.origin, r.restored = origin, store.Archive{Pool: r.target, Dir: t.TempDir(), Mode: config.Replay}
	r.sourceConfig = recoveryConfig(t, accounts.AccountID, r.origin.Dir)
	r.targetConfig = recoveryConfig(t, accounts.AccountID, r.restored.Dir)
	r.bundle = filepath.Join(t.TempDir(), "before-submit")
	cliJSON(t, recoveryCommand(t.Context(), r.sourceDSN, r.sourceConfig, "backup-replay", r.bundle), &r.manifest, "")
	if len(r.manifest.Artifacts) != 2 || r.manifest.Account != accounts.AccountID || r.manifest.Epoch != a.b.Epoch {
		t.Fatal(r.manifest)
	}
	return r
}

func (r recoveryFixture) cmd(ctx context.Context, args ...string) *exec.Cmd {
	return recoveryCommand(ctx, r.targetDSN, r.targetConfig, args...)
}
func (r recoveryFixture) targetFixture() senderFixture {
	f := r.f
	f.a.accounts.Pool = r.target
	f.a.book.Pool = r.target
	f.cfg.Accounts.Pool = r.target
	return f
}
func (r recoveryFixture) restore(t *testing.T) store.RestoreState {
	t.Helper()
	var state store.RestoreState
	cliJSON(t, r.cmd(t.Context(), "restore-replay", r.bundle, r.f.cfg.RuntimeDir), &state, "")
	if !state.Required || state.Phase != "ISOLATED" || state.FrozenReady != 1 || state.Invalidated != 1 || state.FrozenDispatching != 0 {
		t.Fatal(state)
	}
	return state
}
func (r recoveryFixture) review(t *testing.T, want string) store.RestoreReview {
	t.Helper()
	var rev store.RestoreReview
	cliJSON(t, r.cmd(t.Context(), "review-restored-replay", r.f.socket, r.f.cfg.RuntimeDir), &rev, want)
	if !rev.Required {
		t.Fatal(rev)
	}
	return rev
}
func (r recoveryFixture) fill(t *testing.T) {
	t.Helper()
	s := r.f.open(t)
	fillSubmit(t, r.f, s)
	s.Close()
	if _, err := r.f.exchange.FillAt(t.Context(), broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "99", "0.0594", "USDT", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
}

func TestReplayRestoreA25AcrossProcesses(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 40*time.Second)
	defer stop()
	r := newRecoveryFixture(t)
	r.fill(t)
	rt := r.f.cfg.RuntimeDir
	// Keep a real owner alive while the operator attempts a restore to another database.
	worker := recoveryCommand(ctx, r.sourceDSN, r.sourceConfig, "reconcile-replay", r.f.socket, rt)
	var diag bytes.Buffer
	worker.Stderr = &diag
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if worker.ProcessState == nil {
			_ = worker.Process.Kill()
			_ = worker.Wait()
		}
	})
	waitStream(t, ctx, "real owner connected", func() bool { return streamReport(t, r.f).Stream != nil })
	cliJSON(t, r.cmd(ctx, "restore-replay", r.bundle, rt), nil, "SENDER_ALREADY_ACTIVE")
	if _, err := os.Lstat(filepath.Join(rt, "RECOVERY_REQUIRED")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := worker.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := worker.Wait(); err != nil {
		t.Fatal(err, diag.String())
	}

	state := r.restore(t)
	var originalStatus store.RestoreState
	cliJSON(t, recoveryCommand(ctx, r.sourceDSN, r.sourceConfig, "recovery-status", rt), &originalStatus, "")
	if originalStatus.Phase != "MARKER_ONLY" || !originalStatus.Required || originalStatus.DatabaseFenced {
		t.Fatal(originalStatus)
	}
	if marker, err := os.ReadFile(filepath.Join(rt, "RECOVERY_REQUIRED")); err != nil || string(marker) != state.Bundle+"\n" {
		t.Fatal(string(marker), err)
	}
	for _, item := range r.manifest.Artifacts {
		_, original, err := r.origin.Read(ctx, item.Kind, item.ID)
		if err != nil {
			t.Fatal(err)
		}
		_, restored, err := r.restored.Read(ctx, item.Kind, item.ID)
		if err != nil || !bytes.Equal(original, restored) {
			t.Fatal(item, err)
		}
	}
	fixed := r.targetFixture()
	fixed.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 0, 0, "60.06"}, 1, 1, 1, 0)
	if h, err := fixed.a.book.Current(ctx, fixed.a.b, r.pending.v.Payload.ProposalID); err != nil || h.State != "INVALIDATED_BY_RESTORE" || h.Version != r.pending.v {
		t.Fatal(h, err)
	}
	if _, err := r.pending.confirm(ctx, fixed.a.book); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if _, err := fixed.a.book.ReviseAmount(ctx, fixed.a.b, r.pending.v.Reference(), "12", fixed.a.rules); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if _, err := fixed.a.book.Create(ctx, fixed.a.b, "post-restore", atPar("BUY", "0.1"), fixed.a.rules); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	if _, err := fixed.a.book.RequestReplayCancel(ctx, fixed.a.b, fixed.intent.ID, "later"); !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(err)
	}
	for _, dir := range []string{rt, t.TempDir()} {
		cfg := fixed.cfg
		cfg.RuntimeDir = dir
		if sender, err := store.OpenReplaySender(ctx, cfg, fixed.venue); sender != nil || !errors.Is(err, store.ErrRecoveryRequired) {
			t.Fatal(sender, err)
		}
		cliJSON(t, r.cmd(ctx, "reconcile-replay", r.f.socket, dir, "--process-cancels"), nil, "RECOVERY_REQUIRED")
		cliJSON(t, r.cmd(ctx, "run-replay-sender", r.f.socket, dir), nil, "RECOVERY_REQUIRED")
	}

	review := r.review(t, "RESTORE_INCOMPLETE")
	if review.Check.Result != "ACCOUNT_DIFFERENCE" || len(review.Check.RestoreGaps) != 0 {
		t.Fatal(review)
	}
	fills := filledReport(t, fixed, 1)
	if fills.Postings[0].Delta != "0.6" || fills.Postings[1].Delta != "-59.4594" || fills.Recent[0].ReservedAmount != "60.06" {
		t.Fatal(fills)
	}
	fixed.clock.Store(time.Now().UnixMilli())
	observeInventory(t, &fixed)
	review = r.review(t, "")
	if review.Check.Result != "FILLS_RECONCILED" {
		t.Fatal(review)
	}
	if again := r.restore(t); again.Bundle != state.Bundle {
		t.Fatal(again)
	}
	if again := r.review(t, ""); again.Check.Result != review.Check.Result {
		t.Fatal(again)
	}
	fixed.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 0, 1, "0"}, 1, 1, 1, 0)
	if report := streamReport(t, fixed); report.Recovery == nil || report.Recovery.Bundle != state.Bundle || report.Startup.Result != "FILLS_RECONCILED" {
		t.Fatal(report)
	}
	var invalid, freeze, ack, refunds int64
	if err := r.target.QueryRow(ctx, `SELECT (SELECT count(*) FROM audit_events WHERE action='RESTORE_INVALIDATED'),
        (SELECT count(*) FROM replay_dispatch_events WHERE reason='RESTORED_FROM_BACKUP'),
        (SELECT count(*) FROM replay_dispatch_events WHERE reason='RESTORE_INVENTORY_CONFIRMED'),
        (SELECT count(*) FROM replay_drawdown_aborts)`).Scan(&invalid, &freeze, &ack, &refunds); err != nil || invalid != 1 || freeze != 1 || ack != 1 || refunds != 0 {
		t.Fatal(invalid, freeze, ack, refunds, err)
	}
	stats, err := r.f.exchange.Counts(ctx)
	if err != nil || stats.CancelReceipts != 0 || stats.Fills != 1 {
		t.Fatal(stats, err)
	}
	// Even losing the external marker does not re-enable a restored database.
	if err = os.Rename(filepath.Join(rt, "RECOVERY_REQUIRED"), filepath.Join(rt, "lost-marker")); err != nil {
		t.Fatal(err)
	}
	if w, err := store.OpenReplaySender(ctx, fixed.cfg, fixed.venue); w != nil || !errors.Is(err, store.ErrRecoveryRequired) {
		t.Fatal(w, err)
	}
	cliJSON(t, r.cmd(ctx, "review-restored-replay", r.f.socket, rt), nil, "RECOVERY_REQUIRED")
	var lost store.RestoreState
	cliJSON(t, r.cmd(ctx, "recovery-status", rt), &lost, "")
	if !lost.Required || !lost.DatabaseFenced || lost.Marker != "MISSING" {
		t.Fatal(lost)
	}
	t.Log("actual_pg_dump_and_restore=true snapshots=2 stopped_owner_checked=true restored_READY=1 invalidated_pending=1 pre_review_hold=60.06 external_fills=1 recovered_BTC=0.6 recovered_fee_USDT=0.0594 net_USDT=-59.4594 final_hold=0 original_submits=1 restored_submits=0 venue_receipts=1 external_orders=1 cancel_receipts=0 fences_after_review=2")
}

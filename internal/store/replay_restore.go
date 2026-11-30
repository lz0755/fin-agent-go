package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const restoreFence = "SELECT to_regclass('finagent_restore.control') IS NOT NULL"
const markerName = "RECOVERY_REQUIRED"

var ErrRestoreTarget = errors.New("restore requires an empty dedicated PostgreSQL database")
var ErrRestoreIncomplete = errors.New("RESTORE_INCOMPLETE")

type SnapshotIssue struct {
	BackupArtifact
	Problem string `json:"problem"`
}
type RestoreState struct {
	Bundle            string `json:"bundle_sha256"`
	Account           string `json:"account_id"`
	Epoch             int64  `json:"account_epoch"`
	BackupAt          int64  `json:"backup_at"`
	Phase             string `json:"phase"`
	Required          bool   `json:"recovery_required"`
	DatabaseFenced    bool   `json:"database_fenced"`
	Marker            string `json:"deployment_marker,omitempty"`
	snapshotDir       string
	Invalidated       int64           `json:"invalidated_proposals"`
	FrozenReady       int64           `json:"frozen_ready"`
	FrozenDispatching int64           `json:"frozen_dispatching"`
	Issues            []SnapshotIssue `json:"snapshot_issues"`
}

func requireOrdinaryDatabase(ctx context.Context, db rowReader) error {
	var frozen bool
	if err := db.QueryRow(ctx, restoreFence).Scan(&frozen); err != nil {
		return err
	}
	if frozen {
		return ErrRecoveryRequired
	}
	return nil
}

// A separate database guard exists before any application objects are imported. Its schema is excluded from backups.
func readRestoreState(ctx context.Context, db rowReader) (RestoreState, error) {
	var s RestoreState
	var raw []byte
	err := db.QueryRow(ctx, `SELECT bundle,account_id,epoch,backup_at,phase,invalidated,frozen_ready,frozen_dispatching,snapshot_issues,snapshot_dir
        FROM finagent_restore.control WHERE singleton`).Scan(&s.Bundle, &s.Account, &s.Epoch, &s.BackupAt, &s.Phase, &s.Invalidated, &s.FrozenReady, &s.FrozenDispatching, &raw, &s.snapshotDir)
	if err == nil {
		s.Required = true
		s.DatabaseFenced = true
		err = json.Unmarshal(raw, &s.Issues)
	}
	return s, err
}

func (a Accounts) RestoreStatus(ctx context.Context) (*RestoreState, error) {
	if a.Mode != config.Replay {
		return nil, evidence.ErrScope
	}
	err := requireOrdinaryDatabase(ctx, a.Pool)
	if !errors.Is(err, ErrRecoveryRequired) {
		return nil, err
	}
	state, err := readRestoreState(ctx, a.Pool)
	if err != nil {
		return nil, err
	}
	if state.Account != a.AccountID {
		return nil, evidence.ErrScope
	}
	return &state, nil
}

// Deployment status reads both stores, including the interval before the DB import starts.
func (a Accounts) RecoveryStatus(ctx context.Context, dir string) (RestoreState, error) {
	var r RestoreState
	st, err := a.RestoreStatus(ctx)
	if err != nil {
		return r, err
	}
	if st != nil {
		r = *st
	} else {
		r.Phase = "NORMAL"
		r.Account = a.AccountID
	}
	if !filepath.IsAbs(dir) {
		return r, evidence.ErrInvalid
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return r, err
	}
	defer root.Close()
	_, err = root.Lstat(markerName)
	if errors.Is(err, os.ErrNotExist) {
		r.Marker = "MISSING"
		return r, nil
	}
	if err != nil {
		return r, err
	}
	r.Required = true
	if st == nil {
		r.Phase = "MARKER_ONLY"
		r.Marker = "PRESENT"
	} else if requireMarker(dir, r.Bundle) != nil {
		r.Marker = "MISMATCH"
	} else {
		r.Marker = "MATCHED"
	}
	return r, nil
}

func lockRuntime(dir string) (*os.File, error) {
	if !filepath.IsAbs(dir) {
		return nil, evidence.ErrInvalid
	}
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil && !st.IsDir() {
		err = evidence.ErrInvalid
	}
	if err == nil {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	}
	if err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrSenderOwned
		}
		return nil, err
	}
	return f, nil
}

func requireMarker(dir, bundle string) error {
	b, err := readRegularFile(dir, markerName, 65)
	if err != nil || string(b) != bundle+"\n" {
		return ErrRecoveryRequired
	}
	return nil
}

func writeMarker(dir, bundle string) error {
	path := filepath.Join(dir, markerName)
	if _, err := os.Lstat(path); err == nil {
		if err = requireMarker(dir, bundle); err != nil {
			return err
		}
		return syncDir(dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.CreateTemp(dir, ".restore-marker-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(bundle + "\n"); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Link(f.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}

func openRegular(root *os.Root, name string) (*os.File, error) {
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, evidence.ErrCorrupt
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	actual, err := f.Stat()
	if err != nil || !os.SameFile(st, actual) {
		_ = f.Close()
		return nil, evidence.ErrCorrupt
	}
	return f, nil
}

func readRegularFile(dir, name string, limit int64) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := openRegular(root, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(b)) > limit {
		err = evidence.ErrCorrupt
	}
	return b, err
}

func prepareRestore(ctx context.Context, db *pgx.Conn, m BackupManifest, bundle, dir, snapshotDir string) error {
	var fenced, empty, public bool
	err := db.QueryRow(ctx, `SELECT to_regclass('finagent_restore.control') IS NOT NULL,current_schema()='public',
        current_database() NOT IN ('postgres','template0','template1')
        AND NOT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname NOT IN ('public','information_schema') AND nspname !~ '^pg_')
        AND NOT EXISTS(SELECT 1 FROM pg_class WHERE relnamespace='public'::regnamespace)
        AND NOT EXISTS(SELECT 1 FROM pg_type WHERE typnamespace='public'::regnamespace)
        AND NOT EXISTS(SELECT 1 FROM pg_proc WHERE pronamespace='public'::regnamespace)`).Scan(&fenced, &public, &empty)
	if err != nil {
		return err
	}
	if !public {
		return ErrRestoreTarget
	}
	if fenced {
		state, err := readRestoreState(ctx, db)
		if err != nil {
			return err
		}
		if state.Bundle != bundle || state.Account != m.Account || state.Epoch != m.Epoch || state.snapshotDir != snapshotDir {
			return evidence.ErrConflict
		}
		return requireMarker(dir, bundle)
	}
	if !empty {
		return ErrRestoreTarget
	}
	if err = writeMarker(dir, bundle); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `CREATE SCHEMA finagent_restore;
            CREATE TABLE finagent_restore.control (
                singleton boolean PRIMARY KEY CHECK(singleton),bundle text NOT NULL,account_id text NOT NULL,epoch bigint NOT NULL,
                backup_at bigint NOT NULL,snapshot_dir text NOT NULL,phase text NOT NULL CHECK(phase IN ('IMPORTING','AWAITING_SNAPSHOTS','ISOLATED')),
                invalidated bigint NOT NULL DEFAULT 0,frozen_ready bigint NOT NULL DEFAULT 0,frozen_dispatching bigint NOT NULL DEFAULT 0,
                snapshot_issues jsonb NOT NULL DEFAULT '[]'::jsonb)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO finagent_restore.control(singleton,bundle,account_id,epoch,backup_at,snapshot_dir,phase)
            VALUES(true,$1,$2,$3,$4,$5,'IMPORTING')`, bundle, m.Account, m.Epoch, m.At, snapshotDir)
		return err
	})
}

func sealRestoredIntents(ctx context.Context, tx pgx.Tx, m BackupManifest) error {
	epoch, err := backupScope(ctx, tx, m.Account)
	if err != nil {
		return err
	}
	if epoch != m.Epoch {
		return evidence.ErrScope
	}
	items, err := backupArtifacts(ctx, tx)
	if err != nil {
		return err
	}
	if !slices.Equal(items, m.Artifacts) {
		return evidence.ErrCorrupt
	}
	// A retry after the import or the freeze cannot invalidate twice or release a reservation.
	var phase string
	if err = tx.QueryRow(ctx, "SELECT phase FROM finagent_restore.control WHERE singleton FOR UPDATE").Scan(&phase); err != nil || phase != "IMPORTING" {
		return err
	}
	at := time.Now().UnixMilli()
	invalidated, err := tx.Exec(ctx, `WITH old AS (
        UPDATE proposal_heads SET state='INVALIDATED_BY_RESTORE' WHERE state='PENDING_APPROVAL'
        RETURNING proposal_id,current_version,owner_id)
        INSERT INTO audit_events(proposal_id,version,action,actor,recorded_at)
        SELECT proposal_id,current_version,'RESTORE_INVALIDATED',owner_id,$1 FROM old`, at)
	if err != nil {
		return err
	}
	var ready, dispatching int64
	err = tx.QueryRow(ctx, `WITH old AS MATERIALIZED (
        SELECT i.intent_id,i.state,e.portfolio_version,a.approved_at FROM order_intents i JOIN approvals a USING(approval_id)
        JOIN proposal_heads h USING(proposal_id) JOIN account_epochs e USING(epoch)
        WHERE i.state IN ('READY','DISPATCHING') FOR UPDATE OF i
    ), frozen AS (
        UPDATE order_intents i SET state='SUBMISSION_UNKNOWN' FROM old WHERE i.intent_id=old.intent_id
        RETURNING i.intent_id,old.state,old.portfolio_version,old.approved_at
    ), events AS (
        INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version)
        SELECT intent_id,state,'SUBMISSION_UNKNOWN','RESTORED_FROM_BACKUP',greatest($1,approved_at),portfolio_version FROM frozen
        RETURNING from_state)
        SELECT count(*) FILTER(WHERE from_state='READY'),count(*) FILTER(WHERE from_state='DISPATCHING') FROM events`, at).Scan(&ready, &dispatching)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1"); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE finagent_restore.control SET phase='AWAITING_SNAPSHOTS',invalidated=$1,frozen_ready=$2,frozen_dispatching=$3 WHERE singleton`, invalidated.RowsAffected(), ready, dispatching)
	return err
}

func (a Archive) restoreFiles(ctx context.Context, root *os.Root, items []BackupArtifact) ([]SnapshotIssue, error) {
	issues := []SnapshotIssue{}
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return issues, err
		}
		name := filepath.Join("snapshots", item.ID+".json")
		f, err := openRegular(root, name)
		var b []byte
		if err == nil {
			b, err = io.ReadAll(io.LimitReader(f, evidence.MaxBytes+1))
			err = errors.Join(err, f.Close())
			if err == nil && (len(b) > evidence.MaxBytes || evidence.Hash(b) != item.ID) {
				err = evidence.ErrCorrupt
			}
		}
		if err != nil {
			issue := "SNAPSHOT_CORRUPT"
			if errors.Is(err, os.ErrNotExist) {
				issue = "SNAPSHOT_MISSING"
			} else if !errors.Is(err, evidence.ErrCorrupt) {
				return issues, err
			}
			issues = append(issues, SnapshotIssue{item, issue})
			continue
		}
		if err = a.publish(b, item.ID); err != nil {
			if errors.Is(err, evidence.ErrCorrupt) {
				issues = append(issues, SnapshotIssue{item, "SNAPSHOT_DESTINATION_CORRUPT"})
				continue
			}
			return issues, fmt.Errorf("publish %s %s: %w", item.Kind, item.ID, err)
		}
		if _, _, err = a.Read(ctx, item.Kind, item.ID); err != nil {
			return issues, fmt.Errorf("verify %s %s: %w", item.Kind, item.ID, err)
		}
	}
	return issues, nil
}

// Keep exactly the bytes that passed SHA-256 verification, even if the backup medium changes before import.
func verifiedDump(root *os.Root, want string) (*os.File, error) {
	src, err := openRegular(root, "database.dump")
	if err != nil {
		return nil, err
	}
	defer src.Close()
	tmp, err := os.CreateTemp("", "finagent-restore-*")
	if err != nil {
		return nil, err
	}
	if err = os.Remove(tmp.Name()); err != nil {
		tmp.Close()
		return nil, err
	}
	sum := sha256.New()
	if _, err = io.Copy(io.MultiWriter(tmp, sum), src); err == nil && fmt.Sprintf("%x", sum.Sum(nil)) != want {
		err = evidence.ErrCorrupt
	}
	if err == nil {
		_, err = tmp.Seek(0, 0)
	}
	if err != nil {
		tmp.Close()
		return nil, err
	}
	return tmp, nil
}

func (a Archive) RestoreReplay(ctx context.Context, account, bundleDir, runtimeDir string) (RestoreState, error) {
	var out RestoreState
	if a.Mode != config.Replay {
		return out, evidence.ErrScope
	}
	root, err := os.OpenRoot(bundleDir)
	if err != nil {
		return out, err
	}
	defer root.Close()
	m, bundle, err := readManifest(root)
	if err != nil {
		return out, err
	}
	if m.Account != account {
		return out, evidence.ErrScope
	}
	dump, err := verifiedDump(root, m.DumpSHA256)
	if err != nil {
		return out, err
	}
	defer dump.Close()

	dir, err := lockRuntime(runtimeDir)
	if err != nil {
		return out, err
	}
	defer dir.Close()
	guard, err := lockRecoveryGuard(dir, syscall.LOCK_EX)
	if err != nil {
		return out, err
	}
	defer guard.Close()
	c, err := a.Pool.Acquire(ctx)
	if err != nil {
		return out, err
	}
	db := c.Hijack()
	defer db.Close(context.Background())
	var owned bool
	if err = db.QueryRow(ctx, "SELECT pg_try_advisory_lock(781350106,4)").Scan(&owned); err != nil {
		return out, err
	}
	if !owned {
		return out, ErrSenderOwned
	}
	snapshotDir, err := filepath.Abs(a.Dir)
	if err != nil {
		return out, err
	}
	if err = prepareRestore(ctx, db, m, bundle, runtimeDir, snapshotDir); err != nil {
		return out, err
	}
	// pg_restore uses one transaction. The migration table becomes visible only after the whole archive is committed.
	var imported bool
	if err = db.QueryRow(ctx, "SELECT to_regclass('public.schema_migrations') IS NOT NULL").Scan(&imported); err != nil {
		return out, err
	}
	if !imported {
		err = pgTool(ctx, db, "pg_restore", dump, io.Discard,
			"--dbname=application_name=finagent_restore", "--schema=public", "--single-transaction", "--exit-on-error", "--no-owner", "--no-privileges", "--no-tablespaces", "--no-password")
		if err != nil {
			return out, err
		}
	}
	if err = migrate(ctx, db, true); err != nil {
		return out, err
	}
	if err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if err := sealRestoredIntents(ctx, tx, m); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE finagent_restore.control SET phase='AWAITING_SNAPSHOTS' WHERE singleton")
		return err
	}); err != nil {
		return out, err
	}
	issues, err := a.restoreFiles(ctx, root, m.Artifacts)
	if err != nil {
		return out, err
	}
	next := "ISOLATED"
	if len(issues) > 0 {
		next = "AWAITING_SNAPSHOTS"
	}
	raw, err := json.Marshal(issues)
	if err != nil {
		return out, err
	}
	if _, err = db.Exec(ctx, "UPDATE finagent_restore.control SET phase=$1,snapshot_issues=$2::jsonb WHERE singleton", next, raw); err != nil {
		return out, err
	}
	if err = requireMarker(runtimeDir, bundle); err != nil {
		return out, err
	}
	out, err = readRestoreState(ctx, db)
	out.Marker = "MATCHED"
	if err == nil && len(issues) > 0 {
		err = ErrRestoreIncomplete
	}
	return out, err
}

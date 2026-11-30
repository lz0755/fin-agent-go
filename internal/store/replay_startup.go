package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

var ErrStartupReconciliation = errors.New("STARTUP_RECONCILIATION_REQUIRED")

type StartupCheck struct {
	CheckedAt        int64        `json:"checked_at"`
	SnapshotAt       int64        `json:"snapshot_at"`
	PortfolioVersion int64        `json:"portfolio_version"`
	Result           string       `json:"result"`
	RestoreGaps      []RestoreGap `json:"restore_gaps,omitempty"`
}

func (r StartupCheck) allows(side string, accountAsOf int64) bool {
	return r.Result == "CONSISTENT" || (r.SnapshotAt == accountAsOf &&
		(r.Result == "FILLS_RECONCILED" || r.Result == "ORDERS_RECONCILED" || (side == "SELL" && r.Result == "FEE_RECONCILIATION_REQUIRED")))
}

// ReconcileStartup compares two independent ledgers before enabling new sends.
// Unknown intents can always be queried, including when this comparison reports differences.
func (s *ReplaySender) ReconcileStartup(ctx context.Context) (StartupCheck, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reconcileStartup(ctx)
}

// The caller owns the worker mutex throughout the read and both short transactions.
func (s *ReplaySender) reconcileStartup(ctx context.Context) (StartupCheck, error) {
	s.startup = StartupCheck{}
	var report StartupCheck
	var checkID int64
	var expectedOpening string
	err := s.withRecoveredAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		report.PortfolioVersion = version
		report.CheckedAt = s.now().UnixMilli()
		if !evidence.ValidTime(report.CheckedAt) {
			return proposal.ErrTime
		}
		return tx.QueryRow(ctx, `INSERT INTO replay_startup_checks(epoch,checked_at,portfolio_version,snapshot_at,result)
		    SELECT $1,$2,$3,max(observed_at),'CHECKING' FROM account_snapshots WHERE epoch=$1
		    RETURNING check_id,snapshot_at`, s.scope.Epoch, report.CheckedAt, version).Scan(&checkID, &report.SnapshotAt)
	})
	if err != nil {
		return report, err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	external, readErr := s.venue.Inventory(readCtx)
	cancel()
	err = s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		report.CheckedAt = s.now().UnixMilli()
		if !evidence.ValidTime(report.CheckedAt) {
			return proposal.ErrTime
		}
		var raw, observed []byte
		var at int64
		var hash string
		err := tx.QueryRow(ctx, `SELECT s.observed_at,s.state_hash,s.payload,COALESCE(to_jsonb(e)->>'opening_receipt','')
           FROM account_snapshots s JOIN account_epochs e USING(mode,account_id,epoch)
           WHERE e.epoch=$1 ORDER BY s.observed_at DESC LIMIT 1`, s.scope.Epoch).Scan(&at, &hash, &raw, &expectedOpening)
		if err != nil {
			return err
		}
		switch {
		case errors.Is(readErr, evidence.ErrScope):
			report.Result = "INVENTORY_SCOPE_MISMATCH"
		case readErr != nil:
			report.Result = "INVENTORY_UNAVAILABLE"
		case external.Scope != s.scope || !receiptMatches(s.scope, expectedOpening, external.OpenedBy):
			report.Result = "INVENTORY_SCOPE_MISMATCH"
		case external.RetiredBy != nil:
			report.Result = "EPOCH_RETIRED"
		case at != report.SnapshotAt || version != report.PortfolioVersion:
			report.Result = "LOCAL_OBSERVATION_CHANGED"
		default:
			var local ledger.Snapshot
			if err = config.Decode(raw, &local); err != nil || local.ObservedAt != at || local.BusinessHash() != hash {
				return evidence.ErrCorrupt
			}
			if _, err = local.Value(config.Replay, local.ObservedAt); err != nil {
				return evidence.ErrCorrupt
			}
			if s.recoveryBundle != "" {
				report.Result, report.RestoreGaps, err = s.compareRestored(ctx, tx, local, external, report.CheckedAt, checkID)
			} else {
				report.Result, err = s.compareInventory(ctx, tx, local, external, report.CheckedAt, checkID)
			}
			if err != nil {
				return err
			}
			observed, err = json.Marshal(external)
			if err != nil {
				return err
			}
		}
		if s.recoveryBundle != "" {
			gaps, err := json.Marshal(report.RestoreGaps)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, "UPDATE replay_startup_checks SET restore_gaps=$2::jsonb WHERE check_id=$1", checkID, gaps); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `UPDATE replay_startup_checks SET checked_at=$2,result=$3,inventory=$4::jsonb WHERE check_id=$1 AND result='CHECKING'`,
			checkID, report.CheckedAt, report.Result, observed)
		if err == nil && tag.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
		return err
	})
	if err == nil {
		s.startup = report
		if expectedOpening != "" {
			switch report.Result {
			case "INVENTORY_SCOPE_MISMATCH":
				return report, evidence.ErrScope
			case "INVENTORY_UNAVAILABLE":
				return report, readErr
			case "EPOCH_RETIRED":
				return report, ErrEpochPaused
			}
		}
	}
	return report, err
}

type inventoryOrderKey struct {
	symbol string
	id     int64
}

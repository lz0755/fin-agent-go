package store

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

var ErrEpochPaused = errors.New("EPOCH_RESET_PAUSED")
var ErrEpochReview = errors.New("EPOCH_RESET_REVIEW_REQUIRED")

type EpochLedger struct {
	SnapshotAt  int64  `json:"snapshot_at"`
	StateHash   string `json:"account_state_hash"`
	NAV         string `json:"managed_nav"`
	Pending     int64  `json:"pending_proposals"`
	Ready       int64  `json:"ready_intents"`
	Dispatching int64  `json:"dispatching_intents"`
	Unknown     int64  `json:"unknown_intents"`
	Reserved    int64  `json:"reservations"`
	Mapped      int64  `json:"mapped_orders"`
	Fills       int64  `json:"booked_fills"`
}

type EpochEvidence struct {
	Findings []RestoreGap            `json:"archive_findings"`
	Archived *broker.ReplayInventory `json:"retired_venue_inventory"`
	Opening  broker.ReplayInventory  `json:"opening_venue_inventory"`
	NAV      string                  `json:"opening_managed_nav"`
}

type EpochReset struct {
	Key         string         `json:"request_key"`
	Account     string         `json:"account_id"`
	Actor       string         `json:"actor"`
	Previous    int64          `json:"old_epoch"`
	Next        int64          `json:"new_epoch"`
	Phase       string         `json:"phase"`
	PausedAt    int64          `json:"paused_at"`
	Version     int64          `json:"paused_portfolio_version"`
	Old         EpochLedger    `json:"old_local_ledger"`
	ReviewHash  string         `json:"review_hash,omitempty"`
	ReviewedAt  int64          `json:"reviewed_at,omitempty"`
	Evidence    *EpochEvidence `json:"review,omitempty"`
	ConfirmedAt int64          `json:"confirmed_at,omitempty"`
}

func (a Accounts) epochStatus(ctx context.Context, db rowReader, owner, key string) (EpochReset, error) {
	r := EpochReset{Key: key, Account: a.AccountID, Actor: owner}
	if a.Mode != config.Replay || !config.ValidIdentifier(owner) || !config.ValidIdentifier(key) {
		return r, evidence.ErrScope
	}
	var local, proof []byte
	err := db.QueryRow(ctx, `SELECT old_epoch,new_epoch,paused_at,old_version,old_ledger,COALESCE(review_hash,''),
		COALESCE(reviewed_at,0),evidence,COALESCE(confirmed_at,0) FROM replay_epoch_resets
		WHERE mode=$1 AND account_id=$2 AND request_key=$3 AND actor=$4`,
		a.Mode, a.AccountID, key, owner).Scan(&r.Previous, &r.Next, &r.PausedAt, &r.Version, &local, &r.ReviewHash, &r.ReviewedAt, &proof, &r.ConfirmedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, evidence.ErrMissing
	}
	if err != nil {
		return r, err
	}
	if err = json.Unmarshal(local, &r.Old); err != nil {
		return r, err
	}
	r.Phase = "PAUSED"
	if r.ReviewedAt != 0 {
		if err = json.Unmarshal(proof, &r.Evidence); err != nil {
			return r, err
		}
		r.Phase = "REVIEWED"
	}
	if r.ConfirmedAt != 0 {
		r.Phase = "CONFIRMED"
	}
	return r, nil
}

func (a Accounts) EpochStatus(ctx context.Context, owner, key string) (EpochReset, error) {
	return a.epochStatus(ctx, a.Pool, owner, key)
}

// The same host inode and PostgreSQL lock pair exclude all submission/cancel owners, even
// those using an alternate directory or process. Leave backup recovery's two fences intact.
func (a Accounts) withEpochOperator(ctx context.Context, dir, owner, key string, work func(pgx.Tx) error) error {
	if a.Mode != config.Replay || !config.ValidIdentifier(owner) || !config.ValidIdentifier(a.AccountID) || !config.ValidIdentifier(key) || !filepath.IsAbs(dir) {
		return evidence.ErrScope
	}
	if err := requireLocalDatabase(a.Pool.Config().ConnConfig); err != nil {
		return err
	}
	file, err := lockRuntime(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	if err = checkRuntimeDir(file, ""); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error {
		var held bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(781350106,4)").Scan(&held); err != nil {
			return err
		}
		if !held {
			return ErrSenderOwned
		}
		if err := requireOrdinaryDatabase(ctx, tx); err != nil {
			return err
		}
		if err := work(tx); err != nil {
			return err
		}
		return checkRuntimeDir(file, "")
	})
}

func pauseLedger(ctx context.Context, tx pgx.Tx, epoch int64) (EpochLedger, error) {
	var c EpochLedger
	err := tx.QueryRow(ctx, `WITH selected AS (
	    SELECT i.intent_id,i.state FROM order_intents i JOIN approvals a USING(approval_id)
	    JOIN proposal_heads h USING(proposal_id) WHERE h.epoch=$1)
	SELECT s.observed_at,s.state_hash,s.managed_nav::text,
	    (SELECT count(*) FROM proposal_heads WHERE epoch=$1 AND state='PENDING_APPROVAL'),
	    (SELECT count(*) FROM selected WHERE state='READY'),(SELECT count(*) FROM selected WHERE state='DISPATCHING'),
	    (SELECT count(*) FROM selected WHERE state='SUBMISSION_UNKNOWN'),(SELECT count(*) FROM reservations JOIN selected USING(intent_id)),
	    (SELECT count(*) FROM intent_order_mappings WHERE epoch=$1),(SELECT count(*) FROM replay_fills WHERE epoch=$1)
	FROM account_snapshots s WHERE s.epoch=$1 ORDER BY s.observed_at DESC LIMIT 1`, epoch).
		Scan(&c.SnapshotAt, &c.StateHash, &c.NAV, &c.Pending, &c.Ready, &c.Dispatching, &c.Unknown, &c.Reserved, &c.Mapped, &c.Fills)
	return c, err
}

func (a Accounts) BeginEpochReset(ctx context.Context, dir, owner, key string) (EpochReset, error) {
	var out EpochReset
	err := a.withEpochOperator(ctx, dir, owner, key, func(tx pgx.Tx) error {
		r, err := a.epochStatus(ctx, tx, owner, key)
		if err == nil {
			out = r
			return nil
		}
		if !errors.Is(err, evidence.ErrMissing) {
			return err
		}
		var old, version, next int64
		var paused bool
		err = tx.QueryRow(ctx, `SELECT epoch,portfolio_version,reset_paused FROM account_epochs
		    WHERE mode=$1 AND account_id=$2 AND active FOR UPDATE`, a.Mode, a.AccountID).Scan(&old, &version, &paused)
		if err != nil {
			return err
		}
		if paused {
			return ErrEpochPaused
		}
		ledger, err := pauseLedger(ctx, tx, old)
		if err != nil {
			return err
		}
		at := time.Now().UnixMilli()
		if at < ledger.SnapshotAt {
			return evidence.ErrStale
		}
		if _, err = tx.Exec(ctx, "UPDATE account_epochs SET reset_paused=true,portfolio_version=portfolio_version+1 WHERE epoch=$1", old); err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `INSERT INTO account_epochs(mode,account_id,active) VALUES($1,$2,false) RETURNING epoch`, a.Mode, a.AccountID).Scan(&next)
		if err != nil {
			return err
		}
		body, err := json.Marshal(ledger)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO replay_epoch_resets(mode,account_id,actor,request_key,old_epoch,new_epoch,paused_at,old_version,old_ledger)
		    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, a.Mode, a.AccountID, owner, key, old, next, at, version+1, body)
		if err != nil {
			return err
		}
		out, err = a.epochStatus(ctx, tx, owner, key)
		return err
	})
	if err != nil {
		return EpochReset{}, err
	}
	return out, nil
}

// reviewHash is empty only for a read-and-review operation. Confirmation binds the exact
// opening funds, NAV, venue receipts, retired inventory and local portfolio revision reviewed.
func (a Accounts) inspectReset(ctx context.Context, dir, owner, key, reviewHash string, old, newBook ReplayReadClient) (EpochReset, error) {
	var out EpochReset
	err := a.withEpochOperator(ctx, dir, owner, key, func(tx pgx.Tx) error {
		r, err := a.epochStatus(ctx, tx, owner, key)
		if err != nil {
			return err
		}
		if reviewHash != "" && reviewHash != r.ReviewHash {
			return ErrEpochReview
		}
		if r.ConfirmedAt != 0 {
			out = r
			return nil
		}
		var version int64
		err = tx.QueryRow(ctx, `SELECT portfolio_version FROM account_epochs WHERE epoch=$1 AND mode=$2 AND account_id=$3
		    AND active AND reset_paused FOR UPDATE`, r.Previous, a.Mode, a.AccountID).Scan(&version)
		if err != nil {
			return err
		}
		if version != r.Version {
			return evidence.ErrConflict
		}
		facts, snapshot, value, err := a.readEpochEvidence(ctx, tx, r, old, newBook)
		if err != nil {
			return err
		}
		body, err := json.Marshal(facts)
		if err != nil {
			return err
		}
		// Do not hash wall-clock collection times. Freshness is checked again on each read.
		selection, err := json.Marshal(struct {
			Key      string
			Version  int64
			Local    string
			Evidence json.RawMessage
		}{key, version, r.Old.StateHash, body})
		if err != nil {
			return err
		}
		hash := evidence.Hash(selection)
		at := snapshot.ObservedAt
		if reviewHash != "" {
			if hash != reviewHash || at < r.ReviewedAt {
				return ErrEpochReview
			}
			if err = a.activateEpoch(ctx, tx, r, facts, snapshot, value); err != nil {
				return err
			}
		} else if hash != r.ReviewHash {
			if _, err = tx.Exec(ctx, `INSERT INTO replay_epoch_reviews(old_epoch,review_hash,reviewed_at,evidence) VALUES($1,$2,$3,$4)`, r.Previous, hash, at, body); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE replay_epoch_resets SET reviewed_at=$2,review_hash=$3,evidence=$4 WHERE old_epoch=$1`, r.Previous, at, hash, body)
			if err != nil {
				return err
			}
		}
		out, err = a.epochStatus(ctx, tx, owner, key)
		return err
	})
	if err != nil {
		return EpochReset{}, err
	}
	return out, nil
}

func (a Accounts) ReviewEpochReset(ctx context.Context, dir, owner, key string, old, next ReplayReadClient) (EpochReset, error) {
	return a.inspectReset(ctx, dir, owner, key, "", old, next)
}
func (a Accounts) ConfirmEpochReset(ctx context.Context, dir, owner, key, hash string, old, next ReplayReadClient) (EpochReset, error) {
	if len(hash) != 64 {
		return EpochReset{}, ErrEpochReview
	}
	return a.inspectReset(ctx, dir, owner, key, hash, old, next)
}

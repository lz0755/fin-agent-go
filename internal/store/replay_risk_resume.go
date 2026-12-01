package store

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
)

// RiskResumer binds the actor, runtime fence and read-only venue to the server configuration.
type RiskResumer struct {
	ResearchCheck     ResearchCheck
	sessionEpoch      int64
	Accounts          Accounts
	Owner, RuntimeDir string
	Reader            func(broker.Scope) (ReplayInventoryReader, error)
	Now               func() time.Time // Server-owned replay clock. The operator CLI and HTTP listener use wall time.
}

// ForSession pins subsequent actions to the authenticated browser's original account epoch.
func (r RiskResumer) ForSession(b proposal.Binding) (RiskResumer, error) {
	if b.Epoch < 1 || b.OwnerID != r.Owner || b.AccountID != r.Accounts.AccountID || b.Environment != r.Accounts.Mode {
		return r, evidence.ErrScope
	}
	r.sessionEpoch = b.Epoch
	return r, nil
}

func (r RiskResumer) nowMillis() int64 {
	if r.Now != nil {
		return r.Now().UnixMilli()
	}
	return time.Now().UnixMilli()
}

// ResumeIssue is a business reason a review or confirmation could not release the halt.
type ResumeIssue string

func (r ResumeIssue) Error() string { return string(r) }

type ResumeFacts struct {
	Policy        string               `json:"policy"`
	Scope         broker.Scope         `json:"scope"`
	Actor         string               `json:"actor"`
	Version       int64                `json:"portfolio_version"`
	Drawdown      risk.Drawdown        `json:"drawdown"`
	NAV           string               `json:"managed_nav_usdt"`
	AccountHash   string               `json:"account_hash"`
	InventoryHash string               `json:"inventory_hash"`
	Prices        map[string][2]string `json:"bid_ask_usdt"`
	OpenSells     int                  `json:"open_sells"`
	ReadySells    int                  `json:"ready_sells"`
	ClosedOrders  int                  `json:"closed_orders"`
	Fills         int                  `json:"booked_fills"`
}

type ResumeReview struct {
	Hash       string      `json:"review_hash"`
	ObservedAt int64       `json:"observed_at"`
	CheckedAt  int64       `json:"checked_at"`
	Facts      ResumeFacts `json:"facts"`
}

type ResumeReceipt struct {
	Account    string `json:"account_id"`
	Epoch      int64  `json:"account_epoch"`
	HaltAt     int64  `json:"halt_at"`
	Actor      string `json:"actor"`
	Key        string `json:"request_key"`
	Hash       string `json:"review_hash"`
	ObservedAt int64  `json:"observed_at"`
	CheckedAt  int64  `json:"checked_at"`
	Version    int64  `json:"portfolio_version"`
}

func (r RiskResumer) status(ctx context.Context, db rowReader, key string) (ResumeReceipt, error) {
	a := r.Accounts
	var v ResumeReceipt
	if a.Mode != config.Replay || !config.ValidIdentifier(a.AccountID) || !config.ValidIdentifier(r.Owner) {
		return v, evidence.ErrScope
	}
	if !config.ValidIdentifier(key) {
		return v, evidence.ErrInvalid
	}
	err := db.QueryRow(ctx, `SELECT account_id,epoch,halt_at,actor,request_key,review_hash,observed_at,checked_at,portfolio_version
        FROM replay_risk_resumes WHERE mode=$1 AND account_id=$2 AND actor=$3 AND request_key=$4 AND ($5::bigint=0 OR epoch=$5)`, a.Mode, a.AccountID, r.Owner, key, r.sessionEpoch).
		Scan(&v.Account, &v.Epoch, &v.HaltAt, &v.Actor, &v.Key, &v.Hash, &v.ObservedAt, &v.CheckedAt, &v.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, evidence.ErrMissing
	}
	return v, err
}
func (r RiskResumer) Status(ctx context.Context, key string) (ResumeReceipt, error) {
	return r.status(ctx, r.Accounts.Pool, key)
}

// A worker can stay online during a review. Backup restoration takes the exclusive side of
// this lock before installing its disk marker, including when its destination is a different DB.
func lockRecoveryGuard(dir *os.File, how int) (*os.File, error) {
	fd, err := syscall.Openat(int(dir.Fd()), ".account-recovery.lock", syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), ".account-recovery.lock"))
	st, err := f.Stat()
	if err == nil && !st.Mode().IsRegular() {
		err = evidence.ErrInvalid
	}
	if err == nil {
		err = syscall.Flock(fd, how|syscall.LOCK_NB)
	}
	if err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrSenderOwned
		}
		return nil, err
	}
	return f, nil
}

func (r RiskResumer) withReview(ctx context.Context, work func(pgx.Tx, proposal.Binding, int64, *os.File) error) error {
	if r.Reader == nil {
		return evidence.ErrScope
	}
	return r.withLockedPortfolio(ctx, work)
}

func (r RiskResumer) withLockedPortfolio(ctx context.Context, work func(pgx.Tx, proposal.Binding, int64, *os.File) error) error {
	a := r.Accounts
	if a.Mode != config.Replay || !config.ValidIdentifier(a.AccountID) || !config.ValidIdentifier(r.Owner) || !filepath.IsAbs(r.RuntimeDir) {
		return evidence.ErrScope
	}
	if err := requireLocalDatabase(a.Pool.Config().ConnConfig); err != nil {
		return err
	}
	dir, err := os.Open(r.RuntimeDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	guard, err := lockRecoveryGuard(dir, syscall.LOCK_SH)
	if err != nil {
		return err
	}
	defer guard.Close()
	if err = checkRuntimeDir(dir, ""); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error {
		b := proposal.Binding{Environment: a.Mode, AccountID: a.AccountID, OwnerID: r.Owner}
		err := tx.QueryRow(ctx, "SELECT epoch FROM account_epochs WHERE mode=$1 AND account_id=$2 AND active", a.Mode, a.AccountID).Scan(&b.Epoch)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrMissing
		}
		if err != nil {
			return err
		}
		if r.sessionEpoch != 0 && r.sessionEpoch != b.Epoch {
			return ErrConsoleEpoch
		}
		version, err := lockActionPortfolio(ctx, tx, b)
		if err != nil {
			return err
		}
		return work(tx, b, version, dir)
	})
}

func resumeReviewHash(facts ResumeFacts, observed int64) (string, error) {
	body, err := json.Marshal(struct {
		Facts      ResumeFacts `json:"facts"`
		ObservedAt int64       `json:"review_snapshot_at"`
	}{facts, observed})
	if err != nil {
		return "", err
	}
	return evidence.Hash(body), nil
}

const (
	resumePolicy       = "replay-drawdown-resume/v1"
	lateBaselinePolicy = "replay-late-baseline/v1"
)

func (r RiskResumer) Review(ctx context.Context) (ResumeReview, error) {
	return r.recordReview(ctx, resumePolicy)
}

// ReconcileBaseline records the first verified observation after a missed UTC boundary while halted.
// It preserves the previous baseline, original trip and pause. A repeated request reads the same proof.
func (r RiskResumer) ReconcileBaseline(ctx context.Context) (ResumeReview, error) {
	return r.recordReview(ctx, lateBaselinePolicy)
}

func (r RiskResumer) recordReview(ctx context.Context, policy string) (ResumeReview, error) {
	var out ResumeReview
	err := r.withReview(ctx, func(tx pgx.Tx, b proposal.Binding, version int64, dir *os.File) error {
		if policy == lateBaselinePolicy {
			err := tx.QueryRow(ctx, `SELECT v.review_hash,v.observed_at,v.checked_at,v.facts FROM daily_baselines d
                JOIN replay_risk_reviews v ON v.review_hash=d.late_review_hash
                WHERE d.epoch=$1 AND d.utc_day=$2::text::date AND v.actor=$3`, b.Epoch, evidence.UTCDay(r.nowMillis()), r.Owner).
				Scan(&out.Hash, &out.ObservedAt, &out.CheckedAt, &out.Facts)
			if err == nil {
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		v, inventory, err := r.inspect(ctx, tx, b, version, policy)
		if err != nil {
			return err
		}
		v.Hash, err = resumeReviewHash(v.Facts, v.ObservedAt)
		if err != nil {
			return err
		}
		// Re-reading the same snapshot returns its original review. A refreshed snapshot gets its own proof.
		err = tx.QueryRow(ctx, `WITH saved AS (INSERT INTO replay_risk_reviews(review_hash,epoch,halt_at,actor,observed_at,checked_at,facts,inventory,mode,account_id)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING RETURNING observed_at,checked_at)
            SELECT observed_at,checked_at FROM saved UNION ALL SELECT observed_at,checked_at FROM replay_risk_reviews WHERE review_hash=$1 LIMIT 1`,
			v.Hash, b.Epoch, v.Facts.Drawdown.HaltAt, r.Owner, v.ObservedAt, v.CheckedAt, v.Facts, inventory, b.Environment, b.AccountID).Scan(&v.ObservedAt, &v.CheckedAt)
		if err != nil {
			return err
		}
		if policy == lateBaselinePolicy {
			tag, err := tx.Exec(ctx, `INSERT INTO daily_baselines(mode,account_id,epoch,utc_day,start_at,nav,late_review_hash)
                VALUES($1,$2,$3,$4::text::date,$5,$6::text::numeric,$7) ON CONFLICT DO NOTHING`, b.Environment, b.AccountID, b.Epoch,
				evidence.UTCDay(v.ObservedAt), v.ObservedAt, v.Facts.NAV, v.Hash)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return evidence.ErrConflict
			}
			if _, err = tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", b.Epoch); err != nil {
				return err
			}
		}
		if err = checkRuntimeDir(dir, ""); err != nil {
			return err
		}
		if err = r.checkFresh(ctx, tx, b.Epoch, v.ObservedAt); err != nil {
			return err
		}
		out = v
		return nil
	})
	if err != nil {
		return ResumeReview{}, err
	}
	return out, nil
}

func (r RiskResumer) Confirm(ctx context.Context, key, hash string) (ResumeReceipt, error) {
	if raw, err := hex.DecodeString(hash); err != nil || len(raw) != 32 {
		return ResumeReceipt{}, evidence.ErrInvalid
	}
	existing, err := r.Status(ctx, key)
	if err == nil {
		return matchingResume(existing, hash)
	}
	if !errors.Is(err, evidence.ErrMissing) {
		return ResumeReceipt{}, err
	}
	var out ResumeReceipt
	err = r.withReview(ctx, func(tx pgx.Tx, b proposal.Binding, version int64, dir *os.File) error {
		existing, err := r.status(ctx, tx, key)
		if err == nil {
			out, err = matchingResume(existing, hash)
			return err
		}
		if !errors.Is(err, evidence.ErrMissing) {
			return err
		}
		var halt, reviewObserved int64
		err = tx.QueryRow(ctx, `SELECT halt_at,observed_at FROM replay_risk_reviews WHERE review_hash=$1 AND epoch=$2 AND actor=$3 AND facts->>'policy'=$4`, hash, b.Epoch, r.Owner, resumePolicy).Scan(&halt, &reviewObserved)
		if errors.Is(err, pgx.ErrNoRows) {
			return ResumeIssue("RESUME_REVIEW_REQUIRED")
		}
		if err != nil {
			return err
		}
		v, _, err := r.inspect(ctx, tx, b, version, resumePolicy)
		if err != nil {
			return err
		}
		currentHash, err := resumeReviewHash(v.Facts, reviewObserved)
		if err != nil {
			return err
		}
		if currentHash != hash || v.Facts.Drawdown.HaltAt != halt {
			return ResumeIssue("RESUME_REVIEW_CHANGED")
		}
		var newVersion int64
		if err = tx.QueryRow(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1 RETURNING portfolio_version", b.Epoch).Scan(&newVersion); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO replay_risk_resumes(mode,account_id,actor,request_key,epoch,halt_at,review_hash,observed_at,checked_at,portfolio_version)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, b.Environment, b.AccountID, r.Owner, key, b.Epoch, halt, hash, v.ObservedAt, v.CheckedAt, newVersion)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, "UPDATE replay_drawdown_halts SET resumed_observation=$3 WHERE epoch=$1 AND triggered_at=$2 AND resumed_observation IS NULL", b.Epoch, halt, v.ObservedAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
		if err = checkRuntimeDir(dir, ""); err != nil {
			return err
		}
		// SQL or a lock wait can outlive the quote window. Check the same durable evidence at commit.
		if err = r.checkFresh(ctx, tx, b.Epoch, v.ObservedAt); err != nil {
			return err
		}
		out = ResumeReceipt{Account: b.AccountID, Epoch: b.Epoch, HaltAt: halt, Actor: r.Owner, Key: key, Hash: hash, ObservedAt: v.ObservedAt, CheckedAt: v.CheckedAt, Version: newVersion}
		return nil
	})
	if err != nil {
		return ResumeReceipt{}, err
	}
	return out, nil
}

func matchingResume(v ResumeReceipt, hash string) (ResumeReceipt, error) {
	if v.Hash != hash {
		return ResumeReceipt{}, evidence.ErrConflict
	}
	return v, nil
}

func (r RiskResumer) checkFresh(ctx context.Context, tx pgx.Tx, epoch, observed int64) error {
	var raw []byte
	if err := tx.QueryRow(ctx, "SELECT payload FROM account_snapshots WHERE epoch=$1 AND observed_at=$2", epoch, observed).Scan(&raw); err != nil {
		return err
	}
	local, err := resumeSnapshot(raw, observed)
	if err != nil {
		return err
	}
	_, err = checkResumePrices(ctx, tx, local, r.nowMillis())
	return err
}

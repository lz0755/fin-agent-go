package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

type Accounts struct {
	Pool      *pgxpool.Pool
	Mode      config.Mode
	AccountID string
}
type Baseline struct {
	Day   string `json:"utc_day"`
	Start int64  `json:"start_at"`
	NAV   string `json:"nav"`
}
type AccountState struct {
	Account        string          `json:"account_id"`
	Epoch          int64           `json:"account_epoch"`
	Version        int64           `json:"portfolio_version"`
	Snapshot       ledger.Snapshot `json:"snapshot"`
	Valuation      ledger.View     `json:"valuation"`
	Baseline       *Baseline       `json:"baseline"`
	DayPnL         *string         `json:"pnl_since_baseline"`
	BaselineStatus string          `json:"baseline_status"`
}

func (a Accounts) Record(ctx context.Context, s ledger.Snapshot, asOf int64, reconciled bool) error {
	view, err := s.Value(a.Mode, asOf)
	if err != nil {
		return err
	}
	body, err := json.Marshal(s)
	if err != nil {
		return err
	}
	hash := s.BusinessHash()
	return pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO account_epochs(mode,account_id) VALUES($1,$2) ON CONFLICT DO NOTHING", a.Mode, a.AccountID); err != nil {
			return err
		}
		var epoch, version int64
		if err := tx.QueryRow(ctx, "SELECT epoch,portfolio_version FROM account_epochs WHERE mode=$1 AND account_id=$2 AND active FOR UPDATE", a.Mode, a.AccountID).Scan(&epoch, &version); err != nil {
			return err
		}
		var latest int64
		var oldHash string
		var previous []byte
		err := tx.QueryRow(ctx, `SELECT observed_at,state_hash,payload FROM account_snapshots
		WHERE mode=$1 AND account_id=$2 AND epoch=$3 ORDER BY observed_at DESC LIMIT 1`, a.Mode, a.AccountID, epoch).Scan(&latest, &oldHash, &previous)
		first := errors.Is(err, pgx.ErrNoRows)
		if err != nil && !first {
			return err
		}
		if latest > s.ObservedAt {
			return evidence.ErrStale
		}
		if latest == s.ObservedAt {
			// jsonb may reorder keys. Compare both through the same typed encoding.
			var prior ledger.Snapshot
			if err = json.Unmarshal(previous, &prior); err != nil {
				return err
			}
			p, _ := json.Marshal(prior)
			if !bytes.Equal(p, body) {
				return evidence.ErrConflict
			}
		} else {
			if oldHash != hash {
				if err = tx.QueryRow(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1 RETURNING portfolio_version", epoch).Scan(&version); err != nil {
					return err
				}
			}
			if _, err = tx.Exec(ctx, `INSERT INTO account_snapshots(mode,account_id,epoch,observed_at,portfolio_version,state_hash,payload,managed_nav)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, a.Mode, a.AccountID, epoch, s.ObservedAt, version, hash, body, view.NAV); err != nil {
				return err
			}
		}
		// A day missed at midnight remains unbased until an operator completes reconciliation.
		day := evidence.UTCDay(s.ObservedAt)
		if (first || reconciled || s.ObservedAt%86400000 == 0) && view.NAV != "0" {
			_, err = tx.Exec(ctx, `INSERT INTO daily_baselines(mode,account_id,epoch,utc_day,start_at,nav)
			VALUES($1,$2,$3,$4::text::date,$5,$6) ON CONFLICT DO NOTHING`, a.Mode, a.AccountID, epoch, day, s.ObservedAt, view.NAV)
		}
		return err
	})
}

func (a Accounts) Current(ctx context.Context) (AccountState, error) {
	r := AccountState{Account: a.AccountID}
	var raw []byte
	var start *int64
	var baselineNAV *string
	err := a.Pool.QueryRow(ctx, `SELECT s.epoch,e.portfolio_version,s.payload,b.start_at,b.nav::text
	FROM account_epochs e JOIN account_snapshots s USING(mode,account_id,epoch)
	LEFT JOIN daily_baselines b ON b.mode=s.mode AND b.account_id=s.account_id AND b.epoch=s.epoch
	AND b.utc_day=(to_timestamp(s.observed_at/1000.0) AT TIME ZONE 'UTC')::date
	WHERE e.mode=$1 AND e.account_id=$2 AND e.active ORDER BY s.observed_at DESC LIMIT 1`, a.Mode, a.AccountID).Scan(&r.Epoch, &r.Version, &raw, &start, &baselineNAV)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, evidence.ErrMissing
	}
	if err != nil {
		return r, err
	}
	if err = json.Unmarshal(raw, &r.Snapshot); err != nil {
		return r, evidence.ErrCorrupt
	}
	r.Valuation, err = r.Snapshot.Value(a.Mode, r.Snapshot.ObservedAt)
	if err != nil {
		return r, evidence.ErrCorrupt
	}
	r.BaselineStatus = "RECONCILIATION_REQUIRED"
	if start != nil && baselineNAV != nil {
		n, err := decimal.NewFromString(*baselineNAV)
		if err != nil {
			return r, evidence.ErrCorrupt
		}
		r.Baseline = &Baseline{Day: evidence.UTCDay(*start), Start: *start, NAV: n.String()}
		r.BaselineStatus = "ESTABLISHED"
		nav, _ := decimal.NewFromString(r.Valuation.NAV)
		pnl := nav.Sub(n).String()
		r.DayPnL = &pnl
	}
	return r, nil
}

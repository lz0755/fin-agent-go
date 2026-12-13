package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// Only explicitly designated development snapshots are subject to expiry.
// Unclassified, evaluation and release artifacts are retained by default.
type RetentionPolicy struct {
	Days        int      `json:"days"`
	Development []string `json:"development_ids"`
	Protected   []string `json:"protected_ids"`
}

type RetentionReport struct {
	Days     int      `json:"days"`
	Eligible []string `json:"eligible"`
	Archived []string `json:"archived"`
	Backup   string   `json:"backup,omitempty"`
}

// RetainReplay is a maintenance operation. An empty destination is always a
// preview. A write first creates a new complete recovery bundle, then checks
// that each candidate was included and still has no references.
func (a Archive) RetainReplay(ctx context.Context, account string, p RetentionPolicy, dest string) (RetentionReport, error) {
	var out RetentionReport
	if a.Mode != config.Replay || !config.ValidIdentifier(account) {
		return out, evidence.ErrScope
	}
	if p.Days == 0 {
		p.Days = 30
	}
	if p.Days < 1 || p.Days > 36500 || len(p.Development) > 1000 || len(p.Protected) > 10000 {
		return out, evidence.ErrInvalid
	}
	for _, ids := range [][]string{p.Development, p.Protected} {
		for _, id := range ids {
			if !evidence.DigestPattern.MatchString(id) {
				return out, evidence.ErrInvalid
			}
		}
	}
	out = RetentionReport{Days: p.Days, Eligible: []string{}, Archived: []string{}}
	backed := make(map[string]bool)
	if dest != "" {
		m, err := a.BackupReplay(ctx, account, dest)
		if err != nil {
			return out, err
		}
		out.Backup = dest
		for _, item := range m.Artifacts {
			backed[item.ID] = true
		}
	}
	err := pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error {
		if err := requireOrdinaryDatabase(ctx, tx); err != nil {
			return err
		}
		if _, err := backupScope(ctx, tx, account); err != nil {
			return err
		}
		if dest != "" {
			if _, err := tx.Exec(ctx, `LOCK TABLE research_runs, calculation_jobs, research_checkpoints,
                artifacts, news_observation_times IN SHARE ROW EXCLUSIVE MODE NOWAIT`); err != nil {
				return err
			}
		}
		// Retain all journaled runs (including historical orders), checkpoint
		// payloads and jobs. No business journal or version index is purged.
		rows, err := tx.Query(ctx, `SELECT id FROM artifacts a
            WHERE a.venue=$1 AND a.id=ANY($2) AND NOT EXISTS (
              SELECT FROM research_runs r WHERE strpos(r.spec::text,a.id)>0 OR strpos(r.result::text,a.id)>0)
            AND NOT EXISTS (SELECT FROM research_checkpoints c WHERE position(convert_to(a.id,'UTF8') IN c.payload)>0)
            AND NOT EXISTS (SELECT FROM calculation_jobs j WHERE j.dataset_id=a.id)
            ORDER BY a.id`, a.Mode.Venue(), p.Development)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		// Use the publication time on this host, not historical market time.
		cutoff := time.Now().UTC().AddDate(0, 0, -p.Days)
		for _, id := range ids {
			if slices.Contains(p.Protected, id) {
				continue
			}
			info, err := os.Lstat(filepath.Join(a.Dir, id+".json"))
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return evidence.ErrCorrupt
			}
			if !info.ModTime().Before(cutoff) {
				continue
			}
			out.Eligible = append(out.Eligible, id)
			if dest != "" && !backed[id] {
				return errors.New("snapshot absent from new backup")
			}
		}
		if dest == "" || len(out.Eligible) == 0 {
			return nil
		}
		if _, err = tx.Exec(ctx, "DELETE FROM news_observation_times WHERE snapshot_id=ANY($1)", out.Eligible); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, "DELETE FROM artifacts WHERE id=ANY($1)", out.Eligible)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(out.Eligible)) {
			return evidence.ErrConflict
		}
		return nil
	})
	if err != nil || dest == "" || len(out.Eligible) == 0 {
		return out, err
	}
	// A failed or uncertain commit must never unlink a live file. After a
	// confirmed commit, exclude publishers and recheck for a concurrent reimport.
	err = pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE artifacts IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return err
		}
		for _, id := range out.Eligible {
			var live bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM artifacts WHERE id=$1)", id).Scan(&live); err != nil {
				return err
			}
			if live {
				continue
			}
			if err := os.Remove(filepath.Join(a.Dir, id+".json")); err != nil {
				return err
			}
			out.Archived = append(out.Archived, id)
		}
		return syncDir(a.Dir)
	})
	return out, err
}

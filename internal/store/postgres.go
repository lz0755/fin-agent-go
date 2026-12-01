package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"path/filepath"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/migrations"
)

func localHost(host string) bool {
	if filepath.IsAbs(host) || host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}

func requireLocalDatabase(cfg *pgx.ConnConfig) error {
	if !localHost(cfg.Host) {
		return errors.New("replay requires local PostgreSQL")
	}
	for _, fallback := range cfg.Fallbacks {
		if !localHost(fallback.Host) {
			return errors.New("replay requires local PostgreSQL fallbacks")
		}
	}
	return nil
}

func Open(ctx context.Context, dsn string, localOnly bool) (*pgxpool.Pool, error) {
	if dsn == "" {
		return nil, errors.New("FIN_DATABASE_URL required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	if localOnly {
		if err := requireLocalDatabase(cfg.ConnConfig); err != nil {
			return nil, err
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("database unavailable")
	}
	return pool, nil
}

// Migrate serializes concurrent starters. DDL and its recorded digest commit together.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return migrate(ctx, pool, false)
}

func migrate(ctx context.Context, db interface {
	Begin(context.Context) (pgx.Tx, error)
}, restoring bool) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(781350106812)"); err != nil {
			return err
		}
		if !restoring {
			if err := requireOrdinaryDatabase(ctx, tx); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		names, err := fs.Glob(migrations.Files, "*.sql")
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT name,sha256 FROM schema_migrations ORDER BY name")
		if err != nil {
			return err
		}
		applied := map[string]string{}
		for rows.Next() {
			var n, h string
			if err = rows.Scan(&n, &h); err != nil {
				rows.Close()
				return err
			}
			applied[n] = h
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		for _, name := range names {
			b, err := migrations.Files.ReadFile(name)
			if err != nil {
				return err
			}
			hash := fmt.Sprintf("%x", sha256.Sum256(b))
			if old, ok := applied[name]; ok {
				if old != hash {
					return fmt.Errorf("migration checksum mismatch: %s", name)
				}
				delete(applied, name)
				continue
			}
			if _, err = tx.Exec(ctx, string(b)); err != nil {
				return fmt.Errorf("apply %s: %w", name, err)
			}
			if _, err = tx.Exec(ctx, "INSERT INTO schema_migrations(name,sha256) VALUES($1,$2)", name, hash); err != nil {
				return err
			}
		}
		if len(applied) != 0 {
			return errors.New("database contains unrecognized migrations")
		}
		return nil
	})
}

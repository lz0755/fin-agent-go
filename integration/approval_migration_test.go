//go:build integration

package integration

import (
	"encoding/json"
	"io/fs"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/migrations"
)

func schemaThrough(t *testing.T, pool *pgxpool.Pool, last string) {
	t.Helper()
	ctx := t.Context()
	_, err := pool.Exec(ctx, "CREATE TABLE schema_migrations (name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())")
	if err != nil {
		t.Fatal(err)
	}
	names, err := fs.Glob(migrations.Files, "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		sql, err := migrations.Files.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, string(sql)); err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, "INSERT INTO schema_migrations(name,sha256) VALUES($1,$2)", name, evidence.Hash(sql)); err != nil {
			t.Fatal(err)
		}
		if name == last {
			return
		}
	}
	t.Fatal("unknown migration boundary", last)
}

func TestApprovalMigrationPreservesPortfolioHistory(t *testing.T) {
	ctx, pool := t.Context(), isolatedPool(t)
	schemaThrough(t, pool, "005_epoch_history.sql")
	data, err := os.ReadFile("../evals/fixtures/replay-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var f store.Fixture
	if err := config.Decode(data, &f); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(f.Account)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO account_epochs(mode,account_id,active)
		VALUES('replay','upgrade',false),('replay','upgrade',true),('replay','empty',true)`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO account_snapshots(mode,account_id,epoch,observed_at,portfolio_version,state_hash,payload,managed_nav)
		SELECT mode,account_id,epoch,$1,CASE WHEN active THEN 7 ELSE 4 END,$2,$3::jsonb,35000 FROM account_epochs WHERE account_id='upgrade'`,
		f.AsOf, f.Account.BusinessHash(), raw)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	var active, archived, empty int64
	err = pool.QueryRow(ctx, `SELECT max(portfolio_version) FILTER(WHERE account_id='upgrade' AND active),
		max(portfolio_version) FILTER(WHERE NOT active),max(portfolio_version) FILTER(WHERE account_id='empty') FROM account_epochs`).Scan(&active, &archived, &empty)
	if err != nil || active != 7 || archived != 4 || empty != 0 {
		t.Fatal(active, archived, empty, err)
	}
	accounts := store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "upgrade"}
	current, err := accounts.Current(ctx)
	if err != nil || current.Version != 7 || current.Valuation.NAV != "35000" || current.Snapshot.BusinessHash() != f.Account.BusinessHash() {
		t.Fatal(current, err)
	}
	s := f.Account
	s.ObservedAt++
	s.Balances[0].Free = "800"
	if err := accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	current, err = accounts.Current(ctx)
	if err != nil || current.Version != 8 {
		t.Fatal(current.Version, err)
	}
	var preserved int
	err = pool.QueryRow(ctx, "SELECT count(*) FROM account_snapshots WHERE observed_at=$1 AND portfolio_version IN (4,7) AND payload=$2::jsonb", f.AsOf, raw).Scan(&preserved)
	if err != nil || preserved != 2 {
		t.Fatal("historical observations changed", preserved, err)
	}
}

//go:build integration

package integration

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/api"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func isolatedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()
	dsn := os.Getenv("FIN_TEST_DATABASE_URL")
	if dsn == "" {
		t.Fatal("use make test-offline for a disposable PostgreSQL")
	}
	admin, err := store.Open(ctx, dsn, true)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schemaName := "test_" + strings.ToLower(rand.Text())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schemaName); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schemaName
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func setup(t *testing.T) (store.Archive, store.Accounts, store.Fixture) {
	t.Helper()
	return setupOn(t, isolatedPool(t))
}

func setupOn(t *testing.T, pool *pgxpool.Pool) (store.Archive, store.Accounts, store.Fixture) {
	t.Helper()
	if err := store.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("../evals/fixtures/replay-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var f store.Fixture
	if err = config.Decode(data, &f); err != nil {
		t.Fatal(err)
	}
	return store.Archive{Pool: pool, Dir: t.TempDir(), Mode: config.Replay}, store.Accounts{Pool: pool, AccountID: "test", Mode: config.Replay}, f
}
func TestA15ArchiveAndA20Missing(t *testing.T) {
	a, _, f := setup(t)
	ctx := t.Context()
	original, err := a.SaveDataset(ctx, f.Dataset)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			m, err := a.SaveDataset(ctx, f.Dataset)
			if err != nil || m != original {
				t.Errorf("concurrent publication: %v", err)
			}
		})
	}
	wg.Wait()
	_, b, err := a.Read(ctx, "dataset", original.ID)
	if err != nil || evidence.Hash(b) != original.SHA256 {
		t.Fatal(err)
	}
	copy := f.Dataset
	copy.AsOf = copy.Bars[len(copy.Bars)-1].CloseTime
	if _, err = a.SaveDataset(ctx, copy); !errors.Is(err, evidence.ErrInvalid) {
		t.Fatal("future bar indexed", err)
	}
	copy = f.Dataset
	copy.Bars = append([]evidence.Bar(nil), f.Dataset.Bars...)
	copy.Bars[0].Volume = "2.5"
	changed, err := a.SaveDataset(ctx, copy)
	if err != nil || changed.ID == original.ID {
		t.Fatal("changed data shares ID", err)
	}
	_, again, err := a.Read(ctx, "dataset", original.ID)
	if err != nil || !bytes.Equal(b, again) {
		t.Fatal("original changed")
	}
	path := filepath.Join(a.Dir, original.ID+".json")
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.Read(ctx, "dataset", original.ID); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal("missing fallback", err)
	}
	if err = os.WriteFile(path, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.Read(ctx, "dataset", original.ID); !errors.Is(err, evidence.ErrCorrupt) {
		t.Fatal(err)
	}
	if _, err = a.SaveDataset(ctx, f.Dataset); !errors.Is(err, evidence.ErrCorrupt) {
		t.Fatal("silently replaced corruption", err)
	}
	if _, err = a.Pool.Exec(ctx, "UPDATE artifacts SET row_count=row_count+1 WHERE id=$1", changed.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.Read(ctx, "dataset", changed.ID); !errors.Is(err, evidence.ErrCorrupt) {
		t.Fatal("metadata mismatch", err)
	}
}
func TestA26PortfolioAndBaseline(t *testing.T) {
	_, accounts, f := setup(t)
	ctx := t.Context()
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			if err := accounts.Record(ctx, f.Account, f.AsOf, false); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	initial, err := accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Epoch < 1 || initial.Version != 1 || initial.Baseline.NAV != "35000" || initial.Valuation.NAV != "35000" || len(initial.Valuation.Outside) != 1 || initial.Valuation.Outside[0].Asset != "BNB" || initial.Valuation.Managed[1].Value != "30000" || len(initial.Snapshot.OpenOrders) != 1 {
		t.Fatalf("initial account: %+v", initial)
	}
	s := f.Account
	s.ObservedAt += 1000
	s.Quotes[0].Bid = "58999"
	s.Quotes[0].Ask = "59001"
	if err = accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	after, err := accounts.Current(ctx)
	if err != nil || after.Version != 1 || after.Valuation.NAV != "34500" || *after.DayPnL != "-500" || *after.Baseline != *initial.Baseline {
		t.Fatal("quote changed business version or baseline", after, err)
	}
	s.Balances[0].Free = "800"
	if err = accounts.Record(ctx, s, s.ObservedAt, false); !errors.Is(err, evidence.ErrConflict) {
		t.Fatal("overwrote observation", err)
	}
	s.ObservedAt += 1
	if err = accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	after, err = accounts.Current(ctx)
	if err != nil || after.Version != 2 || *after.DayPnL != "-600" {
		t.Fatal(after, err)
	}
	if err = accounts.Record(ctx, f.Account, f.AsOf, false); !errors.Is(err, evidence.ErrStale) {
		t.Fatal(err)
	}
	s.ObservedAt += 86400000
	for i := range s.Quotes {
		s.Quotes[i].ReceivedAt = s.ObservedAt
		s.Quotes[i].SourceTime = s.ObservedAt
	}
	if err = accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	next, err := accounts.Current(ctx)
	if err != nil || next.Baseline != nil || next.DayPnL != nil || next.BaselineStatus != "RECONCILIATION_REQUIRED" {
		t.Fatal(next, err)
	}
	if err = accounts.Record(ctx, s, s.ObservedAt, true); err != nil {
		t.Fatal(err)
	}
	next, err = accounts.Current(ctx)
	if err != nil || next.Baseline.NAV != "34400" || next.Epoch != initial.Epoch || next.Baseline.Start != s.ObservedAt {
		t.Fatal(next, err)
	}
	// Model an already confirmed epoch transition in the test database. The
	// service has no operator reset command in M1. An archived baseline must
	// remain auditable and must never surface as the current account.
	if _, err = accounts.Pool.Exec(ctx, "UPDATE account_epochs SET active=false WHERE epoch=$1", initial.Epoch); err != nil {
		t.Fatal(err)
	}
	if _, err = accounts.Current(ctx); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal("returned archived account", err)
	}
	if err = accounts.Record(ctx, s, s.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	fresh, err := accounts.Current(ctx)
	if err != nil || fresh.Epoch == initial.Epoch || fresh.Version != 1 || fresh.Baseline.Start != s.ObservedAt {
		t.Fatal(fresh, err)
	}
	var retained string
	if err = accounts.Pool.QueryRow(ctx, "SELECT nav::text FROM daily_baselines WHERE epoch=$1 AND start_at=$2", initial.Epoch, initial.Baseline.Start).Scan(&retained); err != nil || retained != "35000" {
		t.Fatal("archived baseline lost", err)
	}
	t.Logf("epoch=%d nav=%s outside=%s initial_btc=%s pnl=%s next_day_start=%d", initial.Epoch, initial.Valuation.NAV, initial.Valuation.Outside[0].Asset, initial.Valuation.Managed[1].Value, *after.DayPnL, next.Baseline.Start)
}
func TestReadAPIAndNewsReplay(t *testing.T) {
	a, accounts, f := setup(t)
	ctx := t.Context()
	ids, err := a.Import(ctx, accounts, f)
	if err != nil {
		t.Fatal(err)
	}
	again, err := a.Import(ctx, accounts, f)
	if err != nil || again != ids {
		t.Fatal("fixture replay", err)
	}
	const token = "test-fixture-token-that-is-at-least-32"
	h, err := (api.Server{Archive: a, Accounts: accounts}).Handler(token)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, method string
		auth         bool
		status       int
	}{
		{"/healthz", "GET", false, 200}, {"/api/account", "GET", false, 401}, {"/api/datasets", "GET", true, 200}, {"/api/datasets/" + ids.Dataset, "GET", true, 200},
		{"/api/evidence", "GET", true, 200}, {"/api/evidence/" + ids.News, "GET", true, 200}, {"/api/quotes/BTCUSDT", "GET", true, 200}, {"/api/account", "GET", true, 200},
		{"/api/account?account_id=x", "GET", true, 400}, {"/api/account", "POST", true, 405}, {"/api/orders", "GET", true, 200}, {"/api/orders", "POST", true, 405}, {"/api/orders/1/cancel", "POST", true, 404},
		{"/api/quotes/LTCUSDT", "GET", true, 400}, {"/api/evidence/" + ids.Dataset, "GET", true, 404}, {"/api/datasets/x", "GET", true, 400},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.auth {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status || w.Header().Get("X-Request-ID") == "" {
			t.Fatalf("%s %s = %d %s", tc.method, tc.path, w.Code, w.Body.String())
		}
		if tc.path == "/api/evidence/"+ids.News {
			var reply struct {
				Data  evidence.News
				Items []evidence.Item
			}
			if json.Unmarshal(w.Body.Bytes(), &reply) != nil || !bytes.Equal(reply.Data.Raw, f.NewsResponse) || len(reply.Items) != 1 || reply.Items[0].FirstSeen != f.AsOf {
				t.Fatal("raw news was not preserved")
			}
		}
	}
	testnet := a
	testnet.Mode = config.Testnet
	if _, _, err = testnet.Read(ctx, "dataset", ids.Dataset); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal("cross-venue read", err)
	}
	if _, err = testnet.Import(ctx, accounts, f); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("fixture in Testnet", err)
	}
}
func TestMigrationLockAndDrift(t *testing.T) {
	a, _, _ := setup(t)
	ctx := t.Context()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := store.Migrate(ctx, a.Pool); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, err := a.Pool.Exec(ctx, "UPDATE schema_migrations SET sha256='drift' WHERE name='001_checkpoint.sql'"); err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx, a.Pool); err == nil {
		t.Fatal("accepted changed migration")
	}
}

func TestNewsFirstSeenIsPerVersion(t *testing.T) {
	a, _, f := setup(t)
	ctx := t.Context()
	n := evidence.News{Schema: "news/v1", Source: "tavily", Class: "fixture", Venue: a.Mode.Venue(), FirstSeen: f.AsOf, FetchedAt: f.AsOf, Raw: f.NewsResponse}
	first, err := a.SaveNews(ctx, n)
	if err != nil {
		t.Fatal(err)
	}
	n.FirstSeen += 1000
	n.FetchedAt = n.FirstSeen
	next, err := a.SaveNews(ctx, n)
	if err != nil || next.ID == first.ID {
		t.Fatal("observations not archived separately", err)
	}
	items, err := a.NewsItems(ctx, n, n.FetchedAt)
	if err != nil || len(items) != 1 || items[0].FirstSeen != f.AsOf || items[0].FetchedAt != f.AsOf+1000 {
		t.Fatal(items, err)
	}
	originalID := items[0].ID
	n.Raw = bytes.Replace(n.Raw, []byte("Synthetic evidence"), []byte("Revised evidence"), 1)
	if _, err = a.SaveNews(ctx, n); err != nil {
		t.Fatal(err)
	}
	items, err = a.NewsItems(ctx, n, n.FetchedAt)
	if err != nil || items[0].ID == originalID || items[0].FirstSeen != f.AsOf+1000 {
		t.Fatal(items, err)
	}
	if _, err = a.NewsItems(ctx, n, f.AsOf); !errors.Is(err, evidence.ErrInvalid) {
		t.Fatal("revision leaked across cutoff", err)
	}
}

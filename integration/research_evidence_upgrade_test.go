//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// Seed the schema-020 file and index shape, identical to a pre-upgrade publication.
func TestResearchEvidenceFirstSeenUpgrade(t *testing.T) {
	ctx := t.Context()
	pool := isolatedPool(t)
	schemaThrough(t, pool, "020_calculation_resources.sql")
	archive := store.Archive{Pool: pool, Dir: t.TempDir(), Mode: config.Replay}
	const at int64 = 1795168801000
	const query = "previous archive"
	entry := newsArticle("v1", "old provider content")
	provider, err := json.Marshal(map[string]any{"query": query, "results": []evidence.Article{entry}})
	if err != nil {
		t.Fatal(err)
	}
	var oldID, version string
	for _, ms := range []int64{at - 500, at} {
		n := evidence.News{Schema: "news/v1", Class: "fixture", Source: "tavily", Venue: archive.Mode.Venue(), FirstSeen: ms, FetchedAt: ms, Raw: provider}
		raw, err := json.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		items, err := n.Items(archive.Mode, ms)
		if err != nil {
			t.Fatal(err)
		}
		i := items[0]
		version = i.ID
		oldID = evidence.Hash(raw)
		if err = os.WriteFile(filepath.Join(archive.Dir, oldID+".json"), raw, 0400); err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, `INSERT INTO artifacts(id,kind,schema_version,venue,symbol,timeframe,as_of,row_count,storage_ref,sha256)
            VALUES($1,'news','news/v1',$2,'','',$3,1,$1||'.json',$1)`, oldID, n.Venue, ms); err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, `INSERT INTO evidence_versions(venue,evidence_id,source,source_url,content_hash,first_seen_at)
            VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, n.Venue, i.ID, i.Source, i.URL, i.Hash, i.FirstSeen); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	check := func(id string, want int64) {
		t.Helper()
		s, e := archive.ReadNewsSnapshot(ctx, id)
		if e != nil || len(s.Items) != 1 || s.Items[0].FirstSeen != want {
			t.Fatal(id, s.Items, e)
		}
	}
	check(oldID, at-500)
	newer := saveSearch(t, archive, at+1000, query, entry)
	check(newer, at-500)
	saveSearch(t, archive, at-9000, query, entry)
	check(oldID, at-500)
	check(newer, at-500)
	latest := saveSearch(t, archive, at+2000, query, entry)
	check(latest, at-9000)
	if _, err = pool.Exec(ctx, "DELETE FROM news_observation_times WHERE snapshot_id=$1 AND evidence_id=$2", newer, version); err != nil {
		t.Fatal(err)
	}
	if saved := saveSearch(t, archive, at+1000, query, entry); saved != newer {
		t.Fatal(saved)
	}
	if _, err = archive.ReadNewsSnapshot(ctx, newer); !errors.Is(err, evidence.ErrCorrupt) {
		t.Fatal("missing pinned time used live index", err)
	}
	t.Log("upgrade=020_to_021 old_ID=preserved prior_earliest=preserved published_observations=pinned new_capture_sees_earlier_backfill=true lost_observation=SNAPSHOT_CORRUPT")
}

func TestResearchEvidenceConcurrentPublication(t *testing.T) {
	a, _, fx := setup(t)
	ctx := t.Context()
	left, right := newsArticle("a", "first"), newsArticle("b", "second")
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	ids := make(chan string, 8)
	for n := range 8 {
		wg.Go(func() {
			pair := []evidence.Article{left, right}
			if n%2 == 1 {
				pair[0], pair[1] = pair[1], pair[0]
			}
			raw, err := json.Marshal(map[string]any{"results": pair})
			if err != nil {
				errs <- err
				return
			}
			v := evidence.News{Schema: "news/v1", Class: "fixture", Source: "tavily", Venue: a.Mode.Venue(), FirstSeen: fx.AsOf, FetchedAt: fx.AsOf, Raw: raw}
			saved, err := a.SaveNews(ctx, v)
			if err != nil {
				errs <- err
				return
			}
			ids <- saved.ID
		})
	}
	wg.Wait()
	close(ids)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	distinct := map[string]bool{}
	for id := range ids {
		distinct[id] = true
	}
	var count int
	if err := a.Pool.QueryRow(ctx, "SELECT count(*) FROM news_observation_times").Scan(&count); err != nil || count != 4 || len(distinct) != 2 {
		t.Fatal(count, distinct, err)
	}
	for id := range distinct {
		s, err := a.ReadNewsSnapshot(ctx, id)
		if err != nil || len(s.Items) != 2 || s.Items[0].FirstSeen != fx.AsOf || s.Items[1].FirstSeen != fx.AsOf {
			t.Fatal(s.Items, err)
		}
	}
	t.Log("concurrent_publications=8 response_orders=2 unique_snapshots=2 pinned_versions=4")
}

package store

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// An article's first observation belongs to its exact URL and body version in one venue.
func indexNews(ctx context.Context, tx pgx.Tx, m Meta, items []evidence.Item, created bool) error {
	// Concurrent responses can contain the same versions in opposite provider order.
	// Acquire version locks in a consistent order. The raw response retains its order.
	items = slices.Clone(items)
	slices.SortFunc(items, func(a, b evidence.Item) int { return strings.Compare(a.ID, b.ID) })
	for i, item := range items {
		if i > 0 && items[i-1].ID == item.ID {
			continue
		}
		_, err := tx.Exec(ctx, `INSERT INTO evidence_versions(venue,evidence_id,source,source_url,content_hash,first_seen_at)
		VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (venue,evidence_id) DO UPDATE SET
		first_seen_at=LEAST(evidence_versions.first_seen_at,EXCLUDED.first_seen_at)
		WHERE evidence_versions.first_seen_at>EXCLUDED.first_seen_at`, m.Venue, item.ID, item.Source, item.URL, item.Hash, item.FirstSeen)
		if err != nil {
			return err
		}
		if !created {
			continue
		}
		_, err = tx.Exec(ctx, `INSERT INTO news_observation_times(snapshot_id,evidence_id,first_seen_at)
		SELECT a.id,v.evidence_id,CASE WHEN a.schema_version='news/v2' THEN $3 ELSE v.first_seen_at END FROM artifacts a JOIN evidence_versions v ON v.venue=a.venue
		WHERE a.id=$1 AND a.news_times_pinned AND v.evidence_id=$2
		ON CONFLICT(snapshot_id,evidence_id) DO NOTHING`, m.ID, item.ID, item.FirstSeen)
		if err != nil {
			return err
		}
	}
	return nil
}

// NewsItems resolves first-seen times without changing the raw archived response.
func (s Archive) NewsItems(ctx context.Context, n evidence.News, asOf int64) ([]evidence.Item, error) {
	items, err := n.Items(s.Mode, asOf)
	if err != nil {
		return nil, err
	}
	if n.OriginID != "" {
		b, err := json.Marshal(n)
		if err != nil {
			return nil, err
		}
		snap, err := s.ReadNewsSnapshot(ctx, evidence.Hash(b))
		return snap.Items, err
	}
	if len(items) == 0 {
		return items, nil
	}
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = item.ID
	}
	rows, err := s.Pool.Query(ctx, "SELECT evidence_id,first_seen_at FROM evidence_versions WHERE venue=$1 AND evidence_id=ANY($2)", s.Mode.Venue(), ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	first := map[string]int64{}
	for rows.Next() {
		var id string
		var observed int64
		if err = rows.Scan(&id, &observed); err != nil {
			return nil, err
		}
		first[id] = observed
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for i, item := range items {
		ms, ok := first[item.ID]
		if !ok || ms > n.FetchedAt {
			return nil, evidence.ErrCorrupt
		}
		items[i].FirstSeen = ms
	}
	return items, nil
}

package store

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// An article's first observation belongs to its exact URL and body version in one venue.
func indexNews(ctx context.Context, tx pgx.Tx, venue string, items []evidence.Item) error {
	for _, item := range items {
		_, err := tx.Exec(ctx, `INSERT INTO evidence_versions(venue,evidence_id,source,source_url,content_hash,first_seen_at)
		VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (venue,evidence_id) DO UPDATE SET
		first_seen_at=LEAST(evidence_versions.first_seen_at,EXCLUDED.first_seen_at)
		WHERE evidence_versions.first_seen_at>EXCLUDED.first_seen_at`, venue, item.ID, item.Source, item.URL, item.Hash, item.FirstSeen)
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

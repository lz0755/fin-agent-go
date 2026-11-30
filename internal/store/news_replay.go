package store

import (
	"context"
	"encoding/json/jsontext"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type NewsSnapshot struct {
	News  evidence.News
	Items []evidence.Item
}

// ReadNewsSnapshot verifies the immutable file and the version identities in
// PostgreSQL. Published snapshots retain their original first-observation times.
func (s Archive) ReadNewsSnapshot(ctx context.Context, id string) (NewsSnapshot, error) {
	_, raw, err := s.Read(ctx, "news", id)
	if err != nil {
		return NewsSnapshot{}, err
	}
	var n evidence.News
	if config.Decode(raw, &n) != nil || !jsontext.Value(n.Raw).IsValid() {
		return NewsSnapshot{}, evidence.ErrCorrupt
	}
	items, err := n.Items(s.Mode, n.FetchedAt)
	if err != nil {
		return NewsSnapshot{}, evidence.ErrCorrupt
	}
	if len(items) == 0 {
		return NewsSnapshot{n, items}, nil
	}
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = item.ID
	}
	rows, err := s.Pool.Query(ctx, `SELECT v.evidence_id,v.source,v.source_url,v.content_hash,
            COALESCE(CASE WHEN a.news_times_pinned THEN t.first_seen_at ELSE v.upgrade_first_seen_at END,0)
        FROM artifacts a JOIN evidence_versions v ON v.venue=a.venue
        LEFT JOIN news_observation_times t ON t.snapshot_id=a.id AND t.evidence_id=v.evidence_id
        WHERE a.id=$1 AND a.venue=$2 AND v.evidence_id=ANY($3)`, id, s.Mode.Venue(), ids)
	if err != nil {
		return NewsSnapshot{}, err
	}
	defer rows.Close()
	type version struct {
		source, url, hash string
		first             int64
	}
	indexed := make(map[string]version, len(items))
	for rows.Next() {
		var key string
		var v version
		if err := rows.Scan(&key, &v.source, &v.url, &v.hash, &v.first); err != nil {
			return NewsSnapshot{}, err
		}
		indexed[key] = v
	}
	if err := rows.Err(); err != nil {
		return NewsSnapshot{}, err
	}
	for i, item := range items {
		v, ok := indexed[item.ID]
		if !ok || v.source != item.Source || v.url != item.URL || v.hash != item.Hash || !evidence.ValidTime(v.first) || v.first > n.FetchedAt {
			return NewsSnapshot{}, evidence.ErrCorrupt
		}
		items[i].FirstSeen = v.first
	}
	return NewsSnapshot{n, items}, nil
}

// ImportNewsRecording reads only an explicitly named local capture. The
// original file, venue, hash and earliest observations are checked before copy.
func (s Archive) ImportNewsRecording(ctx context.Context, source Archive, id string) (Meta, error) {
	if s.Mode != config.Replay || source.Mode != config.Testnet {
		return Meta{}, evidence.ErrScope
	}
	snap, err := source.ReadNewsSnapshot(ctx, id)
	if err != nil {
		return Meta{}, err
	}
	n, err := snap.News.RecordingCopy(id)
	if err != nil {
		return Meta{}, err
	}
	return s.save(ctx, newsMeta(n, len(snap.Items)), n, snap.Items)
}

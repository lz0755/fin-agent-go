package tools

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type newsArgs struct {
	Query      string `json:"query"`
	TimeRange  string `json:"time_range"`
	MaxResults int    `json:"max_results"`
}
type newsItem struct {
	evidence.Item
	DateConfidence string `json:"date_confidence"`
}
type newsResult struct {
	SnapshotID string     `json:"snapshot_id"`
	Provenance string     `json:"provenance"`
	AsOf       int64      `json:"as_of"`
	Items      []newsItem `json:"items"`
}

// A date-only value represents the whole UTC day. A missing or unrecognized
// publication date is reported separately from the version's observation time.
func dateInterval(raw string) (int64, int64, bool) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UnixMilli(), t.UnixMilli(), true
	}
	if t, err := time.Parse(time.DateOnly, raw); err == nil {
		return t.UnixMilli(), t.AddDate(0, 0, 1).UnixMilli() - 1, true
	}
	return 0, 0, false
}

func (s *sources) news(ctx context.Context, p newsArgs) (newsResult, error) {
	if !validQuery(p.Query) {
		return newsResult{}, evidence.ErrInvalid
	}
	var id string
	for _, b := range s.scope.News {
		if b.Query == p.Query && b.TimeRange == p.TimeRange {
			id = b.SnapshotID
			break
		}
	}
	if id == "" {
		return newsResult{}, evidence.ErrMissing
	}
	_, raw, err := s.archive.Read(ctx, "news", id)
	if err != nil {
		return newsResult{}, err
	}
	var n evidence.News
	if jsonv2.Unmarshal(raw, &n, jsonv2.RejectUnknownMembers(true)) != nil {
		return newsResult{}, evidence.ErrCorrupt
	}
	if n.FetchedAt > s.scope.AsOf {
		return newsResult{}, evidence.ErrScope
	}
	since := s.scope.AsOf - windows[p.TimeRange]
	if n.FetchedAt < since {
		return newsResult{}, evidence.ErrStale
	}
	// Older fixtures have an explicit operator binding. Honor the provider's
	// echoed query as an additional identity check whenever it was recorded.
	var header struct {
		Query *string `json:"query"`
	}
	if json.Unmarshal(n.Raw, &header) != nil {
		return newsResult{}, evidence.ErrCorrupt
	}
	if header.Query != nil && *header.Query != p.Query {
		return newsResult{}, evidence.ErrScope
	}
	items, err := s.archive.NewsItems(ctx, n, s.scope.AsOf)
	if err != nil {
		return newsResult{}, err
	}
	out := newsResult{id, n.Class, s.scope.AsOf, []newsItem{}}
	for _, item := range items {
		if !evidence.ValidTime(item.FirstSeen) || item.FirstSeen > item.FetchedAt {
			return newsResult{}, evidence.ErrCorrupt
		}
		start, end, known := dateInterval(item.PublishedAt)
		update, _, updated := dateInterval(item.UpdatedAt)
		if updated && update > s.scope.AsOf || known && (end < since || start > s.scope.AsOf) {
			continue
		}
		confidence := "UNKNOWN"
		if known {
			confidence = "PROVIDER_REPORTED"
		} else if item.FirstSeen < since {
			continue
		}
		out.Items = append(out.Items, newsItem{item, confidence})
		if len(out.Items) == p.MaxResults {
			break
		}
	}
	return out, nil
}

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// The research purpose is server-owned. A fixture is never a contemporaneous recording.
const (
	Engineering        = "ENGINEERING_REPLAY"
	Historical         = "HISTORICAL_RESEARCH"
	PointInTime        = "POINT_IN_TIME"
	recordedGrade      = "RECORDED_AT_TIME"
	archiveGrade       = "ARCHIVE_BACKED"
	reconstructedGrade = "RECONSTRUCTED"
)

var (
	ErrEvidenceUse  = errors.New("EVIDENCE_USE_NOT_ALLOWED")
	ErrArchiveProof = errors.New("EVIDENCE_ARCHIVE_MISMATCH")
	ErrCitation     = errors.New("INVALID_EVIDENCE_CITATION")
	ErrReceipt      = errors.New("EVIDENCE_RECEIPT_MISMATCH")
)

type NewsRequest struct {
	Query      string `json:"query"`
	TimeRange  string `json:"time_range"`
	MaxResults int    `json:"max_results"`
}
type NewsItem struct {
	evidence.Item
	DateConfidence string `json:"date_confidence"`
}
type NewsBasis struct {
	SnapshotID       string `json:"snapshot_id"`
	ArchiveID        string `json:"archive_snapshot_id,omitempty"`
	BasisRecordingID string `json:"basis_recording_id,omitempty"`
	Provenance       string `json:"provenance"`
	Grade            string `json:"time_grade"`
	Use              string `json:"news_use"`
	AsOf             int64  `json:"as_of"`
	RetrievedAt      int64  `json:"retrieved_at"`
	AvailableAt      *int64 `json:"available_at"`
	Limitation       string `json:"source_limitation"`
}
type NewsReceipt struct {
	ID      string      `json:"receipt_id"`
	Request NewsRequest `json:"request"`
}
type NewsResult struct {
	NewsBasis
	Items   []NewsItem  `json:"items"`
	Receipt NewsReceipt `json:"receipt"`
}

// A date-only value represents the whole UTC day.
func dateInterval(raw string) (int64, int64, bool) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UnixMilli(), t.UnixMilli(), true
	}
	if t, err := time.Parse(time.DateOnly, raw); err == nil {
		return t.UnixMilli(), t.AddDate(0, 0, 1).UnixMilli() - 1, true
	}
	return 0, 0, false
}

func (s *sources) news(ctx context.Context, p NewsRequest) (NewsResult, error) {
	if !validQuery(p.Query) || windows[p.TimeRange] == 0 || p.MaxResults < 1 || p.MaxResults > 5 {
		return NewsResult{}, evidence.ErrInvalid
	}
	for _, binding := range s.scope.News {
		if binding.Query == p.Query && binding.TimeRange == p.TimeRange {
			return s.replayNews(ctx, binding, p)
		}
	}
	return NewsResult{}, evidence.ErrMissing
}

func readSearch(ctx context.Context, archive store.Archive, id, query string) (store.NewsSnapshot, error) {
	snap, err := archive.ReadNewsSnapshot(ctx, id)
	if err != nil {
		return snap, err
	}
	// Older fixtures omit the query. Their operator-supplied binding names the request.
	var header struct {
		Query *string `json:"query"`
	}
	if err = json.Unmarshal(snap.News.Raw, &header); err != nil {
		return snap, evidence.ErrCorrupt
	}
	if header.Query != nil && *header.Query != query {
		return snap, evidence.ErrScope
	}
	return snap, nil
}

func (s *sources) replayNews(ctx context.Context, b NewsBinding, p NewsRequest) (NewsResult, error) {
	main, err := readSearch(ctx, s.archive, b.SnapshotID, p.Query)
	if err != nil {
		return NewsResult{}, err
	}
	asOf := s.scope.AsOf
	use := s.scope.NewsUse
	if use == "" {
		use = Engineering
	}
	basis := NewsBasis{SnapshotID: b.SnapshotID, ArchiveID: b.ArchiveID, Provenance: main.News.Class, Grade: reconstructedGrade, Use: use, AsOf: asOf, RetrievedAt: main.News.FetchedAt,
		Limitation: "Only the provider-returned text is archived. Availability at the research cutoff is unproven."}
	source := main
	if b.ArchiveID != "" {
		if use == PointInTime {
			return NewsResult{}, ErrEvidenceUse
		}
		source, err = readSearch(ctx, s.archive, b.ArchiveID, p.Query)
		if err != nil {
			return NewsResult{}, err
		}
		if source.News.OriginID == "" || main.News.OriginID == "" || source.News.FetchedAt > asOf || source.News.FetchedAt >= main.News.FetchedAt {
			return NewsResult{}, ErrArchiveProof
		}
		basis.Grade = archiveGrade
	} else if main.News.FetchedAt > asOf {
		// Post-cutoff reconstruction requires an explicit engineering binding.
		if s.scope.NewsUse != Engineering {
			return NewsResult{}, evidence.ErrScope
		}
	} else if main.News.OriginID != "" {
		basis.Grade = recordedGrade
	}
	if basis.Grade != reconstructedGrade {
		basis.AvailableAt = new(source.News.FetchedAt)
		basis.BasisRecordingID = source.News.OriginID
		basis.Limitation = "Only the exact text returned by the provider is attested. The full publisher page is outside this recording."
	} else if use != Engineering {
		return NewsResult{}, ErrEvidenceUse
	}
	since := asOf - windows[p.TimeRange]
	if source.News.FetchedAt < since {
		return NewsResult{}, evidence.ErrStale
	}
	items, err := selectNews(source.Items, since, asOf, p.MaxResults)
	if err != nil {
		return NewsResult{}, err
	}
	if basis.Grade == archiveGrade {
		// The earlier recording supplies membership, order, dates and excerpts.
		// Later-only items and later changes to the provider metadata stay out.
		retrieved := make(map[string]bool, len(main.Items))
		for _, item := range main.Items {
			retrieved[item.ID] = true
		}
		for _, item := range items {
			if !retrieved[item.ID] {
				return NewsResult{}, ErrArchiveProof
			}
		}
	}
	out := NewsResult{NewsBasis: basis, Items: items}
	// A receipt binds the exact query, returned subset and deployment scope.
	// Its ID is computed while the receipt field is empty.
	raw, err := json.Marshal(struct {
		Version string
		Account string
		Venue   string
		Scope   Scope
		Request NewsRequest
		Result  NewsResult
	}{"news-receipt/v1", s.accounts.AccountID, s.archive.Mode.Venue(), s.scope, p, out})
	if err != nil {
		return NewsResult{}, err
	}
	out.Receipt = NewsReceipt{ID: evidence.Hash(raw), Request: p}
	return out, nil
}

func selectNews(items []evidence.Item, since, asOf int64, limit int) ([]NewsItem, error) {
	seen := make(map[string]evidence.Item, len(items))
	selected := make([]NewsItem, 0, min(limit, len(items)))
	for _, item := range items {
		if prior, ok := seen[item.ID]; ok {
			if item != prior {
				return nil, ErrArchiveProof
			}
			continue
		}
		seen[item.ID] = item
		start, end, known := dateInterval(item.PublishedAt)
		update, _, updated := dateInterval(item.UpdatedAt)
		if updated && update > asOf || known && (end < since || start > asOf) {
			continue
		}
		confidence := "PROVIDER_REPORTED"
		if !known {
			confidence = "UNKNOWN"
			if item.FirstSeen < since || item.FirstSeen > asOf {
				continue
			}
		}
		if len(selected) < limit {
			selected = append(selected, NewsItem{item, confidence})
		}
	}
	return selected, nil
}

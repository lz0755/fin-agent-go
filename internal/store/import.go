package store

import (
	"context"
	"encoding/json"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
)

type Fixture struct {
	AsOf         int64            `json:"as_of"`
	Dataset      evidence.Dataset `json:"dataset"`
	NewsResponse json.RawMessage  `json:"news_response"`
	Account      ledger.Snapshot  `json:"account"`
}
type ImportResult struct {
	Dataset string `json:"dataset_id"`
	News    string `json:"news_id"`
}

// Import replay data only. Each durable step is independently idempotent.
func (a Archive) Import(ctx context.Context, accounts Accounts, f Fixture) (ImportResult, error) {
	var out ImportResult
	if a.Mode != config.Replay || accounts.Mode != a.Mode {
		return out, evidence.ErrScope
	}
	if f.Dataset.AsOf != f.AsOf || f.Account.ObservedAt != f.AsOf {
		return out, evidence.ErrInvalid
	}
	n := evidence.News{Schema: "news/v1", Source: "tavily", Class: "fixture", Venue: a.Mode.Venue(), FirstSeen: f.AsOf, FetchedAt: f.AsOf, Raw: f.NewsResponse}
	if _, err := n.Items(a.Mode, f.AsOf); err != nil {
		return out, err
	}
	if _, err := f.Account.Value(a.Mode, f.AsOf); err != nil {
		return out, err
	}
	d, err := a.SaveDataset(ctx, f.Dataset)
	if err != nil {
		return out, err
	}
	news, err := a.SaveNews(ctx, n)
	if err != nil {
		return out, err
	}
	if len(f.Account.Quotes) == 0 {
		return out, evidence.ErrInvalid
	}
	if err = accounts.record(ctx, 0, f.Account, f.AsOf, false, f.Account.Quotes); err != nil {
		return out, err
	}
	return ImportResult{Dataset: d.ID, News: news.ID}, nil
}

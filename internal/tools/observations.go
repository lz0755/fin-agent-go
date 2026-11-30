package tools

import (
	"context"
	"crypto/rand"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"strings"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type sources struct {
	scope    Scope
	archive  store.Archive
	accounts store.Accounts
	socket   string
	slots    chan struct{}
}

type barsArgs struct {
	Symbol    string `json:"symbol"`
	Timeframe string `json:"timeframe"`
	Limit     int    `json:"limit"`
}
type barsResult struct {
	DatasetID string         `json:"dataset_id"`
	Venue     string         `json:"venue"`
	Symbol    string         `json:"symbol"`
	Timeframe string         `json:"timeframe"`
	AsOf      int64          `json:"dataset_as_of"`
	Rows      int            `json:"row_count"`
	First     int64          `json:"first_open_time"`
	Last      int64          `json:"last_close_time"`
	Quality   string         `json:"quality_status"`
	Preview   []evidence.Bar `json:"preview"`
}

func (s *sources) dataset(ctx context.Context, b BarBinding) (evidence.Dataset, error) {
	var d evidence.Dataset
	_, raw, err := s.archive.Read(ctx, "dataset", b.DatasetID)
	if err != nil {
		return d, err
	}
	if jsonv2.Unmarshal(raw, &d, jsonv2.RejectUnknownMembers(true)) != nil {
		return d, evidence.ErrCorrupt
	}
	if d.Symbol != s.scope.Symbol || d.Timeframe != "1h" || d.AsOf > s.scope.AsOf || len(d.Bars) != b.Limit {
		return d, evidence.ErrScope
	}
	if s.scope.AsOf-d.Bars[len(d.Bars)-1].CloseTime > evidence.HourMillis {
		return d, evidence.ErrStale
	}
	return d, nil
}

func (s *sources) bars(ctx context.Context, p barsArgs) (barsResult, error) {
	if p.Symbol != s.scope.Symbol {
		return barsResult{}, evidence.ErrScope
	}
	for _, b := range s.scope.Bars {
		if b.Limit != p.Limit {
			continue
		}
		d, err := s.dataset(ctx, b)
		if err != nil {
			return barsResult{}, err
		}
		n := len(d.Bars)
		return barsResult{
			DatasetID: b.DatasetID, Venue: d.Venue, Symbol: d.Symbol, Timeframe: d.Timeframe,
			AsOf: d.AsOf, Rows: n, First: d.Bars[0].OpenTime, Last: d.Bars[n-1].CloseTime,
			Quality: "OK", Preview: d.Bars[max(0, n-3):],
		}, nil
	}
	return barsResult{}, evidence.ErrMissing
}

type quoteArgs struct {
	Symbol string `json:"symbol"`
}

func (s *sources) quote(ctx context.Context, p quoteArgs) (evidence.Quote, error) {
	if p.Symbol != s.scope.Symbol {
		return evidence.Quote{}, evidence.ErrScope
	}
	return s.archive.RecordedQuote(ctx, p.Symbol, s.scope.QuoteReceivedAt, s.scope.AsOf)
}
func (s *sources) account(ctx context.Context, _ struct{}) (store.RecordedAccount, error) {
	return s.accounts.RecordedSnapshot(ctx, s.scope.AccountEpoch, s.scope.AccountObservedAt, s.scope.AsOf)
}

type indicatorArgs struct {
	DatasetID  string                     `json:"dataset_id"`
	ToolID     string                     `json:"tool_id"`
	Parameters map[string]json.RawMessage `json:"parameters,omitempty"`
}

type calculationFailure struct {
	job, run string
	cause    error
}

func (e *calculationFailure) Error() string { return e.cause.Error() }
func (e *calculationFailure) Unwrap() error { return e.cause }

func (s *sources) indicators(ctx context.Context, p indicatorArgs) (computeclient.Result, error) {
	if p.Parameters == nil {
		p.Parameters = map[string]json.RawMessage{}
	}
	if p.ToolID != analysis.FixedToolID || !analysis.ValidParameters(p.Parameters) {
		return computeclient.Result{}, evidence.ErrInvalid
	}
	for _, b := range s.scope.Bars {
		if b.DatasetID != p.DatasetID {
			continue
		}
		if _, err := s.dataset(ctx, b); err != nil {
			return computeclient.Result{}, err
		}
		// An independent attempt and receipt for every fixed calculation.
		job := s.scope.RunID[:min(32, len(s.scope.RunID))] + "-" + strings.ToLower(rand.Text())
		out, err := computeclient.CalculateWithParameters(ctx, s.socket, s.archive, job, p.DatasetID, p.Parameters)
		var failed *computeclient.Failure
		if errors.As(err, &failed) && failed.RunID != "" {
			return computeclient.Result{}, &calculationFailure{job: job, run: failed.RunID, cause: err}
		}
		return out, err
	}
	return computeclient.Result{}, evidence.ErrScope
}

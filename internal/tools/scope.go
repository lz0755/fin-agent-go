// Package tools exposes the five fixed research tools over frozen replay sources.
package tools

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const (
	ClosedBars = "market.get_closed_bars"
	Quote      = "market.get_quote"
	Search     = "news.search"
	Account    = "account.get_snapshot"
	Indicators = "analysis.compute_indicators"
)

type BarBinding struct {
	Limit     int    `json:"limit"`
	DatasetID string `json:"dataset_id"`
}
type NewsBinding struct {
	Query      string `json:"query"`
	TimeRange  string `json:"time_range"`
	SnapshotID string `json:"snapshot_id"`
	ArchiveID  string `json:"archive_snapshot_id,omitempty"`
}

// Scope is supplied by the research service or the local operator. It is never
// accepted from tool arguments, HTTP headers or an MCP session identifier.
type Scope struct {
	Schema            string        `json:"schema_version"`
	RunID             string        `json:"run_id"`
	Symbol            string        `json:"symbol"`
	AsOf              int64         `json:"as_of"`
	AccountEpoch      int64         `json:"account_epoch"`
	AccountObservedAt int64         `json:"account_observed_at"`
	QuoteReceivedAt   int64         `json:"quote_received_at"`
	Tools             []string      `json:"tools"`
	Bars              []BarBinding  `json:"bars"`
	News              []NewsBinding `json:"news"`
	NewsUse           string        `json:"news_use,omitempty"`
}

var ErrBinding = errors.New("INVALID_RESEARCH_BINDING")
var windows = map[string]int64{"day": 24 * evidence.HourMillis, "week": 7 * 24 * evidence.HourMillis, "month": 30 * 24 * evidence.HourMillis}

func validQuery(q string) bool {
	return q != "" && len(q) <= 256 && utf8.ValidString(q) && strings.TrimSpace(q) == q && strings.IndexFunc(q, unicode.IsControl) < 0
}

func ReadScope(r io.Reader) (Scope, error) {
	const max = 32 << 10
	b, err := io.ReadAll(io.LimitReader(r, max+1))
	var s Scope
	if err != nil || len(b) > max || !jsontext.Value(b).IsValid() || jsonv2.Unmarshal(b, &s, jsonv2.RejectUnknownMembers(true)) != nil {
		return s, ErrBinding
	}
	return s, s.validate()
}

func (s Scope) validate() error {
	if s.Schema != "research-tools/v1" || !config.ValidIdentifier(s.RunID) || !evidence.Symbol(s.Symbol) || !evidence.ValidTime(s.AsOf) ||
		(s.NewsUse != "" && s.NewsUse != Engineering && s.NewsUse != Historical && s.NewsUse != PointInTime) || len(s.Tools) == 0 || len(s.Tools) > 5 || len(s.Bars) > 32 || len(s.News) > 32 {
		return ErrBinding
	}
	seen := map[string]bool{}
	for _, tool := range s.Tools {
		switch tool {
		case ClosedBars, Quote, Search, Account, Indicators:
		default:
			return ErrBinding
		}
		if seen[tool] {
			return ErrBinding
		}
		seen[tool] = true
	}
	if seen[Account] && (s.AccountEpoch < 1 || !evidence.ValidTime(s.AccountObservedAt) || s.AccountObservedAt > s.AsOf) ||
		seen[Quote] && (!evidence.ValidTime(s.QuoteReceivedAt) || s.QuoteReceivedAt > s.AsOf) {
		return ErrBinding
	}
	limits := map[int]bool{}
	ids := map[string]bool{}
	for _, b := range s.Bars {
		if b.Limit < 1 || b.Limit > 10000 || limits[b.Limit] || !evidence.DigestPattern.MatchString(b.DatasetID) || ids[b.DatasetID] {
			return ErrBinding
		}
		limits[b.Limit], ids[b.DatasetID] = true, true
	}
	searches := map[[2]string]bool{}
	for _, n := range s.News {
		key := [2]string{n.Query, n.TimeRange}
		if !validQuery(n.Query) || windows[n.TimeRange] == 0 || searches[key] || !evidence.DigestPattern.MatchString(n.SnapshotID) ||
			n.ArchiveID != "" && (!evidence.DigestPattern.MatchString(n.ArchiveID) || n.ArchiveID == n.SnapshotID) {
			return ErrBinding
		}
		searches[key] = true
	}
	return nil
}

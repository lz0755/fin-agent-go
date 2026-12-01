package tools

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/shopspring/decimal"
)

// Observation is written only by the MCP client after a dispatch.
type Observation struct {
	CallID    string          `json:"tool_call_id"`
	Arguments json.RawMessage `json:"arguments"`
	Result    json.RawMessage `json:"result,omitempty"`
	Receipt   *NewsReceipt    `json:"news_receipt,omitempty"`
	Job       string          `json:"compute_job_id,omitempty"`
	Attempt   string          `json:"compute_run_id,omitempty"`
}
type Measurement struct {
	CallID     string `json:"tool_call_id"`
	Field      string `json:"field"`
	Value      string `json:"value"`
	Unit       string `json:"unit"`
	Subject    string `json:"subject"`
	ObservedAt int64  `json:"observed_at"`
}
type VerifiedObservation struct {
	CallID   string        `json:"tool_call_id"`
	Tool     string        `json:"tool"`
	SourceID string        `json:"source_id"`
	Job      string        `json:"job_id,omitempty"`
	Attempt  string        `json:"compute_run_id,omitempty"`
	Quality  string        `json:"quality"`
	Warnings []string      `json:"warnings,omitempty"`
	Facts    []Measurement `json:"facts"`
	News     *NewsResult   `json:"news,omitempty"`
}

var ErrObservation = errors.New("RESEARCH_OBSERVATION_MISMATCH")
var observationID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func (o *VerifiedObservation) add(field, value, unit, subject string, at int64) {
	o.Facts = append(o.Facts, Measurement{o.CallID, field, value, unit, subject, at})
}
func readArgs(in json.RawMessage, out any) error {
	if len(in) > MaxArguments || jsontext.Value(in).Kind() != '{' || jsonv2.Unmarshal(in, out, jsonv2.RejectUnknownMembers(true)) != nil {
		return ErrObservation
	}
	return nil
}
func matchResult(ctx context.Context, archive store.Archive, raw json.RawMessage, value any) (string, error) {
	want, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	if !jsontext.Value(raw).IsValid() {
		return "", ErrObservation
	}
	// jsonb compares exact decimals and permits equivalent spellings after
	// persistence. Passing recorded values through float64 would lose digits.
	var equal bool
	if err := archive.Pool.QueryRow(ctx, "SELECT $1::jsonb = $2::jsonb", want, []byte(raw)).Scan(&equal); err != nil {
		return "", err
	}
	if !equal {
		return "", ErrObservation
	}
	canonical := jsontext.Value(want)
	if err := canonical.Canonicalize(jsontext.CanonicalizeRawInts(false)); err != nil {
		return "", err
	}
	return evidence.Hash(canonical), nil
}

// VerifyObservation rebuilds reads at their original bound time. For a fixed
// calculation it reads the recorded clean attempt, never the executor socket.
func VerifyObservation(ctx context.Context, archive store.Archive, accounts store.Accounts, scope Scope, name string, obs Observation) (VerifiedObservation, error) {
	o := VerifiedObservation{CallID: obs.CallID, Tool: name, Quality: "OK", Facts: []Measurement{}}
	if err := scope.validate(); err != nil {
		return o, err
	}
	if archive.Mode != config.Replay || accounts.Mode != archive.Mode || accounts.Pool != archive.Pool || !config.ValidIdentifier(accounts.AccountID) || !slices.Contains(scope.Tools, name) {
		return o, evidence.ErrScope
	}
	if !observationID.MatchString(obs.CallID) || len(obs.Result) > MaxResult*2 || (name != Search && obs.Receipt != nil) || (name != Indicators && (obs.Job != "" || obs.Attempt != "")) {
		return o, ErrObservation
	}
	s := sources{scope: scope, archive: archive, accounts: accounts}
	base := strings.TrimSuffix(scope.Symbol, "USDT")
	priceUnit := "USDT/" + base
	var expected any
	switch name {
	case Quote:
		var p quoteArgs
		if err := readArgs(obs.Arguments, &p); err != nil {
			return o, err
		}
		q, err := s.quote(ctx, p)
		if err != nil {
			return o, err
		}
		expected = q
		o.add("bid", q.Bid, priceUnit, q.Symbol, q.ReceivedAt)
		o.add("ask", q.Ask, priceUnit, q.Symbol, q.ReceivedAt)
		o.add("bid_qty", q.BidQty, base, q.Symbol, q.ReceivedAt)
		o.add("ask_qty", q.AskQty, base, q.Symbol, q.ReceivedAt)
	case ClosedBars:
		var p barsArgs
		if err := readArgs(obs.Arguments, &p); err != nil || p.Timeframe != "1h" {
			return o, ErrObservation
		}
		b, err := s.bars(ctx, p)
		if err != nil {
			return o, err
		}
		expected = b
		o.SourceID = b.DatasetID
		o.add("row_count", strconv.Itoa(b.Rows), "bars", b.Symbol, b.Last)
		o.add("close", b.Preview[len(b.Preview)-1].Close, priceUnit, b.Symbol, b.Last)
	case Account:
		if err := readArgs(obs.Arguments, &struct{}{}); err != nil {
			return o, err
		}
		a, err := s.account(ctx, struct{}{})
		if err != nil {
			return o, err
		}
		expected = a
		o.add("managed_nav", a.NAV, "USDT", a.Account, a.ObservedAt)
	case Search:
		var p NewsRequest
		if err := readArgs(obs.Arguments, &p); err != nil {
			return o, err
		}
		n, err := s.news(ctx, p)
		if err != nil {
			return o, err
		}
		if obs.Receipt == nil || *obs.Receipt != n.Receipt {
			return o, ErrReceipt
		}
		expected = n
		o.News = &n
		o.SourceID = n.SnapshotID
	case Indicators:
		v, err := s.recordedIndicators(ctx, obs)
		if err != nil {
			return o, err
		}
		expected = v
		o.SourceID = v.Indicators.DatasetID
		o.Job = v.JobID
		o.Attempt = v.RunID
		i := v.Indicators
		o.Quality = i.Quality
		o.Warnings = i.Warnings
		add := func(name string, value float64, unit string) {
			o.add(name, decimal.NewFromFloat(value).String(), unit, i.Window.Symbol, i.Window.LastClose)
		}
		if i.Metrics.RSI != nil {
			add("rsi_14", *i.Metrics.RSI, "points")
		}
		if b := i.Metrics.Bollinger; b != nil {
			add("bollinger_middle", b.Middle, priceUnit)
			add("bollinger_upper", b.Upper, priceUnit)
			add("bollinger_lower", b.Lower, priceUnit)
		}
		if i.Metrics.Volatility != nil {
			add("log_return_volatility_20", *i.Metrics.Volatility, "ratio")
		}
	default:
		return o, evidence.ErrScope
	}
	hash, err := matchResult(ctx, archive, obs.Result, expected)
	if err != nil {
		return VerifiedObservation{}, err
	}
	if o.SourceID == "" {
		o.SourceID = hash
	}
	return o, nil
}
func (s *sources) recordedIndicators(ctx context.Context, obs Observation) (computeclient.Result, error) {
	var out computeclient.Result
	var p indicatorArgs
	prefix := s.scope.RunID[:min(32, len(s.scope.RunID))] + "-"
	if err := readArgs(obs.Arguments, &p); err != nil {
		return out, err
	}
	if p.Parameters == nil {
		p.Parameters = map[string]json.RawMessage{}
	}
	if p.ToolID != analysis.FixedToolID || !analysis.ValidParameters(p.Parameters) ||
		!config.ValidIdentifier(obs.Job) || !strings.HasPrefix(obs.Job, prefix) || len(obs.Attempt) != 32 {
		return out, ErrObservation
	}
	pos := slices.IndexFunc(s.scope.Bars, func(b BarBinding) bool { return b.DatasetID == p.DatasetID })
	if pos < 0 {
		return out, evidence.ErrScope
	}
	d, err := s.dataset(ctx, s.scope.Bars[pos])
	if err != nil {
		return out, err
	}
	var raw []byte
	var hash string
	var rows int
	err = s.archive.Pool.QueryRow(ctx, `SELECT result,input_sha256,input_rows FROM calculation_jobs
		WHERE job_id=$1 AND run_id=$2 AND dataset_id=$3 AND tool_id=$4
		AND state='SUCCEEDED' AND cleanup_status='CLEAN' AND container_absent`, obs.Job, obs.Attempt, p.DatasetID, p.ToolID).Scan(&raw, &hash, &rows)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrObservation
	}
	if err != nil {
		return out, err
	}
	if rows != len(d.Bars) {
		return out, ErrObservation
	}
	v, err := analysis.DecodeMountedIndicators(raw, p.DatasetID, hash, d)
	if err != nil {
		return out, err
	}
	return computeclient.Result{JobID: obs.Job, RunID: obs.Attempt, Indicators: v}, nil
}

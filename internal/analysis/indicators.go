// Package analysis validates the results of fixed computations over archived market data.
package analysis

import (
	_ "embed"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const MaxResultBytes = 256 << 10

var ErrIndicatorResult = errors.New("INVALID_INDICATOR_RESULT")

//go:embed indicators-v1.schema.json
var indicatorSchema []byte

// ResultSchema returns an independent copy of the installed indicator contract.
func ResultSchema() (*jsonschema.Schema, error) {
	var schema jsonschema.Schema
	err := json.Unmarshal(indicatorSchema, &schema)
	return &schema, err
}

var resolvedSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	schema, err := ResultSchema()
	if err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
})

type Bands struct {
	Middle float64 `json:"middle"`
	Upper  float64 `json:"upper"`
	Lower  float64 `json:"lower"`
}
type Metrics struct {
	RSI        *float64 `json:"rsi_14"`
	Bollinger  *Bands   `json:"bollinger_20"`
	Volatility *float64 `json:"log_return_volatility_20"`
}
type Window struct {
	Venue     string `json:"venue"`
	Symbol    string `json:"symbol"`
	Timeframe string `json:"timeframe"`
	AsOf      int64  `json:"as_of"`
	FirstOpen int64  `json:"first_open_time"`
	LastClose int64  `json:"last_close_time"`
	Rows      int    `json:"row_count"`
}
type Indicators struct {
	DatasetID  string          `json:"dataset_id"`
	InputHash  string          `json:"input_sha256"`
	Version    string          `json:"tool_version"`
	Parameters json.RawMessage `json:"parameters"`
	Window     Window          `json:"data_window"`
	Metrics    Metrics         `json:"metrics"`
	Quality    string          `json:"quality_status"`
	Warnings   []string        `json:"warnings"`
}

// DecodeIndicators binds a result to the independently verified archive identity and time window.
func DecodeIndicators(raw []byte, id string, d evidence.Dataset) (Indicators, error) {
	return DecodeMountedIndicators(raw, id, id, d)
}

// DecodeMountedIndicators binds the archive and the exact bytes handed to the container.
func DecodeMountedIndicators(raw []byte, id, inputHash string, d evidence.Dataset) (Indicators, error) {
	n := len(d.Bars)
	if len(raw) > MaxResultBytes || !evidence.DigestPattern.MatchString(id) || !evidence.DigestPattern.MatchString(inputHash) || n == 0 || !jsontext.Value(raw).IsValid() {
		return Indicators{}, ErrIndicatorResult
	}
	schema, err := resolvedSchema()
	if err != nil {
		return Indicators{}, err
	}
	var doc any
	if err = json.Unmarshal(raw, &doc); err != nil {
		return Indicators{}, ErrIndicatorResult
	}
	if err = schema.Validate(doc); err != nil {
		return Indicators{}, fmt.Errorf("%w: schema", ErrIndicatorResult)
	}
	var r Indicators
	if err = json.Unmarshal(raw, &r); err != nil {
		return Indicators{}, ErrIndicatorResult
	}
	wanted := Window{Venue: d.Venue, Symbol: d.Symbol, Timeframe: d.Timeframe, AsOf: d.AsOf, FirstOpen: d.Bars[0].OpenTime, LastClose: d.Bars[n-1].CloseTime, Rows: n}
	if r.DatasetID != id || r.InputHash != inputHash || r.Window != wanted {
		return Indicators{}, fmt.Errorf("%w: input binding", ErrIndicatorResult)
	}
	var warnings []string
	if n < 15 {
		warnings = append(warnings, "RSI_NEEDS_15_CLOSES")
	}
	if n < 20 {
		warnings = append(warnings, "BOLLINGER_NEEDS_20_CLOSES")
	}
	if n < 21 {
		warnings = append(warnings, "VOLATILITY_NEEDS_21_CLOSES")
	}
	m := r.Metrics
	if (m.RSI == nil) != (n < 15) || (m.Bollinger == nil) != (n < 20) || (m.Volatility == nil) != (n < 21) ||
		!slices.Equal(r.Warnings, warnings) || (r.Quality == "OK") != (len(warnings) == 0) {
		return Indicators{}, fmt.Errorf("%w: warm-up", ErrIndicatorResult)
	}
	if b := m.Bollinger; b != nil && (b.Lower > b.Middle || b.Middle > b.Upper) {
		return Indicators{}, fmt.Errorf("%w: band order", ErrIndicatorResult)
	}
	return r, nil
}

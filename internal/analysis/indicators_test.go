package analysis

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/evidence"
)

func TestIndicatorResultContract(t *testing.T) {
	first := int64(1735689600000)
	d := evidence.Dataset{Schema: "bars/v1", Venue: "fixture_spot", Symbol: "BTCUSDT", Timeframe: "1h", AsOf: first + 21*evidence.HourMillis}
	for i := range 21 {
		stamp := first + int64(i)*evidence.HourMillis
		d.Bars = append(d.Bars, evidence.Bar{OpenTime: stamp, CloseTime: stamp + evidence.HourMillis - 1, Open: "10", High: "10", Low: "10", Close: "10", Volume: "0"})
	}
	dataset, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	id := evidence.Hash(dataset)
	valid := map[string]any{
		"dataset_id": id, "input_sha256": id, "tool_version": "fixed-indicators/v1",
		"parameters":     map[string]any{"rsi_period": 14, "bollinger_period": 20, "bollinger_ddof": 0, "bollinger_multiplier": 2, "volatility_period": 20, "volatility_ddof": 1, "annualized": false},
		"data_window":    Window{Venue: d.Venue, Symbol: d.Symbol, Timeframe: d.Timeframe, AsOf: d.AsOf, FirstOpen: first, LastClose: d.AsOf - 1, Rows: 21},
		"metrics":        map[string]any{"rsi_14": 50, "bollinger_20": Bands{10, 10, 10}, "log_return_volatility_20": 0},
		"quality_status": "OK", "warnings": []string{},
	}
	data, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeIndicators(data, id, d); err != nil {
		t.Fatal(err)
	}
	edits := map[string]func(map[string]any){
		"hash":    func(v map[string]any) { v["input_sha256"] = strings.Repeat("f", 64) },
		"dataset": func(v map[string]any) { v["dataset_id"] = strings.Repeat("e", 64) },
		"version": func(v map[string]any) { v["tool_version"] = "other/v1" },
		"cutoff":  func(v map[string]any) { v["data_window"].(map[string]any)["as_of"] = d.AsOf + 1 },
		"symbol":  func(v map[string]any) { v["data_window"].(map[string]any)["symbol"] = "ETHUSDT" },
		"source":  func(v map[string]any) { v["data_window"].(map[string]any)["venue"] = "binance_spot_testnet" },
		"left_boundary": func(v map[string]any) {
			v["data_window"].(map[string]any)["first_open_time"] = first + evidence.HourMillis
		},
		"rows":                func(v map[string]any) { v["data_window"].(map[string]any)["row_count"] = 22 },
		"unexpected_field":    func(v map[string]any) { v["extra"] = 1 },
		"missing_metric":      func(v map[string]any) { delete(v["metrics"].(map[string]any), "rsi_14") },
		"unexpected_null":     func(v map[string]any) { v["metrics"].(map[string]any)["rsi_14"] = nil },
		"rsi_range":           func(v map[string]any) { v["metrics"].(map[string]any)["rsi_14"] = 100.01 },
		"negative_volatility": func(v map[string]any) { v["metrics"].(map[string]any)["log_return_volatility_20"] = -0.01 },
		"annualized":          func(v map[string]any) { v["parameters"].(map[string]any)["annualized"] = true },
		"wrong_denominator":   func(v map[string]any) { v["parameters"].(map[string]any)["bollinger_ddof"] = 1 },
		"inverted_bands":      func(v map[string]any) { v["metrics"].(map[string]any)["bollinger_20"].(map[string]any)["lower"] = 11 },
		"quality":             func(v map[string]any) { v["quality_status"] = "INSUFFICIENT_HISTORY" },
		"warning":             func(v map[string]any) { v["warnings"] = []string{"RSI_NEEDS_15_CLOSES"} },
	}
	for name, edit := range edits {
		t.Run(name, func(t *testing.T) {
			var v map[string]any
			if err := json.Unmarshal(data, &v); err != nil {
				t.Fatal(err)
			}
			edit(v)
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = DecodeIndicators(raw, id, d); !errors.Is(err, ErrIndicatorResult) {
				t.Fatal(err)
			}
		})
	}
	for name, raw := range map[string][]byte{
		"trailing_value": append(bytes.Clone(data), '0'),
		"duplicate_key":  bytes.Replace(data, []byte(`"rsi_14":50`), []byte(`"rsi_14":0,"rsi_14":50`), 1),
		"nonfinite":      bytes.Replace(data, []byte(`"rsi_14":50`), []byte(`"rsi_14":NaN`), 1),
		"oversized":      bytes.Repeat([]byte("x"), MaxResultBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeIndicators(raw, id, d); !errors.Is(err, ErrIndicatorResult) {
				t.Fatal(err)
			}
		})
	}
}

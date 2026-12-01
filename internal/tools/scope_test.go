package tools

import (
	"errors"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestResearchScopeManifest(t *testing.T) {
	const raw = `{"schema_version":"research-tools/v1","run_id":"one","symbol":"BTCUSDT","as_of":1795168801000,"tools":["market.get_closed_bars"],"bars":[{"limit":24,"dataset_id":"ID"}]}`
	valid := strings.Replace(raw, "ID", strings.Repeat("a", 64), 1)
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"market-only role", valid, true},
		{"unrecognized setting", strings.Replace(valid, `"symbol"`, `"source_url":"other","symbol"`, 1), false},
		{"duplicate key", strings.Replace(valid, `"as_of"`, `"as_of":10,"as_of"`, 1), false},
		{"tool outside registry", strings.Replace(valid, ClosedBars, "order.submit", 1), false},
		{"repeated tool", strings.Replace(valid, `"market.get_closed_bars"`, `"market.get_closed_bars","market.get_closed_bars"`, 1), false},
		{"missing account binding", strings.Replace(valid, ClosedBars, Account, 1), false},
		{"oversized binding", valid + strings.Repeat(" ", 32<<10), false},
		{"missing quote instant", strings.Replace(valid, ClosedBars, Quote, 1), false},
		{"unbounded window", strings.Replace(valid, "24,", "10001,", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadScope(strings.NewReader(tc.body))
			if tc.ok != (err == nil) {
				t.Fatal(err)
			}
		})
	}
	scope, err := ReadScope(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	scope.Bars = append(scope.Bars, scope.Bars[0])
	if err = scope.validate(); !errors.Is(err, ErrBinding) {
		t.Fatal("ambiguous dataset binding", err)
	}
	scope.Bars = scope.Bars[:1]
	scope.News = []NewsBinding{{Query: "q", TimeRange: "day", SnapshotID: strings.Repeat("b", 64)}, {Query: "q", TimeRange: "day", SnapshotID: strings.Repeat("c", 64)}}
	if err = scope.validate(); !errors.Is(err, ErrBinding) {
		t.Fatal("ambiguous query binding", err)
	}
	scope.News = nil
	_, err = NewServer(store.Archive{Mode: config.Testnet}, store.Accounts{Mode: config.Testnet, AccountID: "demo"}, scope, "")
	if !errors.Is(err, evidence.ErrScope) {
		t.Fatal("offline service accepted another environment", err)
	}
	scope.Tools = []string{Indicators}
	_, err = NewServer(store.Archive{Mode: config.Replay}, store.Accounts{Mode: config.Replay, AccountID: "demo"}, scope, "relative.sock")
	if !errors.Is(err, evidence.ErrScope) {
		t.Fatal("relative worker socket", err)
	}
}

func TestResearchPublicationPrecision(t *testing.T) {
	lo, hi, known := dateInterval("2026-11-20")
	if !known || hi-lo != 24*evidence.HourMillis-1 {
		t.Fatal(lo, hi, known)
	}
	l, h, k := dateInterval("2026-11-20T01:00:00+01:00")
	if !k || l != lo || h != lo {
		t.Fatal(l, h, k)
	}
	for _, s := range []string{"", "undated", "2026-11-31"} {
		if _, _, ok := dateInterval(s); ok {
			t.Fatal(s)
		}
	}
}

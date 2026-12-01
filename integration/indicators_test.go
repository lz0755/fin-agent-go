//go:build integration

package integration

import (
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/shopspring/decimal"
)

type indicatorSeries struct {
	Name    string   `json:"name"`
	Symbol  string   `json:"symbol"`
	Closes  []string `json:"closes"`
	Windows []int    `json:"windows"`
}
type frozenIndicator struct {
	ID       string           `json:"dataset_id"`
	Metrics  analysis.Metrics `json:"metrics"`
	Quality  string           `json:"quality_status"`
	Warnings []string         `json:"warnings"`
}

func indicatorBars(t *testing.T, start int64, s indicatorSeries, n int) evidence.Dataset {
	t.Helper()
	if n < 1 || n > len(s.Closes) {
		t.Fatalf("bad reference prefix %d", n)
	}
	d := evidence.Dataset{Schema: "bars/v1", Venue: config.Replay.Venue(), Symbol: s.Symbol, Timeframe: "1h", AsOf: start + int64(n)*evidence.HourMillis}
	open := s.Closes[0]
	for i, closePrice := range s.Closes[:n] {
		opening, err := decimal.NewFromString(open)
		if err != nil {
			t.Fatal(err)
		}
		closing, err := decimal.NewFromString(closePrice)
		if err != nil {
			t.Fatal(err)
		}
		low, high := open, closePrice
		if opening.GreaterThan(closing) {
			low, high = closePrice, open
		}
		stamp := start + int64(i)*evidence.HourMillis
		d.Bars = append(d.Bars, evidence.Bar{OpenTime: stamp, CloseTime: stamp + evidence.HourMillis - 1, Open: open, High: high, Low: low, Close: closePrice, Volume: "1.5"})
		open = closePrice
	}
	return d
}

func indicatorCommand(ctx context.Context, dsn, cfg, id string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "../bin/capability", "compute-indicators", cfg, id)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "DOCKER_HOST=" + os.Getenv("DOCKER_HOST"), "FIN_DATABASE_URL=" + dsn, "GORACE=atexit_sleep_ms=0"}
	return cmd
}

func loadIndicators(t *testing.T, dsn, cfg, id string, d evidence.Dataset) (analysis.Indicators, []byte) {
	t.Helper()
	raw, err := indicatorCommand(t.Context(), dsn, cfg, id).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("probe: %v: %s", err, exit.Stderr)
		}
		t.Fatal(err)
	}
	got, err := analysis.DecodeIndicators(raw, id, d)
	if err != nil {
		t.Fatal(err)
	}
	return got, raw
}

func checkIndicatorValue(t *testing.T, name string, got, want *float64) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Errorf("%s=%g; expected null", name, *got)
		}
		return
	}
	if got == nil {
		t.Errorf("%s null; expected %g", name, *want)
		return
	}
	tolerance := math.Max(1e-8, 1e-8*math.Max(math.Abs(*got), math.Abs(*want)))
	if math.IsNaN(*got) || math.IsInf(*got, 0) || math.Abs(*got-*want) > tolerance {
		t.Errorf("%s=%.17g; expected %.17g (tolerance %g)", name, *got, *want, tolerance)
	}
}

func TestFixedIndicatorsA16ArchiveToImage(t *testing.T) {
	db, dsn := recoveryDatabase(t)
	a, _, _ := setupOn(t, db)
	cfg := recoveryConfig(t, "numerical-probe", a.Dir)
	var input struct {
		Start  int64             `json:"start_open"`
		Series []indicatorSeries `json:"series"`
	}
	var gold map[string]frozenIndicator
	for name, dest := range map[string]any{"indicators-v1.json": &input, "indicators-v1.expected.json": &gold} {
		raw, err := os.ReadFile(filepath.Join("..", "evals", "fixtures", name))
		if err != nil {
			t.Fatal(err)
		}
		if err = config.Decode(raw, dest); err != nil {
			t.Fatal(err)
		}
	}
	// Each prefix uses a new container. Limit the numerical suite to two concurrent jobs.
	permits := make(chan struct{}, 2)
	seen := map[string]bool{}
	for _, s := range input.Series {
		for _, n := range s.Windows {
			key := s.Name + "/" + strconv.Itoa(n)
			want, ok := gold[key]
			if !ok || seen[key] {
				t.Fatal("missing or repeated reference", key)
			}
			seen[key] = true
			t.Run(key, func(t *testing.T) {
				t.Parallel()
				permits <- struct{}{}
				defer func() { <-permits }()
				d := indicatorBars(t, input.Start, s, n)
				meta, err := a.SaveDataset(t.Context(), d)
				if err != nil || meta.ID != want.ID || meta.SHA256 != want.ID {
					t.Fatal(meta, want.ID, err)
				}
				got, raw := loadIndicators(t, dsn, cfg, meta.ID, d)
				if got.Quality != want.Quality || !slices.Equal(got.Warnings, want.Warnings) {
					t.Fatal(got.Quality, got.Warnings, want)
				}
				checkIndicatorValue(t, "RSI", got.Metrics.RSI, want.Metrics.RSI)
				checkIndicatorValue(t, "volatility", got.Metrics.Volatility, want.Metrics.Volatility)
				gb, wb := got.Metrics.Bollinger, want.Metrics.Bollinger
				if (gb == nil) != (wb == nil) {
					t.Fatalf("bands=%v, expected %v", gb, wb)
				}
				if wb != nil {
					checkIndicatorValue(t, "middle", &gb.Middle, &wb.Middle)
					checkIndicatorValue(t, "upper", &gb.Upper, &wb.Upper)
					checkIndicatorValue(t, "lower", &gb.Lower, &wb.Lower)
				}
				if s.Name == "small_ticks" && n >= 21 && *got.Metrics.Volatility <= 0 {
					t.Fatal("nonzero archived changes lost")
				}
				if key == "mixed/48" {
					_, repeat := loadIndicators(t, dsn, cfg, meta.ID, d)
					if !bytes.Equal(raw, repeat) {
						t.Fatal("new process returned different result")
					}
					t.Logf("repeat_bytes_equal=true result=%s", bytes.TrimSpace(raw))
				}
			})
		}
	}
	if len(seen) != 30 || len(gold) != 30 || len(input.Series) != 7 {
		t.Fatal(len(seen), len(gold), len(input.Series))
	}
	t.Log("reference_series=7 archive_windows=30 repeat_runs=1 atol=1e-8 rtol=1e-8")
}

func TestFixedIndicatorsMaximumWindow(t *testing.T) {
	db, dsn := recoveryDatabase(t)
	a, _, _ := setupOn(t, db)
	cfg := recoveryConfig(t, "max-window", a.Dir)
	s := indicatorSeries{Symbol: "ETHUSDT", Closes: make([]string, 10000)}
	for i := range s.Closes {
		s.Closes[i] = "100.01"
	}
	s.Closes[0] = "100"
	d := indicatorBars(t, 1735689600000, s, len(s.Closes))
	m, err := a.SaveDataset(t.Context(), d)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := loadIndicators(t, dsn, cfg, m.ID, d)
	if got.Quality != "OK" || *got.Metrics.RSI != 100 || *got.Metrics.Volatility != 0 || *got.Metrics.Bollinger != (analysis.Bands{Middle: 100.01, Upper: 100.01, Lower: 100.01}) {
		t.Fatal(got)
	}
	t.Log("max_rows=10000 historical_up_move_RSI=100 flat_tail_bands=100.01 volatility=0")
}

func TestFixedIndicatorsArchiveBoundary(t *testing.T) {
	db, dsn := recoveryDatabase(t)
	a, _, fx := setupOn(t, db)
	cfg := recoveryConfig(t, "archive-binding", a.Dir)
	ctx := t.Context()
	var ids store.ImportResult
	cliJSON(t, recoveryCommand(ctx, dsn, cfg, "import-fixture", "../evals/fixtures/replay-v1.json"), &ids, "")
	if ids.Dataset != "922d561dc5cdc5389e670e1a64a28e76cde03c8324dfa434eaba8c37bbcded2d" {
		t.Fatal(ids.Dataset)
	}
	got, _ := loadIndicators(t, dsn, cfg, ids.Dataset, fx.Dataset)
	if got.Quality != "OK" || *got.Metrics.RSI != 100 || got.Metrics.Bollinger.Middle != 59990.5 || *got.Metrics.Volatility <= 0 {
		t.Fatal(got)
	}
	t.Logf("existing M1 archive rows=%d id=%s RSI=%g middle=%g volatility=%.17g", got.Window.Rows, got.DatasetID, *got.Metrics.RSI, got.Metrics.Bollinger.Middle, *got.Metrics.Volatility)
	reject := func(id, code string) {
		t.Helper()
		// The archive must fail before the probe even needs a working Docker daemon.
		cmd := indicatorCommand(ctx, dsn, cfg, id)
		for i, v := range cmd.Env {
			if strings.HasPrefix(v, "DOCKER_HOST=") {
				cmd.Env[i] = "DOCKER_HOST=unix:///absent-probe.sock"
			}
			if strings.HasPrefix(v, "PATH=") {
				cmd.Env[i] = "PATH=" + t.TempDir()
			}
		}
		raw, err := cmd.Output()
		var failure *exec.ExitError
		if len(raw) != 0 || !errors.As(err, &failure) || !strings.Contains(string(failure.Stderr), code) {
			t.Fatalf("expected %s, stdout=%q error=%v", code, raw, err)
		}
	}
	reject("not-a-dataset", evidence.ErrInvalid.Error())
	reject(strings.Repeat("0", 64), evidence.ErrMissing.Error())
	foreign := a
	foreign.Mode = config.Testnet
	d := fx.Dataset
	d.Venue = config.Testnet.Venue()
	other, err := foreign.SaveDataset(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	reject(other.ID, evidence.ErrMissing.Error())
	path := filepath.Join(a.Dir, ids.Dataset+".json")
	if err = os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	reject(ids.Dataset, evidence.ErrCorrupt.Error())
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	reject(ids.Dataset, evidence.ErrMissing.Error())
	t.Log("invalid ID, wrong venue, absent index, corrupt file and missing bytes rejected before calculation")
}

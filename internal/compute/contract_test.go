package compute

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/parquet-go/parquet-go"
)

func TestFixedJobRequest(t *testing.T) {
	valid := `{"job_id":"research_1","dataset_id":"` + strings.Repeat("a", 64) + `","tool_id":"fixed-indicators/v1","parameters":{},"deadline":"2026-12-01T00:00:00Z"}`
	for name, tc := range map[string]struct {
		raw string
		ok  bool
	}{
		"defaults":                  {valid, true},
		"explicit fixed parameters": {strings.Replace(valid, "{}", `{"rsi_period":14,"annualized":false}`, 1), true},
		"unknown field":             {strings.Replace(valid, `"parameters"`, `"input_path":"fixture","parameters"`, 1), false},
		"case alias":                {strings.Replace(valid, "dataset_id", "Dataset_ID", 1), false},
		"duplicate":                 {strings.Replace(valid, `"job_id"`, `"job_id":"a","job_id"`, 1), false},
		"non identifier job":        {strings.Replace(valid, "research_1", "../another-job", 1), false},
		"path as dataset":           {strings.Replace(valid, strings.Repeat("a", 64), "/input/other", 1), false},
		"tool not installed":        {strings.Replace(valid, ToolID, "contract-isolation", 1), false},
		"unknown parameter":         {strings.Replace(valid, "{}", `{"file":"other"}`, 1), false},
		"variable window":           {strings.Replace(valid, "{}", `{"rsi_period":15}`, 1), false},
		"noninteger parameter":      {strings.Replace(valid, "{}", `{"rsi_period":"14"}`, 1), false},
		"null parameters":           {strings.Replace(valid, "{}", "null", 1), false},
		"missing deadline":          {strings.Replace(valid, `,"deadline":"2026-12-01T00:00:00Z"`, "", 1), false},
		"bad deadline":              {strings.Replace(valid, "2026-12-01T00:00:00Z", "tomorrow", 1), false},
		"oversized":                 {valid + strings.Repeat(" ", MaxRequestBytes), false},
		"second object":             {valid + "{}", false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeRequest(strings.NewReader(tc.raw))
			if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
}

func frame(stream byte, size uint32, payload string) string {
	var h [8]byte
	h[0] = stream
	binary.BigEndian.PutUint32(h[4:], size)
	return string(h[:]) + payload
}
func TestFixedJobOutputLimits(t *testing.T) {
	stdout := strings.Repeat("n", analysis.MaxResultBytes)
	stderr := strings.Repeat("d", MaxStderrBytes)
	valid := frame(1, 3, "abc") + frame(2, MaxStderrBytes, stderr) + frame(1, analysis.MaxResultBytes-3, stdout[3:])
	got, err := readOutput(strings.NewReader(valid), new(outputCounts))
	if err != nil || string(got) != "abc"+stdout[3:] {
		t.Fatal(len(got), err)
	}
	for name, tc := range map[string]struct {
		raw  string
		want error
	}{
		"one extra stdout byte":        {valid + frame(1, 1, "!"), ErrOutputLimit},
		"one extra stderr byte":        {valid + frame(2, 1, "!"), ErrOutputLimit},
		"oversized frame header alone": {frame(1, ^uint32(0), ""), ErrOutputLimit},
		"truncated header":             {"abc", ErrStream},
		"truncated body":               {frame(1, 3, "ab"), ErrStream},
		"unknown channel":              {frame(3, 1, "m"), ErrStream},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readOutput(strings.NewReader(tc.raw), new(outputCounts))
			if got != nil || !errors.Is(err, tc.want) {
				t.Fatal(len(got), err)
			}
		})
	}
}

func TestFixedJobQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Service{slots: make(chan struct{}, ConcurrentJobs), active: make(map[string]running)}
		ctx := t.Context()
		a, err := s.reserve(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.reserve(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer b()
		done, err := s.register("a", "run1", func(error) {})
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		if _, err = s.register("a", "run2", func(error) {}); !errors.Is(err, ErrDuplicate) {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err = s.reserve(ctx); !errors.Is(err, ErrQueue) || time.Since(start) != 30*time.Second {
			t.Fatal(time.Since(start), err)
		}
		short, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
		defer cancel()
		if _, err = s.reserve(short); !errors.Is(err, ErrQueue) {
			t.Fatal(err)
		}
		a()
		c, err := s.reserve(ctx)
		if err != nil {
			t.Fatal(err)
		}
		c()
	})
}

func TestJobParquetBindsExactDecimals(t *testing.T) {
	price := "99999999999999999999.000000000000000001"
	d := evidence.Dataset{Venue: "fixture_spot", Symbol: "BTCUSDT", Timeframe: "1h", AsOf: 2 * evidence.HourMillis,
		Bars: []evidence.Bar{{OpenTime: evidence.HourMillis, CloseTime: 2*evidence.HourMillis - 1, Open: price, High: price, Low: price, Close: price, Volume: "0"}}}
	id := strings.Repeat("a", 64)
	build := func() ([]byte, string) {
		f, err := os.Create(filepath.Join(t.TempDir(), "file.parquet"))
		if err != nil {
			t.Fatal(err)
		}
		digest, err := writeParquet(t.Context(), f, id, d)
		if err = errors.Join(err, f.Close()); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		return raw, digest
	}
	first, h := build()
	second, h2 := build()
	if h != evidence.Hash(first) || h == id || h2 != h || !bytes.Equal(first, second) {
		t.Fatal("different bytes or wrong hash")
	}
	rows, err := parquet.Read[marketRow](bytes.NewReader(first), int64(len(first)))
	if err != nil || len(rows) != 1 || rows[0].Close != price || rows[0].OpenTime != evidence.HourMillis || rows[0].Venue != d.Venue {
		t.Fatal(rows, err)
	}
}

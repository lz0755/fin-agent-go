// Package evidence defines the data accepted by the archive and replay API.
package evidence

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/shopspring/decimal"
)

const HourMillis int64 = 3600000
const FreshMillis int64 = 5000
const MaxBytes = 16 << 20

var (
	ErrInvalid    = errors.New("INVALID_DATA")
	ErrTooLarge   = errors.New("TOOL_RESULT_TOO_LARGE")
	ErrStale      = errors.New("STALE_DATA")
	ErrMissing    = errors.New("SNAPSHOT_MISSING")
	ErrCorrupt    = errors.New("SNAPSHOT_CORRUPT")
	ErrConflict   = errors.New("OBSERVATION_CONFLICT")
	ErrScope      = errors.New("SCOPE_MISMATCH")
	DigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	numberPattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,19})(\.[0-9]{1,18})?$`)
)

func Hash(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }
func Symbol(s string) bool { return s == "BTCUSDT" || s == "ETHUSDT" }

// ParseAmount rejects float literals, exponent notation and unsupported precision.
func ParseAmount(s string, allowZero bool) (decimal.Decimal, error) {
	if !numberPattern.MatchString(s) {
		return decimal.Zero, ErrInvalid
	}
	n, err := decimal.NewFromString(s)
	if err != nil || (!allowZero && n.IsZero()) {
		return decimal.Zero, ErrInvalid
	}
	return n, nil
}

type Bar struct {
	OpenTime  int64  `json:"open_time"`
	CloseTime int64  `json:"close_time"`
	Open      string `json:"open"`
	High      string `json:"high"`
	Low       string `json:"low"`
	Close     string `json:"close"`
	Volume    string `json:"volume"`
}
type Dataset struct {
	Schema    string `json:"schema_version"`
	Venue     string `json:"venue"`
	Symbol    string `json:"symbol"`
	Timeframe string `json:"timeframe"`
	AsOf      int64  `json:"as_of"`
	Bars      []Bar  `json:"bars"`
}

func (d Dataset) Validate(mode config.Mode) error {
	if d.Venue != mode.Venue() || d.Venue == "" {
		return ErrScope
	}
	if d.Schema != "bars/v1" || !Symbol(d.Symbol) || d.Timeframe != "1h" || !ValidTime(d.AsOf) || len(d.Bars) == 0 || len(d.Bars) > 10000 {
		return ErrInvalid
	}
	for i, b := range d.Bars {
		if !ValidTime(b.OpenTime) || b.OpenTime%HourMillis != 0 || b.CloseTime != b.OpenTime+HourMillis-1 || b.CloseTime >= d.AsOf {
			return fmt.Errorf("%w: unclosed or off-grid bar at row %d", ErrInvalid, i)
		}
		if i > 0 && b.OpenTime != d.Bars[i-1].OpenTime+HourMillis {
			return fmt.Errorf("%w: noncontiguous bars at row %d", ErrInvalid, i)
		}
		o, e1 := ParseAmount(b.Open, false)
		h, e2 := ParseAmount(b.High, false)
		l, e3 := ParseAmount(b.Low, false)
		c, e4 := ParseAmount(b.Close, false)
		_, e5 := ParseAmount(b.Volume, true)
		if errors.Join(e1, e2, e3, e4, e5) != nil || l.GreaterThan(o) || l.GreaterThan(c) || h.LessThan(o) || h.LessThan(c) {
			return fmt.Errorf("%w: OHLCV at row %d", ErrInvalid, i)
		}
	}
	if d.AsOf-d.Bars[len(d.Bars)-1].CloseTime > HourMillis {
		return ErrStale
	}
	return nil
}

// Restrict persisted millisecond timestamps to a range PostgreSQL, JSON and Go share.
func ValidTime(ms int64) bool { return ms > 0 && ms < 253402300800000 }

type Quote struct {
	Symbol     string `json:"symbol"`
	Venue      string `json:"venue"`
	Bid        string `json:"bid"`
	Ask        string `json:"ask"`
	BidQty     string `json:"bid_qty"`
	AskQty     string `json:"ask_qty"`
	SourceTime int64  `json:"source_time"`
	ReceivedAt int64  `json:"received_at"`
}

func (q Quote) Mid(mode config.Mode, asOf int64) (decimal.Decimal, error) {
	if mode.Venue() == "" || q.Venue != mode.Venue() {
		return decimal.Zero, ErrScope
	}
	if !Symbol(q.Symbol) || !ValidTime(asOf) || !ValidTime(q.SourceTime) || q.SourceTime > q.ReceivedAt || q.ReceivedAt > asOf {
		return decimal.Zero, ErrInvalid
	}
	if asOf-q.SourceTime > FreshMillis {
		return decimal.Zero, ErrStale
	}
	b, e1 := ParseAmount(q.Bid, false)
	a, e2 := ParseAmount(q.Ask, false)
	_, e3 := ParseAmount(q.BidQty, false)
	_, e4 := ParseAmount(q.AskQty, false)
	if errors.Join(e1, e2, e3, e4) != nil || b.GreaterThan(a) {
		return decimal.Zero, ErrInvalid
	}
	return b.Add(a).Mul(decimal.New(5, -1)), nil
}

func UTCDay(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.DateOnly) }

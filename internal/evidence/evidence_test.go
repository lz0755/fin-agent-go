package evidence

import (
	"errors"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
)

func validDataset() Dataset {
	open := int64(500000) * HourMillis
	b := Bar{OpenTime: open, CloseTime: open + HourMillis - 1, Open: "10", High: "11", Low: "9", Close: "10.5", Volume: "0"}
	return Dataset{Schema: "bars/v1", Venue: config.Replay.Venue(), Symbol: "BTCUSDT", Timeframe: "1h", AsOf: b.CloseTime + 1, Bars: []Bar{b}}
}
func TestA15ClosedBars(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Dataset)
		want error
	}{
		{"closed", func(*Dataset) {}, nil},
		{"still_open", func(d *Dataset) { d.AsOf = d.Bars[0].OpenTime + 1 }, ErrInvalid},
		{"at_cutoff", func(d *Dataset) { d.AsOf = d.Bars[0].CloseTime }, ErrInvalid},
		{"bad_close_time", func(d *Dataset) { d.Bars[0].CloseTime-- }, ErrInvalid},
		{"future_bar", func(d *Dataset) { d.AsOf = d.Bars[0].OpenTime - 1 }, ErrInvalid},
		{"duplicate", func(d *Dataset) { d.Bars = append(d.Bars, d.Bars[0]) }, ErrInvalid},
		{"missing_hour", func(d *Dataset) {
			b := d.Bars[0]
			b.OpenTime += 2 * HourMillis
			b.CloseTime += 2 * HourMillis
			d.AsOf = b.CloseTime + 1
			d.Bars = append(d.Bars, b)
		}, ErrInvalid},
		{"bad_ohlc", func(d *Dataset) { d.Bars[0].High = "10.4" }, ErrInvalid},
		{"nan", func(d *Dataset) { d.Bars[0].Close = "NaN" }, ErrInvalid},
		{"negative_volume", func(d *Dataset) { d.Bars[0].Volume = "-1" }, ErrInvalid},
		{"old_window", func(d *Dataset) { d.AsOf += HourMillis }, ErrStale},
		{"source", func(d *Dataset) { d.Venue = config.Testnet.Venue() }, ErrScope},
		{"schema", func(d *Dataset) { d.Schema = "bars/v2" }, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := validDataset()
			tc.edit(&d)
			if err := d.Validate(config.Replay); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestQuoteTimeAndPrice(t *testing.T) {
	base := Quote{Symbol: "BTCUSDT", Venue: config.Testnet.Venue(), Bid: "1.000000000000000001", Ask: "1.000000000000000002", BidQty: "1", AskQty: "1", SourceTime: 10000, ReceivedAt: 10002}
	mid, err := base.Mid(config.Testnet, 15000)
	if err != nil || mid.String() != "1.0000000000000000015" {
		t.Fatalf("mid=%s err=%v", mid, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*Quote)
		now  int64
		want error
	}{
		{"stale", func(*Quote) {}, 15001, ErrStale},
		{"future_receive", func(*Quote) {}, 10001, ErrInvalid},
		{"source_after_receive", func(q *Quote) { q.SourceTime = 10003 }, 10003, ErrInvalid},
		{"crossed", func(q *Quote) { q.Bid = "2" }, 10002, ErrInvalid},
		{"missing_size", func(q *Quote) { q.AskQty = "0" }, 10002, ErrInvalid},
		{"mixed_venue", func(q *Quote) { q.Venue = config.Replay.Venue() }, 10002, ErrScope},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := base
			tc.edit(&q)
			_, err := q.Mid(config.Testnet, tc.now)
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}

func TestNewsObservationBoundary(t *testing.T) {
	n := News{Schema: "news/v1", Source: "tavily", Class: "fixture", Venue: config.Replay.Venue(), FirstSeen: 2000, FetchedAt: 2000, Raw: []byte(`{ "results":[{"url":"https://example.org/item","content":"x","published_date":"1999-01-01"}] }`)}
	if _, err := n.Items(config.Replay, 1999); !errors.Is(err, ErrInvalid) {
		t.Fatalf("future observation: %v", err)
	}
	items, err := n.Items(config.Replay, 2000)
	if err != nil || len(items) != 1 || items[0].Hash != Hash([]byte("x")) || items[0].FirstSeen != 2000 {
		t.Fatal(items, err)
	}
	for _, raw := range []string{`{}`, `{"results":null}`, `{"results":[{"content":"x","url":"https://127.0.0.1/"}]}`, `{"results":[{"content":"x","url":"file:///x"}]}`} {
		n.Raw = []byte(raw)
		if _, err = n.Items(config.Replay, 2000); !errors.Is(err, ErrInvalid) {
			t.Fatal(raw, err)
		}
	}
}

func TestExactDecimal(t *testing.T) {
	for _, s := range []string{"NaN", "Infinity", "-1", "0.0000000000000000001", "1e6", "-0", "", "00.1", "0"} {
		if _, err := ParseAmount(s, false); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
}

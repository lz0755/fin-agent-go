package broker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func TestReadOnlyTestnetContract(t *testing.T) {
	const now = 1795168801000
	c := New("fixture-key", "fixture-secret")
	c.now = func() time.Time { return time.UnixMilli(now) }
	seen := map[string]int{}
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" || r.URL.Host != "testnet.binance.vision" || r.Method != "GET" {
			t.Fatal("unexpected destination or method")
		}
		path := r.URL.Path
		seen[path]++
		signed := path == "/api/v3/account" || path == "/api/v3/openOrders"
		if signed {
			q := r.URL.Query()
			sig := q.Get("signature")
			q.Del("signature")
			mac := hmac.New(sha256.New, []byte("fixture-secret"))
			mac.Write([]byte(q.Encode()))
			if sig != hex.EncodeToString(mac.Sum(nil)) || r.Header.Get("X-MBX-APIKEY") != "fixture-key" {
				t.Fatal("invalid signature")
			}
		} else if r.Header.Get("X-MBX-APIKEY") != "" || r.URL.Query().Has("signature") {
			t.Fatal("credentials on public endpoint")
		}
		switch path {
		case "/api/v3/exchangeInfo":
			return response(200, `{"symbols":[{"symbol":"BTCUSDT","baseAsset":"BTC","quoteAsset":"USDT","status":"TRADING","isSpotTradingAllowed":true,"orderTypes":["LIMIT"],"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.001"},{"filterType":"NOTIONAL","minNotional":"5"}]},{"symbol":"ETHUSDT","status":"BREAK"}]}`), nil
		case "/api/v3/klines":
			if r.URL.Query().Get("endTime") != "1795168799999" {
				t.Fatal("bad cutoff", r.URL.RawQuery)
			}
			return response(200, `[[1795165200000,"100","101","99","100","0",1795168799999]]`), nil
		case "/api/v3/ticker/24hr":
			return response(200, `[{"symbol":"BTCUSDT","bidPrice":"99","askPrice":"101","bidQty":"2","askQty":"2","closeTime":1795168800980},{"symbol":"ETHUSDT","bidPrice":"9","askPrice":"11","bidQty":"2","askQty":"2","closeTime":1795168800980}]`), nil
		case "/api/v3/account":
			return response(200, `{"uid":42,"balances":[{"asset":"USDT","free":"100","locked":"20"},{"asset":"BTC","free":"2","locked":"1"}]}`), nil
		case "/api/v3/openOrders":
			return response(200, `[{"symbol":"BTCUSDT","orderId":4,"side":"BUY","type":"LIMIT","status":"NEW","price":"10","origQty":"2","executedQty":"0"}]`), nil
		default:
			t.Fatalf("unknown route %s", path)
			return nil, nil
		}
	})
	ctx := t.Context()
	markets, err := c.Markets(ctx)
	if err != nil || len(markets) != 1 || markets[0].Symbol != "BTCUSDT" {
		t.Fatal(markets, err)
	}
	d, err := c.ClosedBars(ctx, "BTCUSDT", now, 1)
	if err != nil || len(d.Bars) != 1 {
		t.Fatal(d, err)
	}
	if _, err = c.Account(ctx, "other"); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("unbound account", err)
	}
	s, err := c.Account(ctx, "42")
	if err != nil {
		t.Fatal(err)
	}
	v, err := s.Value(config.Testnet, now)
	if err != nil || v.NAV != "420" || len(s.OpenOrders) != 1 || s.OpenOrders[0].ID != 4 || len(seen) != 5 {
		t.Fatal(v, s.OpenOrders, seen, err)
	}
}
func TestMarketRuleBoundsDecoded(t *testing.T) {
	c := New("", "")
	c.http.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		return response(200, `{"symbols":[{
			"symbol":"BTCUSDT","baseAsset":"BTC","quoteAsset":"USDT","status":"TRADING","isSpotTradingAllowed":true,"orderTypes":["LIMIT"],
			"filters":[{"filterType":"PRICE_FILTER","minPrice":"0.05","maxPrice":"1000000","tickSize":"0.05"},
			{"filterType":"LOT_SIZE","minQty":"0.00025","maxQty":"10","stepSize":"0.00025"},
			{"filterType":"NOTIONAL","minNotional":"5","maxNotional":"1000000"}]}]}`), nil
	})
	got, err := c.Markets(t.Context())
	want := []Filter{
		{Type: "PRICE_FILTER", MinPrice: "0.05", MaxPrice: "1000000", Tick: "0.05"},
		{Type: "LOT_SIZE", MinQty: "0.00025", MaxQty: "10", Step: "0.00025"},
		{Type: "NOTIONAL", MinNotional: "5", MaxNotional: "1000000"},
	}
	if err != nil || len(got) != 1 || !slices.Equal(got[0].Filters, want) {
		t.Fatal(got, err)
	}
}

func TestQueryFailures(t *testing.T) {
	for _, tc := range []struct {
		status     int
		body, kind string
	}{{401, `{}`, "AUTH_DENIED"}, {400, `{"code":-2013}`, "ORDER_NOT_FOUND"}, {400, `{"code":-1021}`, "CLOCK_SKEW"}, {429, `{}`, "RATE_LIMITED"}, {503, `{}`, "UNAVAILABLE"}, {200, `x`, "INVALID_RESPONSE"}, {302, `{}`, "REDIRECT_BLOCKED"}} {
		t.Run(tc.kind, func(t *testing.T) {
			c := New("", "")
			calls := 0
			c.http.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
				calls++
				r := response(tc.status, tc.body)
				if tc.status == 302 {
					r.Header.Set("Location", "https://example.org/other")
				}
				return r, nil
			})
			_, err := c.Markets(context.Background())
			var q *QueryError
			if !errors.As(err, &q) || q.Kind != tc.kind || calls != 1 {
				t.Fatal(err, calls)
			}
		})
	}
}

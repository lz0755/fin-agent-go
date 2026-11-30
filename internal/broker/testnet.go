// Package broker defines order contracts and provides read-only Binance Spot Testnet queries.
package broker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
)

const origin = "https://testnet.binance.vision"

type QueryError struct {
	Kind   string
	Status int
	Code   int
}

func (e *QueryError) Error() string {
	return fmt.Sprintf("testnet query: %s (HTTP %d, code %d)", e.Kind, e.Status, e.Code)
}

type Client struct {
	http        *http.Client
	key, secret string
	now         func() time.Time
}

func New(key, secret string) *Client {
	return &Client{http: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, key: key, secret: secret, now: time.Now}
}
func (c *Client) get(ctx context.Context, path string, q url.Values, signed bool, dst any) error {
	if q == nil {
		q = url.Values{}
	}
	query := q.Encode()
	if signed {
		if c.key == "" || c.secret == "" {
			return errors.New("read-only Testnet credentials required")
		}
		q.Set("timestamp", strconv.FormatInt(c.now().UnixMilli(), 10))
		q.Set("recvWindow", "5000")
		query = q.Encode()
		h := hmac.New(sha256.New, []byte(c.secret))
		h.Write([]byte(query))
		query += "&signature=" + hex.EncodeToString(h.Sum(nil))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
	if err != nil {
		return err
	}
	req.URL.RawQuery = query
	if signed {
		req.Header.Set("X-MBX-APIKEY", c.key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return &QueryError{Kind: "TRANSPORT"}
	}
	defer resp.Body.Close()
	max := evidence.MaxBytes
	b, err := io.ReadAll(io.LimitReader(resp.Body, int64(max)+1))
	if err != nil || len(b) > max {
		return &QueryError{Kind: "INVALID_RESPONSE", Status: resp.StatusCode}
	}
	if resp.StatusCode != http.StatusOK {
		var detail struct{ Code int }
		_ = json.Unmarshal(b, &detail)
		kind := "QUERY_REJECTED"
		switch {
		case resp.StatusCode >= 300 && resp.StatusCode < 400:
			kind = "REDIRECT_BLOCKED"
		case resp.StatusCode == 429 || resp.StatusCode == 418:
			kind = "RATE_LIMITED"
		case detail.Code == -2013:
			kind = "ORDER_NOT_FOUND"
		case detail.Code == -1021:
			kind = "CLOCK_SKEW"
		case resp.StatusCode == 401 || resp.StatusCode == 403 || detail.Code == -2015:
			kind = "AUTH_DENIED"
		case resp.StatusCode >= 500:
			kind = "UNAVAILABLE"
		}
		return &QueryError{Kind: kind, Status: resp.StatusCode, Code: detail.Code}
	}
	if err = json.Unmarshal(b, dst); err != nil {
		return &QueryError{Kind: "INVALID_RESPONSE", Status: resp.StatusCode}
	}
	return nil
}

type Filter struct {
	Type        string `json:"filterType"`
	MinPrice    string `json:"minPrice,omitempty"`
	MaxPrice    string `json:"maxPrice,omitempty"`
	Tick        string `json:"tickSize,omitempty"`
	MinQty      string `json:"minQty,omitempty"`
	MaxQty      string `json:"maxQty,omitempty"`
	Step        string `json:"stepSize,omitempty"`
	MinNotional string `json:"minNotional,omitempty"`
	MaxNotional string `json:"maxNotional,omitempty"`
}
type Market struct {
	Symbol     string   `json:"symbol"`
	Status     string   `json:"status"`
	Base       string   `json:"baseAsset"`
	Quote      string   `json:"quoteAsset"`
	Spot       bool     `json:"isSpotTradingAllowed"`
	OrderTypes []string `json:"orderTypes"`
	Filters    []Filter `json:"filters"`
}

func (m Market) SupportsSpotLimit() bool {
	return evidence.Symbol(m.Symbol) && m.Base+"USDT" == m.Symbol && m.Quote == "USDT" &&
		m.Spot && m.Status == "TRADING" && slices.Contains(m.OrderTypes, "LIMIT")
}

func (c *Client) Markets(ctx context.Context) ([]Market, error) {
	var info struct{ Symbols []Market }
	if err := c.get(ctx, "/api/v3/exchangeInfo", url.Values{"symbols": {`["BTCUSDT","ETHUSDT"]`}}, false, &info); err != nil {
		return nil, err
	}
	valid := make([]Market, 0, 2)
	seen := map[string]bool{}
	for _, m := range info.Symbols {
		if !m.SupportsSpotLimit() {
			continue
		}
		if seen[m.Symbol] {
			return nil, evidence.ErrInvalid
		}
		seen[m.Symbol] = true
		hasTick, hasStep, hasNotional := false, false, false
		for _, f := range m.Filters {
			switch f.Type {
			case "PRICE_FILTER":
				_, err := evidence.ParseAmount(f.Tick, false)
				hasTick = err == nil
			case "LOT_SIZE":
				_, err := evidence.ParseAmount(f.Step, false)
				hasStep = err == nil
			case "MIN_NOTIONAL", "NOTIONAL":
				_, err := evidence.ParseAmount(f.MinNotional, false)
				hasNotional = err == nil
			}
		}
		if hasTick && hasStep && hasNotional {
			valid = append(valid, m)
		}
	}
	if len(valid) == 0 {
		return nil, errors.New("no Testnet symbol with complete rules")
	}
	return valid, nil
}

func (c *Client) ClosedBars(ctx context.Context, symbol string, asOf int64, limit int) (evidence.Dataset, error) {
	d := evidence.Dataset{Schema: "bars/v1", Venue: config.Testnet.Venue(), Symbol: symbol, Timeframe: "1h", AsOf: asOf}
	if !evidence.Symbol(symbol) || !evidence.ValidTime(asOf) || limit < 1 || limit > 1000 {
		return d, evidence.ErrInvalid
	}
	end := asOf - asOf%evidence.HourMillis - 1
	q := url.Values{"symbol": {symbol}, "interval": {"1h"}, "endTime": {strconv.FormatInt(end, 10)}, "limit": {strconv.Itoa(limit)}}
	var raw [][]json.RawMessage
	if err := c.get(ctx, "/api/v3/klines", q, false, &raw); err != nil {
		return d, err
	}
	if len(raw) > limit {
		return d, evidence.ErrInvalid
	}
	for _, r := range raw {
		var b evidence.Bar
		dest := []any{&b.OpenTime, &b.Open, &b.High, &b.Low, &b.Close, &b.Volume, &b.CloseTime}
		if len(r) < len(dest) {
			return d, evidence.ErrInvalid
		}
		for i, v := range dest {
			if json.Unmarshal(r[i], v) != nil {
				return d, evidence.ErrInvalid
			}
		}
		d.Bars = append(d.Bars, b)
	}
	return d, d.Validate(config.Testnet)
}

func (c *Client) Quotes(ctx context.Context) ([]evidence.Quote, error) {
	var raw []struct {
		Symbol, BidPrice, BidQty, AskPrice, AskQty string
		CloseTime                                  int64
	}
	if err := c.get(ctx, "/api/v3/ticker/24hr", url.Values{"symbols": {`["BTCUSDT","ETHUSDT"]`}}, false, &raw); err != nil {
		return nil, err
	}
	now := c.now().UnixMilli()
	quotes := []evidence.Quote{}
	seen := map[string]bool{}
	for _, r := range raw {
		q := evidence.Quote{Symbol: r.Symbol, Venue: config.Testnet.Venue(), Bid: r.BidPrice, BidQty: r.BidQty, Ask: r.AskPrice, AskQty: r.AskQty, SourceTime: r.CloseTime, ReceivedAt: now}
		if _, err := q.Mid(config.Testnet, now); err != nil {
			return nil, err
		}
		if seen[q.Symbol] {
			return nil, evidence.ErrInvalid
		}
		seen[q.Symbol] = true
		quotes = append(quotes, q)
	}
	if len(seen) != 2 {
		return nil, evidence.ErrInvalid
	}
	return quotes, nil
}

func (c *Client) Account(ctx context.Context, accountID string) (ledger.Snapshot, error) {
	s := ledger.Snapshot{Schema: "account/v1", Venue: config.Testnet.Venue()}
	start := c.now().UnixMilli()
	var reply struct {
		UID      int64
		Balances []ledger.Balance
	}
	if err := c.get(ctx, "/api/v3/account", nil, true, &reply); err != nil {
		return s, err
	}
	if reply.UID <= 0 || strconv.FormatInt(reply.UID, 10) != accountID {
		return s, evidence.ErrScope
	}
	s.Balances = reply.Balances
	var orders []struct {
		Symbol, Side, Type, Status, Price, OrigQty, ExecutedQty string
		OrderID                                                 int64
	}
	if err := c.get(ctx, "/api/v3/openOrders", nil, true, &orders); err != nil {
		return s, err
	}
	if orders == nil {
		return s, evidence.ErrInvalid
	}
	s.OpenOrders = []ledger.Order{}
	for _, o := range orders {
		s.OpenOrders = append(s.OpenOrders, ledger.Order{Symbol: o.Symbol, ID: o.OrderID, Side: o.Side, Type: o.Type, Status: o.Status, Price: o.Price, Quantity: o.OrigQty, Executed: o.ExecutedQty})
	}
	var err error
	s.Quotes, err = c.Quotes(ctx)
	if err != nil {
		return s, err
	}
	s.ObservedAt = c.now().UnixMilli()
	if start > s.ObservedAt || s.ObservedAt-start > evidence.FreshMillis {
		return s, evidence.ErrStale
	}
	_, err = s.Value(config.Testnet, s.ObservedAt)
	return s, err
}

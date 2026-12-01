// Package replayclient speaks the local fixture protocol over Unix sockets.
package replayclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type EventPage struct {
	After int64 `json:"after"`
	Limit int   `json:"limit"`
}

type ErrorResponse struct {
	Code string `json:"error"`
}

func DecodeMessage(r io.Reader, max int64, dst any) error {
	body, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil || int64(len(body)) > max || bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
		return evidence.ErrInvalid
	}
	return config.Decode(body, dst)
}

type Client struct {
	socket string
	http   *http.Client
	scope  broker.Scope
}

var _ broker.Orders = (*Client)(nil)

var errLegacyInventory = errors.New("fixture requires previous inventory read method")

func (c *Client) Scope() broker.Scope { return c.scope }

func (c *Client) Inventory(ctx context.Context) (broker.ReplayInventory, error) {
	v, err := callMethod[broker.ReplayInventory](ctx, c, http.MethodGet, "/inventory", nil)
	if errors.Is(err, errLegacyInventory) {
		v, err = call[broker.ReplayInventory](ctx, c, "/inventory", struct{}{})
	}
	if err == nil && v.Scope != c.scope {
		return broker.ReplayInventory{}, evidence.ErrScope
	}
	return v, err
}

func Dial(socket string, scope broker.Scope) (*Client, error) {
	if !filepath.IsAbs(socket) || scope.Venue != config.Replay.Venue() || scope.AccountID == "" || scope.Epoch < 1 {
		return nil, evidence.ErrScope
	}
	dialer := new(net.Dialer)
	transport := &http.Transport{DisableKeepAlives: true, DisableCompression: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		}}
	return &Client{scope: scope, socket: socket, http: &http.Client{Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// Anything other than a recognized exchange reply leaves the write outcome unknown.
// Each call constructs one fresh connection. No proxy, redirect or retry is used.
func call[T any](ctx context.Context, c *Client, path string, in any) (T, error) {
	return callMethod[T](ctx, c, http.MethodPost, path, in)
}

func callMethod[T any](ctx context.Context, c *Client, method, path string, in any) (T, error) {
	var zero T
	uncertain := broker.ErrUnavailable
	if path == "/submit" || path == "/cancel" {
		uncertain = broker.ErrOutcomeUnknown
	}
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return zero, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://fixture"+path, body)
	if err != nil {
		return zero, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fixture-Account", c.scope.AccountID)
	req.Header.Set("X-Fixture-Epoch", strconv.FormatInt(c.scope.Epoch, 10))
	resp, err := c.http.Do(req)
	if err != nil {
		return zero, uncertain
	}
	defer resp.Body.Close()
	if method == http.MethodGet && path == "/inventory" && resp.StatusCode == http.StatusMethodNotAllowed {
		return zero, errLegacyInventory
	}
	if resp.StatusCode != http.StatusOK {
		var reply ErrorResponse
		if DecodeMessage(resp.Body, 4096, &reply) != nil {
			return zero, uncertain
		}
		switch {
		case resp.StatusCode == 422 && reply.Code == broker.ErrRejected.Error():
			return zero, broker.ErrRejected
		case resp.StatusCode == 404 && reply.Code == broker.ErrOrderNotFound.Error() && (path == "/lookup" || path == "/fills"):
			return zero, broker.ErrOrderNotFound
		case resp.StatusCode == 403 && reply.Code == evidence.ErrScope.Error():
			return zero, evidence.ErrScope
		case resp.StatusCode == 400 && reply.Code == evidence.ErrInvalid.Error() && uncertain == broker.ErrUnavailable:
			return zero, evidence.ErrInvalid
		default:
			return zero, uncertain
		}
	}
	var out T
	if err = DecodeMessage(resp.Body, 1<<20, &out); err != nil {
		return zero, uncertain
	}
	return out, nil
}

func matches(o broker.ExternalOrder, scope broker.Scope, r broker.OrderRef) bool {
	if o.Scope != scope || o.ID < 1 || o.Symbol != r.Symbol {
		return false
	}
	if r.OrderID != 0 {
		return o.ID == r.OrderID
	}
	return r.ClientOrderID != "" && o.ClientOrderID == r.ClientOrderID
}

func (c *Client) Submit(ctx context.Context, r broker.LimitOrder) (broker.ExternalOrder, error) {
	o, err := call[broker.ExternalOrder](ctx, c, "/submit", r)
	if err != nil {
		return broker.ExternalOrder{}, err
	}
	if !matches(o, c.scope, broker.OrderRef{Symbol: r.Symbol, ClientOrderID: r.ClientOrderID}) ||
		o.Type != r.Type || o.TimeInForce != r.TimeInForce || o.Side != r.Side || o.Quantity != r.Quantity || o.Price != r.Price || o.Status != "NEW" {
		return broker.ExternalOrder{}, broker.ErrOutcomeUnknown
	}
	return o, nil
}
func (c *Client) Lookup(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
	o, err := call[broker.ExternalOrder](ctx, c, "/lookup", r)
	if err != nil {
		return broker.ExternalOrder{}, err
	}
	if !matches(o, c.scope, r) {
		return broker.ExternalOrder{}, broker.ErrUnavailable
	}
	return o, nil
}
func (c *Client) Cancel(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
	o, err := call[broker.ExternalOrder](ctx, c, "/cancel", r)
	if err != nil {
		return broker.ExternalOrder{}, err
	}
	if !matches(o, c.scope, r) || o.Status != "CANCELED" {
		return broker.ExternalOrder{}, broker.ErrOutcomeUnknown
	}
	return o, nil
}
func (c *Client) Fills(ctx context.Context, r broker.OrderRef) ([]broker.Fill, error) {
	out, err := call[[]broker.Fill](ctx, c, "/fills", r)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, broker.ErrUnavailable
	}
	for _, f := range out {
		if f.Scope != c.scope || f.Symbol != r.Symbol || f.OrderID != r.OrderID || f.TradeID < 1 {
			return nil, broker.ErrUnavailable
		}
	}
	return out, nil
}
func (c *Client) Events(ctx context.Context, after int64, limit int) ([]broker.Delivery, error) {
	out, err := call[[]broker.Delivery](ctx, c, "/events", EventPage{After: after, Limit: limit})
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, broker.ErrUnavailable
	}
	if len(out) > limit {
		return nil, broker.DeliveryPageFault(out)
	}
	for i, d := range out {
		if d.Cursor != after+int64(i)+1 || !broker.ValidDelivery(c.scope, d) {
			return nil, broker.DeliveryPageFault(out)
		}
	}
	return out, nil
}

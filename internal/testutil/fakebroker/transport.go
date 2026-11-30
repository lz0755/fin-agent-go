package fakebroker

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

type eventPage struct {
	After int64 `json:"after"`
	Limit int   `json:"limit"`
}

type wireError struct {
	Code string `json:"error"`
}

func readMessage(r io.Reader, max int64, dst any) error {
	body, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil || int64(len(body)) > max || bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
		return evidence.ErrInvalid
	}
	return config.Decode(body, dst)
}

func respond(w http.ResponseWriter, value any, err error) {
	if errors.Is(err, lostReply) {
		// net/http closes this HTTP/1 connection without writing an error page.
		// The exchange transaction (including the order and receipt count) already committed.
		panic(http.ErrAbortHandler)
	}
	status := http.StatusOK
	if err != nil {
		switch {
		case errors.Is(err, broker.ErrRejected):
			status = http.StatusUnprocessableEntity
		case errors.Is(err, broker.ErrOrderNotFound):
			status = http.StatusNotFound
		case errors.Is(err, evidence.ErrScope):
			status = http.StatusForbidden
		case errors.Is(err, evidence.ErrInvalid):
			status = http.StatusBadRequest
		default:
			err = broker.ErrUnavailable
			status = http.StatusServiceUnavailable
		}
		value = wireError{Code: err.Error()}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (b *Book) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.Header.Get("X-Fixture-Account") != b.scope.AccountID ||
		r.Header.Get("X-Fixture-Epoch") != strconv.FormatInt(b.scope.Epoch, 10) {
		respond(w, nil, evidence.ErrScope)
		return
	}
	ctx := r.Context()
	var value any
	var err error
	switch r.URL.Path {
	case "/submit":
		var order broker.LimitOrder
		if readMessage(r.Body, 8192, &order) != nil {
			order = broker.LimitOrder{}
		}
		value, err = b.submit(ctx, order)
	case "/cancel", "/lookup", "/fills":
		var ref broker.OrderRef
		if readMessage(r.Body, 8192, &ref) != nil {
			ref = broker.OrderRef{}
		}
		switch r.URL.Path {
		case "/cancel":
			value, err = b.cancel(ctx, ref)
		case "/lookup":
			value, err = b.lookup(ctx, ref)
		case "/fills":
			value, err = b.fills(ctx, ref)
		}
	case "/events":
		var page eventPage
		if readMessage(r.Body, 8192, &page) != nil {
			err = evidence.ErrInvalid
		} else {
			value, err = b.events(ctx, page.After, page.Limit)
		}
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	respond(w, value, err)
}

// Serve accepts only a Unix listener. Closing the listener stops the fixture.
func (b *Book) Serve(l *net.UnixListener) error {
	server := http.Server{Handler: http.HandlerFunc(b.handle), ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 8192}
	return server.Serve(l)
}

type Client struct {
	http  *http.Client
	scope broker.Scope
}

var _ broker.Orders = (*Client)(nil)

func (c *Client) Scope() broker.Scope { return c.scope }

func Dial(socket string, scope broker.Scope) (*Client, error) {
	if !filepath.IsAbs(socket) || scope.Venue != config.Replay.Venue() || scope.AccountID == "" || scope.Epoch < 1 {
		return nil, evidence.ErrScope
	}
	dialer := new(net.Dialer)
	transport := &http.Transport{DisableKeepAlives: true, DisableCompression: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		}}
	return &Client{scope: scope, http: &http.Client{Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// Anything other than a recognized exchange reply leaves the write outcome unknown.
// Each call constructs one fresh connection. No proxy, redirect or retry is used.
func call[T any](ctx context.Context, c *Client, path string, in any) (T, error) {
	var zero T
	uncertain := broker.ErrUnavailable
	if path == "/submit" || path == "/cancel" {
		uncertain = broker.ErrOutcomeUnknown
	}
	body, err := json.Marshal(in)
	if err != nil {
		return zero, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://fixture"+path, bytes.NewReader(body))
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
	if resp.StatusCode != http.StatusOK {
		var reply wireError
		if readMessage(resp.Body, 4096, &reply) != nil {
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
	if err = readMessage(resp.Body, 1<<20, &out); err != nil {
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
	for _, f := range out {
		if f.Scope != c.scope || f.Symbol != r.Symbol || f.OrderID != r.OrderID || f.TradeID < 1 {
			return nil, broker.ErrUnavailable
		}
	}
	return out, nil
}
func (c *Client) Events(ctx context.Context, after int64, limit int) ([]broker.Delivery, error) {
	out, err := call[[]broker.Delivery](ctx, c, "/events", eventPage{After: after, Limit: limit})
	if err != nil {
		return nil, err
	}
	if len(out) > limit {
		return nil, broker.ErrUnavailable
	}
	for i, d := range out {
		if d.Cursor != after+int64(i)+1 || d.Event.ID < 1 || d.Event.Order.Scope != c.scope {
			return nil, broker.ErrUnavailable
		}
		if f := d.Event.Fill; f != nil && (f.Scope != c.scope || f.OrderID != d.Event.Order.ID || f.Symbol != d.Event.Order.Symbol) {
			return nil, broker.ErrUnavailable
		}
	}
	return out, nil
}

package replayclient

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"golang.org/x/net/websocket"
)

func TestReplayStreamProtocol(t *testing.T) {
	scope := broker.Scope{Venue: "fixture_spot", AccountID: "local", Epoch: 1}
	page := func() broker.ReplayStreamFrame {
		return broker.ReplayStreamFrame{Kind: "EVENTS", Scope: scope, Cursor: 2, Deliveries: []broker.Delivery{{Cursor: 2, Event: broker.OrderEvent{ID: 1, Order: broker.ExternalOrder{Scope: scope, Order: ledger.Order{ID: 1, Symbol: "BTCUSDT"}}}}}}
	}
	for _, tc := range []struct {
		name     string
		modify   func(*broker.ReplayStreamFrame)
		previous int64
		want     string
	}{
		{"valid", func(*broker.ReplayStreamFrame) {}, 1, ""},
		{"missing_greeting", func(*broker.ReplayStreamFrame) {}, -1, "INVALID_GREETING"},
		{"wrong_scope", func(f *broker.ReplayStreamFrame) { f.Scope.Epoch++ }, 1, "STREAM_SCOPE_MISMATCH"},
		{"negative_cursor", func(f *broker.ReplayStreamFrame) { f.Cursor = -1 }, 1, "INVALID_CURSOR"},
		{"duplicate_greeting", func(f *broker.ReplayStreamFrame) { f.Kind = "READY"; f.Deliveries = nil }, 1, "INVALID_FRAME_KIND"},
		{"sequence_gap", func(f *broker.ReplayStreamFrame) { f.Cursor++ }, 1, "STREAM_CURSOR_GAP"},
		{"item_gap", func(f *broker.ReplayStreamFrame) { f.Deliveries[0].Cursor = 4 }, 1, "STREAM_CURSOR_GAP"},
		{"foreign_fill", func(f *broker.ReplayStreamFrame) {
			f.Deliveries[0].Event.Fill = &broker.Fill{Symbol: "BTCUSDT", OrderID: 1, TradeID: 1}
		}, 1, "INVALID_STREAM_DELIVERY"},
		{"heartbeat_jump", func(f *broker.ReplayStreamFrame) { f.Kind = "HEARTBEAT"; f.Deliveries = nil }, 1, "INVALID_HEARTBEAT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := page()
			tc.modify(&f)
			if got := frameIssue(scope, f, tc.previous); got != tc.want {
				t.Fatal(got, tc.want)
			}
		})
	}
}

func TestReplayStreamBoundedWireInput(t *testing.T) {
	for _, tc := range []struct{ name, body, reason string }{{"strict_json", `{"unknown":42}`, "MALFORMED_FRAME"}, {"oversize", strings.Repeat("x", broker.MaxStreamFrame+1), "FRAME_TOO_LARGE"}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sock := filepath.Join(dir, "peer.sock")
			l, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			server := &http.Server{Handler: websocket.Handler(func(ws *websocket.Conn) { _ = websocket.Message.Send(ws, tc.body) })}
			go func() { _ = server.Serve(l) }()
			defer server.Close()
			c, err := Dial(sock, broker.Scope{Venue: "fixture_spot", AccountID: "a", Epoch: 1})
			if err != nil {
				t.Fatal(err)
			}
			err = c.Watch(t.Context(), func(broker.ReplayStreamFrame) error { t.Fatal("invalid frame delivered"); return nil })
			var f *broker.StreamFault
			if !errors.As(err, &f) || f.Reason != tc.reason || tc.name == "oversize" && len(f.Payload) != 0 || tc.name == "strict_json" && string(f.Payload) != tc.body {
				t.Fatal(err)
			}
		})
	}
}

func TestReplayStreamCancelPendingHandshake(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "silent.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c, err := Dial(sock, broker.Scope{Venue: "fixture_spot", AccountID: "test", Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- c.Watch(ctx, func(broker.ReplayStreamFrame) error { return nil }) }()
	server, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked handshake ignored cancellation")
	}
}

func TestHTTPEventScopeQuarantine(t *testing.T) {
	scope := broker.Scope{Venue: "fixture_spot", AccountID: "fixture", Epoch: 1}
	const foreign = `[{"cursor":1,"event":{"event_id":3,"order":{"symbol":"BTCUSDT","order_id":1,"scope":{"venue":"fixture_spot","account_id":"other","account_epoch":2}}}}]`
	c := Client{scope: scope, http: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(foreign))}, nil
	})}}
	page, err := c.Events(t.Context(), 0, 1)
	var fault *broker.StreamFault
	if len(page) != 0 || !errors.Is(err, broker.ErrUnavailable) || !errors.As(err, &fault) || fault.Reason != "HTTP_DELIVERY_CONFLICT" || !strings.Contains(string(fault.Payload), `"account_id":"other"`) {
		t.Fatal(page, err)
	}
}

func TestInventoryReadMethodCompatibility(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		calls := 0
		scope := broker.Scope{Venue: "fixture_spot", AccountID: "fixture", Epoch: 1}
		c := Client{scope: scope, http: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.URL.Path != "/inventory" || r.Header.Get("X-Fixture-Epoch") != "1" || r.Header.Get("X-Fixture-Account") != "fixture" {
				t.Fatal(r.URL, r.Header)
			}
			if calls == 1 {
				if r.Method != "GET" || r.Body != nil {
					t.Fatal(r.Method, r.Body)
				}
				if legacy {
					return &http.Response{StatusCode: 405, Body: io.NopCloser(strings.NewReader(""))}, nil
				}
			} else if !legacy || calls != 2 || r.Method != "POST" {
				t.Fatal(calls, r.Method)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"scope":{"venue":"fixture_spot","account_id":"fixture","account_epoch":1},"balances":[],"open_orders":[],"fills":[]}`))}, nil
		})}}
		got, err := c.Inventory(t.Context())
		if err != nil || got.Scope != scope || legacy != (calls == 2) {
			t.Fatal(legacy, calls, got, err)
		}
	}
}

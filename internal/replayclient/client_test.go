package replayclient

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWriteResponseClassification(t *testing.T) {
	order := broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: "wire-1", Type: "LIMIT", TimeInForce: "GTC", Side: "BUY", Price: "10", Quantity: "1"}
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"rejection", 422, `{"error":"BROKER_REJECTED"}`, broker.ErrRejected},
		{"unknown_rejection", 422, `{"error":"OTHER"}`, broker.ErrOutcomeUnknown},
		{"server_failure", 503, `{"error":"BROKER_UNAVAILABLE"}`, broker.ErrOutcomeUnknown},
		{"lookup_error_on_submit", 404, `{"error":"BROKER_ORDER_NOT_FOUND"}`, broker.ErrOutcomeUnknown},
		{"empty_success", 200, `{}`, broker.ErrOutcomeUnknown},
		{"broken_success", 200, `{"order_id":`, broker.ErrOutcomeUnknown},
		{"disconnected", 0, "", broker.ErrOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := Client{scope: broker.Scope{Venue: config.Replay.Venue(), AccountID: "fixture", Epoch: 1}, http: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
				calls++
				if tc.status == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				return &http.Response{StatusCode: tc.status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}}
			got, err := c.Submit(t.Context(), order)
			if !errors.Is(err, tc.want) || got.ID != 0 || calls != 1 {
				t.Fatal(got, err, calls)
			}
		})
	}
}

func TestReplayReadListsRequireArrays(t *testing.T) {
	for _, tc := range []struct {
		body string
		want error
	}{{"null", broker.ErrUnavailable}, {"[]", nil}} {
		t.Run(tc.body, func(t *testing.T) {
			c := Client{scope: broker.Scope{Venue: config.Replay.Venue(), AccountID: "fixture", Epoch: 1}, http: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}}
			_, err := c.Events(t.Context(), 0, 100)
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			_, err = c.Fills(t.Context(), broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1})
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}

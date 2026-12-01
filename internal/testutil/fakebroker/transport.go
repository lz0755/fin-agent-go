package fakebroker

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/replayclient"
)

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
		value = replayclient.ErrorResponse{Code: err.Error()}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (b *Book) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Fixture-Account") != b.scope.AccountID ||
		r.Header.Get("X-Fixture-Epoch") != strconv.FormatInt(b.scope.Epoch, 10) {
		respond(w, nil, evidence.ErrScope)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/order-stream" {
		b.serveStream(w, r)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/inventory" && r.URL.RawQuery == "" {
		b.serveInventory(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	ctx := r.Context()
	var value any
	var err error
	switch r.URL.Path {
	case "/inventory":
		var req struct{}
		if err = replayclient.DecodeMessage(r.Body, 128, &req); err == nil {
			b.serveInventory(w, r)
			return
		}
	case "/submit":
		var order broker.LimitOrder
		if replayclient.DecodeMessage(r.Body, 8192, &order) != nil {
			order = broker.LimitOrder{}
		}
		value, err = b.submit(ctx, order)
	case "/cancel", "/lookup", "/fills":
		var ref broker.OrderRef
		if replayclient.DecodeMessage(r.Body, 8192, &ref) != nil {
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
		var page replayclient.EventPage
		if replayclient.DecodeMessage(r.Body, 8192, &page) != nil {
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

func (b *Book) serveInventory(w http.ResponseWriter, r *http.Request) {
	if b.inventoryOff.Load() {
		respond(w, nil, broker.ErrUnavailable)
		return
	}
	v, err := b.inventory(r.Context())
	respond(w, v, err)
}

// Serve accepts only a Unix listener. Closing the listener stops the fixture.
func (b *Book) Serve(l *net.UnixListener) error {
	lifetime, stop := context.WithCancel(context.Background())
	defer stop()
	server := http.Server{BaseContext: func(net.Listener) context.Context { return lifetime }, Handler: http.HandlerFunc(b.handle), ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 8192}
	return server.Serve(l)
}

// Client is the same Unix-only adapter used by the application's reconciliation worker.
type Client = replayclient.Client

func Dial(socket string, scope broker.Scope) (*Client, error) {
	return replayclient.Dial(socket, scope)
}

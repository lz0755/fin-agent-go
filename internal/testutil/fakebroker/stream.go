package fakebroker

import (
	"net/http"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"golang.org/x/net/websocket"
)

// SetStreamAvailable is a fixture-owner fault control. The independent HTTP read service remains available.
func (b *Book) SetStreamAvailable(available bool) {
	b.streamMu.Lock()
	defer b.streamMu.Unlock()
	unavailable := !available
	if b.streamOff == unavailable {
		return
	}
	close(b.streamCut)
	b.streamCut = make(chan struct{})
	b.streamOff = unavailable
}

// SetInventoryAvailable controls only the independent account read in offline fault scenarios.
func (b *Book) SetInventoryAvailable(available bool) { b.inventoryOff.Store(!available) }

func (b *Book) serveStream(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Origin") != "http://fixture" || r.URL.RawQuery != "" {
		http.Error(w, "invalid replay subscription", http.StatusForbidden)
		return
	}
	b.streamMu.Lock()
	off, cut := b.streamOff, b.streamCut
	b.streamMu.Unlock()
	if off {
		http.Error(w, "stream disconnected", http.StatusServiceUnavailable)
		return
	}
	websocket.Handler(func(ws *websocket.Conn) {
		ctx := r.Context()
		s, err := b.load(ctx, nil)
		if err != nil {
			return
		}
		cursor := int64(len(s.Deliveries))
		send := func(kind string, items []broker.Delivery) error {
			if err := ws.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
				return err
			}
			return websocket.JSON.Send(ws, broker.ReplayStreamFrame{Kind: kind, Scope: b.scope, Cursor: cursor, Deliveries: items})
		}
		if send("READY", nil) != nil {
			return
		}
		heartbeat := time.NewTicker(2 * time.Second)
		defer heartbeat.Stop()
		for {
			// Subscribe before reading, so a concurrent commit cannot slip between an empty page and sleep.
			b.streamMu.Lock()
			changed := b.deliverySignal
			b.streamMu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-cut:
				return
			default:
			}
			page, err := b.events(ctx, cursor, 100)
			if err != nil {
				return
			}
			if len(page) > 0 {
				cursor = page[len(page)-1].Cursor
				if send("EVENTS", page) != nil {
					return
				}
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-cut:
				return
			case <-changed:
			case <-heartbeat.C:
				if send("HEARTBEAT", nil) != nil {
					return
				}
			}
		}
	}).ServeHTTP(w, r)
}

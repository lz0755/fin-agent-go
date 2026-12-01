package replayclient

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"golang.org/x/net/websocket"
)

var _ broker.ReplayStreamSource = (*Client)(nil)

// Watch upgrades an already-connected Unix socket. Neither the HTTP host nor any peer-supplied URL is dialed.
func (c *Client) Watch(ctx context.Context, receive func(broker.ReplayStreamFrame) error) error {
	cfg, err := websocket.NewConfig("ws://fixture/order-stream", "http://fixture")
	if err != nil {
		return err
	}
	cfg.Header.Set("X-Fixture-Account", c.scope.AccountID)
	cfg.Header.Set("X-Fixture-Epoch", strconv.FormatInt(c.scope.Epoch, 10))
	dialer := net.Dialer{Timeout: 3 * time.Second}
	raw, err := dialer.DialContext(ctx, "unix", c.socket)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return broker.ErrUnavailable
	}
	defer raw.Close()
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	if err = raw.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	ws, err := websocket.NewClient(cfg, raw)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return broker.ErrUnavailable
	}
	ws.MaxPayloadBytes = broker.MaxStreamFrame
	previous := int64(-1)
	for {
		if err = ws.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
			return err
		}
		var data []byte
		if err = websocket.Message.Receive(ws, &data); err != nil {
			if errors.Is(err, websocket.ErrFrameTooLarge) {
				return &broker.StreamFault{Reason: "FRAME_TOO_LARGE"}
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return broker.ErrUnavailable
		}
		var wire struct {
			broker.ReplayStreamFrame
			Cursor *int64 `json:"cursor"`
		}
		if config.Decode(data, &wire) != nil || wire.Cursor == nil {
			return &broker.StreamFault{Reason: "MALFORMED_FRAME", Payload: data}
		}
		f := wire.ReplayStreamFrame
		f.Cursor = *wire.Cursor
		if fault := frameIssue(c.scope, f, previous); fault != "" {
			return &broker.StreamFault{Reason: fault, Payload: data}
		}
		previous = f.Cursor
		if f.Kind != "HEARTBEAT" {
			if err = receive(f); err != nil {
				return err
			}
		}
	}
}

func frameIssue(scope broker.Scope, f broker.ReplayStreamFrame, previous int64) string {
	if f.Scope != scope {
		return "STREAM_SCOPE_MISMATCH"
	}
	if f.Cursor < 0 {
		return "INVALID_CURSOR"
	}
	if previous < 0 {
		if f.Kind != "READY" || len(f.Deliveries) != 0 {
			return "INVALID_GREETING"
		}
		return ""
	}
	switch f.Kind {
	case "HEARTBEAT":
		if f.Cursor != previous || len(f.Deliveries) != 0 {
			return "INVALID_HEARTBEAT"
		}
	case "EVENTS":
		if len(f.Deliveries) == 0 || len(f.Deliveries) > 100 || f.Cursor <= previous || f.Cursor-previous != int64(len(f.Deliveries)) {
			return "STREAM_CURSOR_GAP"
		}
		for i, d := range f.Deliveries {
			if d.Cursor != previous+int64(i)+1 {
				return "STREAM_CURSOR_GAP"
			}
			if !broker.ValidDelivery(scope, d) {
				return "INVALID_STREAM_DELIVERY"
			}
		}
	default:
		return "INVALID_FRAME_KIND"
	}
	return ""
}

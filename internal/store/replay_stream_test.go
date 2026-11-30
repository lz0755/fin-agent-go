package store

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
)

type watchFunc func(context.Context, func(broker.ReplayStreamFrame) error) error

func (f watchFunc) Watch(ctx context.Context, recv func(broker.ReplayStreamFrame) error) error {
	return f(ctx, recv)
}

func TestReplayStreamBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var attempts atomic.Int32
		source := watchFunc(func(context.Context, func(broker.ReplayStreamFrame) error) error {
			if attempts.Add(1) == 7 {
				time.Sleep(31 * time.Second)
			}
			return broker.ErrUnavailable
		})
		updates, stop := watchReplayStream(t.Context(), source)
		for i, want := range []time.Duration{1, 2, 4, 8, 15, 15, 1} {
			n := <-updates
			if n.retry != want*time.Second || n.failure != broker.ErrUnavailable || attempts.Load() != int32(i+1) {
				t.Fatal(attempts.Load(), n)
			}
		}
		if elapsed := time.Since(started); elapsed != 76*time.Second {
			t.Fatal(elapsed)
		}
		stop()
		time.Sleep(time.Minute)
		if attempts.Load() != 7 {
			t.Fatal(attempts.Load())
		}
	})
}

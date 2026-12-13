//go:build integration

package integration

import (
	"crypto/rand"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func TestReplayConsoleWorkingOrders(t *testing.T) {
	f := newEpochFixture(t, fakebroker.Script{})
	ctx := t.Context()
	op := f.riskOperator()
	op.Now = f.cfg.Now
	if _, err := op.ConsoleBoard(ctx, f.a.b); err != nil {
		t.Fatal(err)
	}
	for n := range 100 {
		p := f.a.create(t, fmt.Sprintf("history-%d", n), atPar("BUY", "0.1"))
		i, err := p.confirm(ctx, f.a.book)
		if err != nil {
			t.Fatal(n, err)
		}
		result, err := op.ConsoleWrite(ctx, f.a.b, "cancel", "", i.ID, store.ConsoleAction{Key: fmt.Sprintf("close-%d", n), Expected: "READY"})
		if err != nil || result.State != "ABORTED" {
			t.Fatal(n, result, err)
		}
	}
	s := f.open(t)
	if i, err := s.NextReady(ctx); err != nil || i.ID != f.intent.ID || i.State != "ACKNOWLEDGED" {
		t.Fatal(i, err)
	}
	s.Close()
	board, err := op.ConsoleBoard(ctx, f.a.b)
	orders := board.Orders
	if err != nil || orders.Total != 101 || len(orders.Recent) != 100 || len(orders.Active) != 1 || orders.Active[0].IntentID != f.intent.ID || orders.Active[0].ReservedAsset != "USDT" {
		t.Fatal(orders.Total, len(orders.Recent), orders.Active, err)
	}
	for _, order := range orders.Recent {
		if order.IntentState != "ABORTED" {
			t.Fatal(order)
		}
	}
	origin, _ := consoleListener(t, f)
	token := rand.Text() + rand.Text()
	startConsole(t, f, origin, rand.Text()+rand.Text(), token)
	runConsoleBrowser(t, origin, token, "history")
	board, err = op.ConsoleBoard(ctx, f.a.b)
	if err != nil || len(board.Orders.Active) != 1 || board.Orders.Active[0].CancelState != "REQUESTED" {
		t.Fatal(board.Orders.Active, err)
	}
}

func TestReplayConsoleOverdueOrder(t *testing.T) {
	ctx := t.Context()
	f := epochFixtureAt(t, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply}}}, "1000", "0", time.Now().UnixMilli()-62000)
	s := f.open(t)
	if _, err := s.NextReady(ctx); !errors.Is(err, broker.ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	s.Close()
	op := f.riskOperator()
	for _, delta := range []int64{60000, 60001} {
		op.Now = replayClock(f.clock.Load() + delta)
		board, err := op.ConsoleBoard(ctx, f.a.b)
		o := board.Orders
		if err != nil || len(o.Active) != 1 || o.Unknown != 1 || o.OldestUnknown != f.clock.Load() || o.Manual != int(delta-60000) || o.Active[0].ManualReview != (delta > 60000) {
			t.Fatal(delta, o, err)
		}
	}
	origin, _ := consoleListener(t, f)
	token := rand.Text() + rand.Text()
	startConsole(t, f, origin, rand.Text()+rand.Text(), token)
	runConsoleBrowser(t, origin, token, "overdue")
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "20.02"}, 1, 1, 1, 0)
}

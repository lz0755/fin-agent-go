//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func exchangeDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := store.Open(t.Context(), os.Getenv("FIN_FAKE_BROKER_DATABASE_URL"), true)
	if err != nil {
		t.Fatal("dedicated exchange DB (use make test-offline):", err)
	}
	t.Cleanup(pool.Close)
	var name string
	if err = pool.QueryRow(t.Context(), "SELECT current_database()").Scan(&name); err != nil || name != "fixture_exchange" {
		t.Fatal("wrong fixture database", name, err)
	}
	return pool
}

func newScope() broker.Scope {
	return broker.Scope{Venue: config.Replay.Venue(), AccountID: rand.Text(), Epoch: 1}
}

func listenBook(t *testing.T, book *fakebroker.Book, scope broker.Scope) (*fakebroker.Client, string, func()) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "venue.sock")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- book.Serve(l) }()
	stop := sync.OnceFunc(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Errorf("serve: %v", err)
		}
	})
	t.Cleanup(stop)
	c, err := fakebroker.Dial(path, scope)
	if err != nil {
		t.Fatal(err)
	}
	return c, path, stop
}

func newExchange(t *testing.T, script fakebroker.Script) (*fakebroker.Book, *fakebroker.Client) {
	t.Helper()
	scope := newScope()
	book, err := fakebroker.Open(t.Context(), exchangeDB(t), scope, script)
	if err != nil {
		t.Fatal(err)
	}
	c, _, _ := listenBook(t, book, scope)
	return book, c
}

func fixedOrder(id string) broker.LimitOrder {
	return broker.LimitOrder{Symbol: "BTCUSDT", ClientOrderID: id, Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Price: "100.01", Quantity: "1"}
}
func known(o broker.ExternalOrder) broker.OrderRef {
	return broker.OrderRef{Symbol: o.Symbol, OrderID: o.ID}
}

func TestFakeBrokerFilledClientIDReuse(t *testing.T) {
	ctx := t.Context()
	book, client := newExchange(t, fakebroker.Script{})
	order := fixedOrder("filled-id")
	order.Side = "SELL"
	first, err := client.Submit(ctx, order)
	if err != nil || first.Status != "NEW" {
		t.Fatal(first, err)
	}
	if _, err = book.Fill(ctx, known(first), "1", "100"); !errors.Is(err, broker.ErrRejected) {
		t.Fatal("fill below sell limit", err)
	}
	fill1, err := book.Fill(ctx, known(first), "0.999999999999999999", "100.02")
	if err != nil {
		t.Fatal(err)
	}
	fill2, err := book.Fill(ctx, known(first), "0.000000000000000001", "100.01")
	if err != nil || fill1.TradeID == fill2.TradeID {
		t.Fatal(fill2, err)
	}
	second, err := client.Submit(ctx, order)
	if err != nil || second.ID == first.ID || second.Executed != "0" || second.Status != "NEW" {
		t.Fatal("filled client ID was masked", second, err)
	}
	ref := broker.OrderRef{Symbol: order.Symbol, ClientOrderID: order.ClientOrderID}
	latest, err := client.Lookup(ctx, ref)
	if err != nil || latest.ID != second.ID {
		t.Fatal(latest, err)
	}
	old, err := client.Lookup(ctx, known(first))
	if err != nil || old.Status != "FILLED" || old.Executed != "1" {
		t.Fatal(old, err)
	}
	fills, err := client.Fills(ctx, known(first))
	if err != nil || len(fills) != 2 || fills[1] != fill2 {
		t.Fatal(fills, err)
	}
	newFills, err := client.Fills(ctx, known(second))
	if err != nil || len(newFills) != 0 {
		t.Fatal(newFills, err)
	}
	stats, err := book.Counts(ctx)
	if err != nil || stats.SubmitReceipts != 2 || stats.ExternalOrders != 2 || stats.Fills != 2 {
		t.Fatal(stats, err)
	}
	t.Logf("same_client_id=true submit_calls=2 broker_received=%d external_orders=%d external_order_ids=[%d,%d] fills=%d", stats.SubmitReceipts, stats.ExternalOrders, first.ID, second.ID, stats.Fills)
}

func TestFakeBrokerPartialCancelAndRedelivery(t *testing.T) {
	ctx := t.Context()
	book, c := newExchange(t, fakebroker.Script{Cancels: []string{fakebroker.DropReply}})
	r := fixedOrder("partial")
	o, err := c.Submit(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Submit(ctx, r); !errors.Is(err, broker.ErrRejected) {
		t.Fatal("open ID was reused", err)
	}
	ref := known(o)
	if _, err = book.Fill(ctx, ref, "0.4", "100.02"); !errors.Is(err, broker.ErrRejected) {
		t.Fatal("fill above buy limit", err)
	}
	fill, err := book.Fill(ctx, ref, "0.4", "100")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Cancel(ctx, ref); !errors.Is(err, broker.ErrOutcomeUnknown) {
		t.Fatal("lost cancel reply", err)
	}
	latest, err := c.Lookup(ctx, ref)
	if err != nil || latest.Status != "CANCELED" || latest.Executed != "0.4" {
		t.Fatal(latest, err)
	}
	if _, err = book.Fill(ctx, ref, "0.6", "99"); !errors.Is(err, broker.ErrRejected) {
		t.Fatal("fill after cancel", err)
	}
	if err = book.Redeliver(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err = book.Redeliver(ctx, 1); err != nil {
		t.Fatal(err)
	}
	first, err := c.Events(ctx, 0, 3)
	if err != nil || len(first) != 3 {
		t.Fatal(first, err)
	}
	second, err := c.Events(ctx, first[2].Cursor, 3)
	if err != nil || len(second) != 2 {
		t.Fatal(second, err)
	}
	if first[2].Event.Order.Status != "CANCELED" || first[1].Event.Order.Executed != "0.4" || first[1].Event.Fill == nil || *first[1].Event.Fill != fill {
		t.Fatal(first)
	}
	if !reflect.DeepEqual(second[0].Event, first[1].Event) || !reflect.DeepEqual(second[1].Event, first[0].Event) || second[1].Cursor != 5 {
		t.Fatal("unstable redelivery", second)
	}
	fills, err := c.Fills(ctx, ref)
	if err != nil || !reflect.DeepEqual(fills, []broker.Fill{fill}) {
		t.Fatal("duplicate external fill", fills, err)
	}
	after, err := c.Events(ctx, 5, 10)
	if err != nil || len(after) != 0 {
		t.Fatal(after, err)
	}
	if _, err = c.Events(ctx, 6, 10); !errors.Is(err, evidence.ErrInvalid) {
		t.Fatal("unknown cursor", err)
	}
	stats, err := book.Counts(ctx)
	if err != nil || stats.CancelReceipts != 1 || stats.ExternalOrders != 1 || stats.Fills != 1 || stats.Events != 3 || stats.Deliveries != 5 {
		t.Fatal(stats, err)
	}
	t.Logf("cancel_receipts=%d status=%s executed=%s fills=%d events=%d deliveries=%d", stats.CancelReceipts, latest.Status, latest.Executed, stats.Fills, stats.Events, stats.Deliveries)
}

func TestFakeBrokerEpochsAndScript(t *testing.T) {
	ctx := t.Context()
	pool := exchangeDB(t)
	a := newScope()
	script := fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.Reject}}}
	book, err := fakebroker.Open(ctx, pool, a, script)
	if err != nil {
		t.Fatal(err)
	}
	c, _, _ := listenBook(t, book, a)
	req := fixedOrder("epoch-order")
	if _, err = c.Submit(ctx, req); !errors.Is(err, broker.ErrRejected) {
		t.Fatal(err)
	}
	if _, err = c.Lookup(ctx, broker.OrderRef{Symbol: req.Symbol, ClientOrderID: req.ClientOrderID}); !errors.Is(err, broker.ErrOrderNotFound) {
		t.Fatal(err)
	}
	o, err := c.Submit(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fakebroker.Open(ctx, pool, a, fakebroker.Script{}); err == nil {
		t.Fatal("scenario overwritten")
	}
	b := a
	b.Epoch++
	fresh, err := fakebroker.Open(ctx, pool, b, fakebroker.Script{})
	if err != nil {
		t.Fatal(err)
	}
	next, path, _ := listenBook(t, fresh, b)
	stale, err := fakebroker.Dial(path, a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stale.Submit(ctx, req); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("stale client accepted", err)
	}
	stats, err := fresh.Counts(ctx)
	if err != nil || stats != (fakebroker.Counts{}) {
		t.Fatal(stats, err)
	}
	newOrder, err := next.Submit(ctx, req)
	if err != nil || newOrder.ID != o.ID || newOrder.Scope == o.Scope {
		t.Fatal("ID reuse did not remain scoped", newOrder, err)
	}
	bad := req
	bad.TimeInForce = "IOC"
	if _, err = next.Submit(ctx, bad); !errors.Is(err, broker.ErrRejected) {
		t.Fatal("invalid order accepted", err)
	}
	original, err := book.Counts(ctx)
	if err != nil || original.SubmitReceipts != 2 || original.ExternalOrders != 1 {
		t.Fatal(original, err)
	}
	mainnet := a
	mainnet.Venue = "live"
	if _, err = fakebroker.Open(ctx, pool, mainnet, script); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("non-fixture venue", err)
	}
}

func TestFakeBrokerConcurrentWireRequests(t *testing.T) {
	book, c := newExchange(t, fakebroker.Script{})
	ctx := t.Context()
	r := fixedOrder("concurrent")
	const n = 8
	results := make(chan error, n)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() { _, err := c.Submit(ctx, r); results <- err })
	}
	wg.Wait()
	close(results)
	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
		} else if !errors.Is(err, broker.ErrRejected) {
			t.Fatal(err)
		}
	}
	if accepted != 1 {
		t.Fatal("accepted", accepted)
	}
	ref := broker.OrderRef{Symbol: r.Symbol, OrderID: 1}
	results = make(chan error, 2)
	for range 2 {
		wg.Go(func() { _, err := book.Fill(ctx, ref, "0.7", "100"); results <- err })
	}
	wg.Wait()
	close(results)
	accepted = 0
	for err := range results {
		if err == nil {
			accepted++
		} else if !errors.Is(err, broker.ErrRejected) {
			t.Fatal(err)
		}
	}
	o, err := c.Lookup(ctx, ref)
	if err != nil || accepted != 1 || o.Executed != "0.7" || o.Status != "PARTIALLY_FILLED" {
		t.Fatal(accepted, o, err)
	}
	stats, err := book.Counts(ctx)
	if err != nil || stats.SubmitReceipts != n || stats.ExternalOrders != 1 || stats.Fills != 1 {
		t.Fatal(stats, err)
	}
}

type processResult struct {
	TradeID        int64
	FilledQuantity string
	SubmitCalls    int    `json:"submit_calls"`
	FirstLookup    string `json:"first_lookup,omitempty"`
	Status         string `json:"status"`
	OrderID        int64  `json:"order_id,omitempty"`
}

// The child inherits the fixture socket address only. It never sees a PostgreSQL DSN.
func clientProcess(t *testing.T, role string) {
	t.Helper()
	scope := broker.Scope{Venue: config.Replay.Venue(), AccountID: os.Getenv("FIN_FIXTURE_ACCOUNT"), Epoch: 1}
	c, err := fakebroker.Dial(os.Getenv("FIN_FIXTURE_SOCKET"), scope)
	if err != nil {
		t.Fatal(err)
	}
	r := fixedOrder("restart-order")
	result := processResult{}
	switch role {
	case "submit":
		result.SubmitCalls++
		_, err = c.Submit(t.Context(), r)
		if !errors.Is(err, broker.ErrOutcomeUnknown) {
			t.Fatal("expected committed reply loss", err)
		}
		result.Status = err.Error()
	case "read":
		ref := broker.OrderRef{Symbol: r.Symbol, ClientOrderID: r.ClientOrderID}
		if _, err = c.Lookup(t.Context(), ref); !errors.Is(err, broker.ErrOrderNotFound) {
			t.Fatal("expected delayed visibility", err)
		}
		result.FirstLookup = err.Error()
		o, err := c.Lookup(t.Context(), ref)
		if err != nil {
			t.Fatal(err)
		}
		result.Status = o.Status
		result.OrderID = o.ID
		fills, err := c.Fills(t.Context(), known(o))
		if err != nil || len(fills) != 1 || fills[0].Quantity != o.Executed {
			t.Fatal("persisted fill mismatch", fills, o, err)
		}
		result.TradeID = fills[0].TradeID
		result.FilledQuantity = fills[0].Quantity
	default:
		t.Fatal("unknown process action")
	}
	pipe := os.NewFile(3, "probe-result")
	if err = json.NewEncoder(pipe).Encode(result); err != nil {
		t.Fatal(err)
	}
	if err = pipe.Close(); err != nil {
		t.Fatal(err)
	}
	if role == "submit" {
		// Stay alive until the parent kills this process at the observed boundary.
		_, _ = io.Copy(io.Discard, os.Stdin)
	}
}

func runClientProcess(t *testing.T, scope broker.Scope, socket, role string) processResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFakeBrokerLostResponseAcrossProcesses$", "-test.count=1")
	cmd.Env = []string{"FIN_FIXTURE_ROLE=" + role, "FIN_FIXTURE_SOCKET=" + socket, "FIN_FIXTURE_ACCOUNT=" + scope.AccountID}
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	defer write.Close()
	cmd.ExtraFiles = []*os.File{write}
	var log bytes.Buffer
	cmd.Stdout = &log
	cmd.Stderr = &log
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = write.Close()
	var result processResult
	readErr := json.NewDecoder(read).Decode(&result)
	if role == "submit" || readErr != nil {
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()
	if readErr != nil {
		t.Fatalf("%s process result: %v, %v, %s", role, readErr, waitErr, log.String())
	}
	if role == "submit" {
		var exit *exec.ExitError
		if !errors.As(waitErr, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("crash boundary: %v %s", waitErr, log.String())
		}
	} else if waitErr != nil {
		t.Fatal(waitErr, log.String())
	}
	return result
}

func TestFakeBrokerLostResponseAcrossProcesses(t *testing.T) {
	if role := os.Getenv("FIN_FIXTURE_ROLE"); role != "" {
		clientProcess(t, role)
		return
	}
	ctx := t.Context()
	data, err := os.ReadFile("../evals/fixtures/broker-response-loss-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var script fakebroker.Script
	if err = config.Decode(data, &script); err != nil {
		t.Fatal(err)
	}
	scope := newScope()
	book, err := fakebroker.Open(ctx, exchangeDB(t), scope, script)
	if err != nil {
		t.Fatal(err)
	}
	_, socket, stop := listenBook(t, book, scope)
	first := runClientProcess(t, scope, socket, "submit")
	if first.SubmitCalls != 1 || first.Status != broker.ErrOutcomeUnknown.Error() {
		t.Fatal(first)
	}
	before, err := book.Counts(ctx)
	if err != nil || before.SubmitReceipts != 1 || before.ExternalOrders != 1 || before.LookupReceipts != 0 {
		t.Fatal(before, err)
	}
	// The exchange trades while the submitting application is down.
	trade, err := book.Fill(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.25", "100")
	if err != nil {
		t.Fatal(err)
	}
	stop()
	// Replace both the HTTP service and its DB pool before starting the reader process.
	reopened, err := fakebroker.Open(ctx, exchangeDB(t), scope, script)
	if err != nil {
		t.Fatal(err)
	}
	_, freshSocket, _ := listenBook(t, reopened, scope)
	second := runClientProcess(t, scope, freshSocket, "read")
	if second.SubmitCalls != 0 || second.FirstLookup != broker.ErrOrderNotFound.Error() || second.Status != "PARTIALLY_FILLED" || second.OrderID != 1 || second.TradeID != trade.TradeID || second.FilledQuantity != "0.25" {
		t.Fatal(second)
	}
	after, err := reopened.Counts(ctx)
	if err != nil || after.SubmitReceipts != 1 || after.LookupReceipts != 2 || after.ExternalOrders != 1 || after.Fills != 1 || after.Events != 2 {
		t.Fatal(after, err)
	}
	t.Logf("client_exit=SIGKILL submit_calls=%d broker_received=%d external_orders=%d post_restart_submit_calls=%d lookups=%d first_lookup=%s final_order=%s fills=%d filled_quantity=%s",
		first.SubmitCalls, after.SubmitReceipts, after.ExternalOrders, second.SubmitCalls, after.LookupReceipts, second.FirstLookup, second.Status, after.Fills, second.FilledQuantity)
}

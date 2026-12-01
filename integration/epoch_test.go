//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type epochFixture struct {
	senderFixture
	archive      store.Archive
	dsn, cfgFile string
}

func newEpochFixture(t *testing.T, script fakebroker.Script) epochFixture {
	t.Helper()
	return epochFixtureWithFunds(t, script, "1000", "0")
}

func epochFixtureWithFunds(t *testing.T, script fakebroker.Script, cash, btc string) epochFixture {
	t.Helper()
	return epochFixtureAt(t, script, cash, btc, time.Now().UnixMilli()-30)
}

func epochFixtureAt(t *testing.T, script fakebroker.Script, cash, btc string, at int64) epochFixture {
	t.Helper()
	p, dsn := recoveryDatabase(t)
	ar, accounts, fx := setupOn(t, p)
	accounts.AccountID = "epoch-" + rand.Text()
	a := seedCapacity(t, accounts, fx.Account, capacityBalances(cash, btc), at)
	return epochFixture{senderForAccount(t, a, "BUY", "0.2", script), ar, dsn, recoveryConfig(t, accounts.AccountID, ar.Dir)}
}
func (f epochFixture) cmd(ctx context.Context, args ...string) *exec.Cmd {
	c := recoveryCommand(ctx, f.dsn, f.cfgFile, args...)
	c.Env = append(c.Env, "GORACE=atexit_sleep_ms=0")
	return c
}
func (f epochFixture) quotes(t *testing.T, price string) {
	t.Helper()
	s := drawdownSnapshot(f.a.snapshot, time.Now().UnixMilli(), price)
	path := filepath.Join(t.TempDir(), "quotes.json")
	body, err := json.Marshal(s.Quotes)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Observations int `json:"observations"`
	}
	cliJSON(t, f.cmd(t.Context(), "import-replay-quotes", path), &receipt, "")
	if receipt.Observations != len(s.Quotes) {
		t.Fatal(receipt)
	}
}
func (f epochFixture) begin(t *testing.T) store.EpochReset {
	t.Helper()
	var r store.EpochReset
	cliJSON(t, f.cmd(t.Context(), "begin-epoch-reset", f.cfg.RuntimeDir, "reset-1"), &r, "")
	if r.Previous != f.a.b.Epoch || r.Next <= r.Previous || r.Phase != "PAUSED" || r.Actor != f.a.b.OwnerID {
		t.Fatal(r)
	}
	return r
}
func (f epochFixture) replacement(t *testing.T, r store.EpochReset, balances []ledger.Balance) (*fakebroker.Book, *countedVenue, string) {
	t.Helper()
	scope := f.venue.Scope()
	scope.Epoch = r.Next
	book, err := f.exchange.Reset(t.Context(), scope, balances)
	if err != nil {
		t.Fatal(err)
	}
	c, path, _ := listenBook(t, book, scope)
	return book, &countedVenue{Client: c}, path
}
func (f epochFixture) review(t *testing.T, path string) store.EpochReset {
	t.Helper()
	var r store.EpochReset
	cliJSON(t, f.cmd(t.Context(), "review-epoch-reset", f.cfg.RuntimeDir, "reset-1", f.socket, path), &r, "")
	if r.Phase != "REVIEWED" || len(r.ReviewHash) != 64 || r.Evidence == nil {
		t.Fatal(r)
	}
	return r
}
func (f epochFixture) confirm(t *testing.T, path, hash string) store.EpochReset {
	t.Helper()
	var r store.EpochReset
	cliJSON(t, f.cmd(t.Context(), "confirm-epoch-reset", f.cfg.RuntimeDir, "reset-1", f.socket, path, hash), &r, "")
	if r.Phase != "CONFIRMED" || r.ConfirmedAt < r.ReviewedAt || r.ReviewHash != hash {
		t.Fatal(r)
	}
	return r
}
func (f epochFixture) audit(t *testing.T, epoch int64, kind string) []map[string]any {
	t.Helper()
	var p store.EpochAuditPage
	cliJSON(t, f.cmd(t.Context(), "epoch-audit", strconv.FormatInt(epoch, 10), kind), &p, "")
	if p.Epoch != epoch || p.Kind != kind || p.Account != f.a.b.AccountID {
		t.Fatal(p)
	}
	rows := []map[string]any{}
	for _, raw := range p.Records {
		var value map[string]any
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, value)
	}
	return rows
}

func TestReplayEpochA14AcrossProcesses(t *testing.T) {
	ctx := t.Context()
	f := newEpochFixture(t, fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.Accept}, {Reply: fakebroker.DropReply, HiddenLookups: 3}}})
	s := f.open(t)
	fillSubmit(t, f.senderFixture, s)
	_, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "99", "0.0198", "USDT", f.clock.Add(1))
	if err != nil {
		t.Fatal(err)
	}
	observeInventory(t, &f.senderFixture)
	if _, err = s.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	if r := filledReport(t, f.senderFixture, 1); r.Recent[0].ReservedAmount != "0" {
		t.Fatal(r)
	}
	f.a.book.Now = f.cfg.Now
	unknown, err := f.a.create(t, "lost-reply", atPar("BUY", "0.3")).confirm(ctx, f.a.book)
	if err != nil {
		t.Fatal(err)
	}
	ready, err := f.a.create(t, "never-sent", atPar("BUY", "0.1")).confirm(ctx, f.a.book)
	if err != nil {
		t.Fatal(err)
	}
	pending := f.a.create(t, "pending-before-reset", atPar("BUY", "0.1"))
	if i, err := s.NextReady(ctx); !errors.Is(err, broker.ErrOutcomeUnknown) || i.ID != unknown.ID {
		t.Fatal(i, err)
	}
	// Neither a second directory nor a different application database in the same directory can take a live owner's place.
	cliJSON(t, f.cmd(ctx, "begin-epoch-reset", f.cfg.RuntimeDir, "reset-1"), nil, "SENDER_ALREADY_ACTIVE")
	cliJSON(t, f.cmd(ctx, "begin-epoch-reset", t.TempDir(), "reset-1"), nil, "SENDER_ALREADY_ACTIVE")
	s.Close()
	atPause := f.begin(t)
	if atPause.Old.Pending != 1 || atPause.Old.Ready != 1 || atPause.Old.Unknown != 1 || atPause.Old.Reserved != 2 || atPause.Old.Mapped != 1 || atPause.Old.Fills != 1 {
		t.Fatal(atPause)
	}
	if duplicate := f.begin(t); duplicate.Next != atPause.Next || duplicate.PausedAt != atPause.PausedAt {
		t.Fatal(duplicate)
	}
	cliJSON(t, f.cmd(ctx, "begin-epoch-reset", f.cfg.RuntimeDir, "different"), nil, "EPOCH_RESET_PAUSED")
	if _, err = pending.confirm(ctx, f.a.book); !errors.Is(err, store.ErrEpochPaused) {
		t.Fatal(err)
	}
	if _, err = f.a.book.RequestReplayCancel(ctx, f.a.b, f.intent.ID, "old-cancel"); !errors.Is(err, store.ErrEpochPaused) {
		t.Fatal(err)
	}
	if sender, err := store.OpenReplaySender(ctx, f.cfg, f.venue); sender != nil || !errors.Is(err, store.ErrEpochPaused) {
		t.Fatal(sender, err)
	}
	var current store.AccountState
	cliJSON(t, f.cmd(ctx, "account"), &current, "")
	if current.Epoch != atPause.Previous || !current.ResetPaused {
		t.Fatal(current)
	}
	newBook, newVenue, path := f.replacement(t, atPause, capacityBalances("5000", "0"))
	cliJSON(t, f.cmd(ctx, "review-epoch-reset", f.cfg.RuntimeDir, "reset-1", f.socket, f.socket), nil, evidence.ErrScope.Error())
	r := f.review(t, path)
	if len(r.Evidence.Archived.Fills) != 1 || len(r.Evidence.Archived.OpenOrders) != 1 || r.Evidence.NAV != "5000" {
		t.Fatal(r)
	}
	cliJSON(t, f.cmd(ctx, "confirm-epoch-reset", f.cfg.RuntimeDir, "reset-1", f.socket, path, strings.Repeat("0", 64)), nil, "EPOCH_RESET_REVIEW_REQUIRED")
	f.quotes(t, "100")
	final := f.confirm(t, path, r.ReviewHash)
	// A new process can recover a confirmed command even with the independent ledgers offline.
	f.exchange.SetInventoryAvailable(false)
	newBook.SetInventoryAvailable(false)
	if dup := f.confirm(t, path, r.ReviewHash); dup.ConfirmedAt != final.ConfirmedAt || dup.Next != r.Next {
		t.Fatal(dup)
	}
	f.exchange.SetInventoryAvailable(true)
	newBook.SetInventoryAvailable(true)
	cliJSON(t, f.cmd(ctx, "account"), &current, "")
	if current.ResetPaused || current.Epoch != r.Next || current.Version <= r.Version || current.Baseline == nil || current.Baseline.Start != final.ConfirmedAt ||
		current.Baseline.NAV != "5000" || current.DayPnL == nil || *current.DayPnL != "0" || current.Drawdown.HaltAt != 0 {
		t.Fatal(current)
	}
	if _, err = pending.confirm(ctx, f.a.book); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if _, err = f.a.book.ReviseAmount(ctx, f.a.b, pending.v.Reference(), "20", f.a.rules); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	// Re-deliver a valid but old balance observation *after* the new baseline.
	delayed := drawdownSnapshot(f.a.snapshot, time.Now().UnixMilli(), "100")
	if err = f.a.accounts.RecordForEpoch(ctx, r.Previous, delayed, delayed.ObservedAt, true); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if err = f.a.accounts.Record(ctx, delayed, delayed.ObservedAt, true); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if _, err = f.a.accounts.ObserveReplay(ctx, f.venue); !errors.Is(err, store.ErrEpochPaused) {
		t.Fatal(err)
	}
	orders := f.audit(t, r.Previous, "orders")
	if len(orders) != 3 || orders[1]["client_order_id"] != unknown.ClientOrderID || orders[1]["state"] != "SUBMISSION_UNKNOWN" || orders[1]["held_amount"] != "30.03" ||
		orders[2]["client_order_id"] != ready.ClientOrderID || orders[2]["state"] != "ABORTED" || orders[2]["held_amount"] != nil {
		t.Fatal(orders)
	}
	releases := f.audit(t, r.Previous, "dispatch")
	last := releases[len(releases)-1]
	if last["reason"] != "VENUE_EPOCH_RESET" || last["released_amount"] != "10.01" {
		t.Fatal(last)
	}
	audit := f.audit(t, r.Previous, "proposals")
	last = audit[len(audit)-1]
	if last["action"] != "RESET_INVALIDATED" || last["payload_hash"] != pending.v.PayloadHash || last["proposal_id"] != pending.v.Payload.ProposalID {
		t.Fatal(last)
	}
	if len(f.audit(t, r.Previous, "baselines")) != 1 || len(f.audit(t, r.Previous, "reviews")) != 1 || len(f.audit(t, r.Next, "orders")) != 0 || len(f.audit(t, r.Next, "fills")) != 0 {
		t.Fatal("mixed epochs")
	}
	// Execute a fresh approval through the normal sender with the same numeric venue IDs.
	f.quotes(t, "100")
	cliJSON(t, f.cmd(ctx, "observe-replay", path), &current, "")
	newAccount := f.a
	newAccount.b.Epoch = r.Next
	newAccount.snapshot = current.Snapshot
	newAccount.book.Now = time.Now
	cfg := f.cfg
	cfg.Now = time.Now
	s2, err := store.OpenReplaySender(ctx, cfg, newVenue)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if _, err = s2.Wake(ctx, f.event); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
	if _, err = s2.NextReady(ctx); !errors.Is(err, store.ErrOutboxEmpty) {
		t.Fatal(err)
	}
	newIntent, err := newAccount.create(t, "new-epoch-buy", atPar("BUY", "0.2")).confirm(ctx, newAccount.book)
	if err != nil || newIntent.ClientOrderID == f.intent.ClientOrderID || newIntent.ClientOrderID == unknown.ClientOrderID {
		t.Fatal(newIntent, err)
	}
	if i, err := s2.NextReady(ctx); err != nil || i.State != "ACKNOWLEDGED" || i.ID != newIntent.ID {
		t.Fatal(i, err)
	}
	trade, err := newBook.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.1", "99", "0.0099", "USDT", time.Now().UnixMilli())
	if err != nil || trade.TradeID != 1 {
		t.Fatal(trade, err)
	}
	f.quotes(t, "100")
	if _, err = f.a.accounts.ObserveReplay(ctx, newVenue); err != nil {
		t.Fatal(err)
	}
	if _, err = s2.SyncDeliveries(ctx); err != nil {
		t.Fatal(err)
	}
	s2.Close()
	previous, now := f.audit(t, r.Previous, "fills"), f.audit(t, r.Next, "fills")
	if len(previous) != 1 || len(now) != 1 || previous[0]["order_id"] != now[0]["order_id"] || previous[0]["trade_id"] != now[0]["trade_id"] ||
		previous[0]["quantity"] != "0.2" || now[0]["quantity"] != "0.1" || previous[0]["commission"] != "0.0198" || now[0]["commission"] != "0.0099" {
		t.Fatal(previous, now)
	}
	oldCounts, err := f.exchange.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	newCounts, err := newBook.Counts(ctx)
	if err != nil || oldCounts.SubmitReceipts != 2 || oldCounts.ExternalOrders != 2 || f.venue.submits.Load() != 2 || newCounts.SubmitReceipts != 1 || newCounts.ExternalOrders != 1 || newVenue.submits.Load() != 1 || oldCounts.CancelReceipts+newCounts.CancelReceipts != 0 {
		t.Fatal(oldCounts, newCounts, err)
	}
	t.Log("A14 old_submits=2 old_receipts=2 old_orders=2 new_submits=1 new_receipts=1 new_orders=1 automatic_replays=0 cancels=0 old_unknown_hold=30.03 proven_unsent_release=10.01 same_order_id=1 same_trade_id=1 old_fill=0.2 new_fill=0.1 opening_NAV=5000 opening_PnL=0")
}

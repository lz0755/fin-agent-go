//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type consoleClient struct {
	origin string
	cookie *http.Cookie
	csrf   string
}

// An independent HTTP client of the operator API. Credentials never enter its diagnostics.
func (c consoleClient) request(ctx context.Context, method, path string, body any) (int, json.RawMessage, []*http.Cookie, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return 0, nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.origin+path, bytes.NewReader(data))
	if err != nil {
		return 0, nil, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Origin", c.origin)
	if c.cookie != nil {
		req.AddCookie(c.cookie)
	}
	if c.csrf != "" {
		req.Header.Set("X-CSRF-Token", c.csrf)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	var raw json.RawMessage
	err = json.NewDecoder(resp.Body).Decode(&raw)
	return resp.StatusCode, raw, resp.Cookies(), err
}
func (c consoleClient) check(t *testing.T, method, path string, body any, status int, dest any) {
	t.Helper()
	got, raw, _, err := c.request(t.Context(), method, path, body)
	if err != nil || got != status {
		t.Fatalf("%s %s: status %d, expected %d, %v, response %s", method, path, got, status, err, raw)
	}
	if dest != nil {
		if err = json.Unmarshal(raw, dest); err != nil {
			t.Fatal(err)
		}
	}
}
func (c consoleClient) login(t *testing.T, token string) consoleClient {
	t.Helper()
	status, raw, cookies, err := c.request(t.Context(), "POST", "/api/operator/login", map[string]string{"token": token})
	if err != nil || status != 200 || len(cookies) != 1 {
		t.Fatal("operator login", status, len(cookies), err)
	}
	var session struct {
		CSRF    string           `json:"csrf_token"`
		Binding proposal.Binding `json:"binding"`
		Expires int64            `json:"expires_at"`
	}
	if err = json.Unmarshal(raw, &session); err != nil || session.CSRF == "" || session.Binding.Epoch < 1 || session.Expires <= time.Now().UnixMilli() {
		t.Fatal("invalid session", err)
	}
	if !cookies[0].Secure || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode || cookies[0].Path != "/" || cookies[0].Domain != "" || cookies[0].MaxAge != 1800 {
		t.Fatal("operator cookie attributes")
	}
	c.csrf, c.cookie = session.CSRF, cookies[0]
	return c
}

func TestReplayConsoleHTTPApprovals(t *testing.T) {
	ctx := t.Context()
	f := epochFixtureWithFunds(t, fakebroker.Script{}, "900", "1")
	origin, _ := consoleListener(t, f)
	read, token := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	stop := startConsole(t, f, origin, read, token)
	anon := consoleClient{origin: origin}
	const fixed = "/api/proposals/fixed"
	in := store.ConsoleAction{Key: "first-draft"}
	anon.check(t, "POST", fixed, in, 401, nil)
	anon.check(t, "POST", "/api/operator/login", map[string]string{"token": read}, 401, nil)
	client := anon.login(t, token)
	noCSRF := client
	noCSRF.csrf = ""
	noCSRF.check(t, "POST", fixed, in, 403, nil)
	client.check(t, "POST", fixed, map[string]any{"request_key": "invalid", "account_epoch": f.a.b.Epoch + 1}, 400, nil)
	client.check(t, "POST", fixed, store.ConsoleAction{Key: "invalid", Price: "1"}, 400, nil)
	other := f.a
	other.b.OwnerID = "second-operator"
	otherSelection := other.create(t, "private-proposal", etherBuy())
	if _, err := otherSelection.confirm(ctx, other.book); err != nil {
		t.Fatal(err)
	}
	client.check(t, "GET", "/api/proposals/private-proposal", nil, 404, nil)
	client.check(t, "POST", "/api/proposals/private-proposal/reject", store.ConsoleAction{Key: "wrong-owner", Number: 1, Hash: otherSelection.v.PayloadHash}, 404, nil)
	var board store.ConsoleBoard
	client.check(t, "GET", "/api/operator/overview", nil, 200, &board)
	if len(board.Proposals) != 1 || len(board.Orders.Recent) != 1 || board.Proposals[0].ProposalID != "send" || board.Orders.Recent[0].IntentID != f.intent.ID {
		t.Fatal("session list scope", board.Proposals, board.Orders.Recent)
	}
	var created, repeated, revision store.ConsoleReceipt
	client.check(t, "POST", fixed, in, 200, &created)
	client.check(t, "POST", fixed, in, 200, &repeated)
	if created != repeated || created.ProposalID == "" {
		t.Fatal(created, repeated)
	}
	path := "/api/proposals/" + created.ProposalID
	var card store.ProposalCard
	client.check(t, "GET", path, nil, 200, &card)
	if card.Preview == nil || card.Preview.Amount != "25.025" {
		t.Fatal(card)
	}
	old := store.ConsoleAction{Key: "revision", Number: 1, Hash: card.PayloadHash, Amount: "20"}
	client.check(t, "POST", path+"/revisions", old, 200, &revision)
	if revision.Version != 2 {
		t.Fatal(revision)
	}
	old.Key = "first-draft"
	client.check(t, "POST", path+"/revisions", old, 409, nil)
	old.Amount, old.Key = "", "old-confirm"
	client.check(t, "POST", path+"/approve", old, 409, nil)
	client.check(t, "GET", path, nil, 200, &card)
	if card.Preview.Amount != "20.02" || card.Payload.Version != 2 {
		t.Fatal(card)
	}
	approve := store.ConsoleAction{Key: "confirm-2", Number: 2, Hash: card.PayloadHash}
	type answer struct {
		response store.ConsoleReceipt
		err      error
	}
	done := make(chan answer, 4)
	for range 4 {
		go func() {
			status, raw, _, err := client.request(ctx, "POST", path+"/approve", approve)
			var receipt store.ConsoleReceipt
			if err == nil && status != 200 {
				err = fmt.Errorf("approval response %d: %s", status, raw)
			}
			if err == nil {
				err = json.Unmarshal(raw, &receipt)
			}
			done <- answer{receipt, err}
		}()
	}
	var winner store.ConsoleReceipt
	for range 4 {
		a := <-done
		if a.err != nil || a.response.Intent == nil || a.response.Intent.State != "READY" {
			t.Fatal(a)
		}
		if winner.Intent != nil && !reflect.DeepEqual(winner, a.response) {
			t.Fatal(winner, a.response)
		}
		winner = a.response
	}
	assertConsoleEffects(t, f, created.ProposalID, [5]int{1, 1, 1, 1, 1})
	stop()
	_ = startConsole(t, f, origin, read, token)
	client.check(t, "GET", "/api/operator/session", nil, 401, nil)
	client = anon.login(t, token)
	client.check(t, "GET", "/api/operator/receipts/confirm-2", nil, 200, &repeated)
	if !reflect.DeepEqual(repeated, winner) {
		t.Fatal(repeated, winner)
	}
	cancelPath := fmt.Sprintf("/api/orders/%d/cancel", winner.Intent.ID)
	client.check(t, "POST", cancelPath, store.ConsoleAction{Key: "wrong-state", Expected: "ACKNOWLEDGED"}, 409, nil)
	abort := store.ConsoleAction{Key: "stop-ready", Expected: "READY"}
	var stopped, repeatAbort store.ConsoleReceipt
	client.check(t, "POST", cancelPath, abort, 200, &stopped)
	client.check(t, "POST", cancelPath, abort, 200, &repeatAbort)
	if stopped.State != "ABORTED" || !reflect.DeepEqual(stopped, repeatAbort) {
		t.Fatal(stopped, repeatAbort)
	}
	assertConsoleEffects(t, f, created.ProposalID, [5]int{1, 1, 0, 1, 1})
	var proof int
	if err := f.a.book.Pool.QueryRow(ctx, `SELECT count(*) FROM replay_dispatch_events WHERE intent_id=$1 AND to_state='ABORTED' AND reason='OPERATOR_CANCEL_UNSENT'`, winner.Intent.ID).Scan(&proof); err != nil || proof != 1 {
		t.Fatal(proof, err)
	}
	client.check(t, "POST", "/api/operator/logout", struct{}{}, 200, nil)
	client.check(t, "GET", "/api/operator/session", nil, 401, nil)
	f.check(t, f.rows(t), 0, 0, 0, 0)
	t.Log("four HTTP confirmations: 1 approval, intent, hold, outbox and risk decision; READY termination: holds=0, venue submissions=0; receipt survives HTTP restart")
}

// approvals, intents, live reservations, outbox records and decisions for a single proposal
func assertConsoleEffects(t *testing.T, f epochFixture, id string, want [5]int) {
	t.Helper()
	var n [5]int
	err := f.a.book.Pool.QueryRow(t.Context(), `WITH aa AS (SELECT approval_id FROM approvals WHERE proposal_id=$1), ii AS
       (SELECT intent_id FROM order_intents JOIN aa USING(approval_id)) SELECT (SELECT count(*) FROM aa),(SELECT count(*) FROM ii),
       (SELECT count(*) FROM reservations JOIN ii USING(intent_id)),(SELECT count(*) FROM outbox JOIN ii USING(intent_id)),
       (SELECT count(*) FROM risk_decisions WHERE proposal_id=$1)`, id).Scan(&n[0], &n[1], &n[2], &n[3], &n[4])
	if err != nil || n != want {
		t.Fatal("effects", n, "wanted", want, err)
	}
}

func TestReplayConsoleReceiptCommit(t *testing.T) {
	f := epochFixtureWithFunds(t, fakebroker.Script{}, "900", "1")
	op, b, ctx := f.riskOperator(), f.a.b, t.Context()
	op.Now = replayClock(f.a.snapshot.ObservedAt)
	draft, err := op.ConsoleWrite(ctx, b, "fixed", "", 0, store.ConsoleAction{Key: "create"})
	if err != nil {
		t.Fatal(err)
	}
	card, err := op.ConsoleProposal(ctx, b, draft.ProposalID)
	if err != nil {
		t.Fatal(err)
	}
	in := store.ConsoleAction{Key: "approve", Number: 1, Hash: card.PayloadHash}
	_, err = f.a.book.Pool.Exec(ctx, `CREATE FUNCTION fail_console_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected console commit failure'; END; $$;
        CREATE CONSTRAINT TRIGGER fail_console_receipt AFTER INSERT ON replay_console_actions DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION fail_console_receipt()`)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := op.ConsoleWrite(ctx, b, "approve", draft.ProposalID, 0, in)
	if err == nil || !strings.Contains(err.Error(), "injected console commit failure") || receipt.Key != "" {
		t.Fatal(receipt, err)
	}
	assertConsoleEffects(t, f, draft.ProposalID, [5]int{})
	if _, err = op.ConsoleReceipt(ctx, b, in.Key); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal(err)
	}
	if _, err = f.a.book.Pool.Exec(ctx, "DROP TRIGGER fail_console_receipt ON replay_console_actions"); err != nil {
		t.Fatal(err)
	}
	var fault commitReplyLoss
	op.Accounts.Pool = commitFaultPool(t, f.senderFixture, &fault)
	fault.armed.Store(true)
	lost, err := op.ConsoleWrite(ctx, b, "approve", draft.ProposalID, 0, in)
	if err == nil || lost.Key != "" || fault.discarded.Load() <= 0 {
		t.Fatal(lost, err, fault.discarded.Load())
	}
	retry, err := op.ConsoleWrite(ctx, b, "approve", draft.ProposalID, 0, in)
	if err != nil || retry.Intent == nil || retry.Key != in.Key {
		t.Fatal(retry, err)
	}
	stored, err := op.ConsoleReceipt(ctx, b, in.Key)
	if err != nil || !reflect.DeepEqual(stored, retry) {
		t.Fatal(stored, retry, err)
	}
	assertConsoleEffects(t, f, draft.ProposalID, [5]int{1, 1, 1, 1, 1})
}

func TestReplayConsoleSessionEpochAndRecovery(t *testing.T) {
	f := epochFixtureWithFunds(t, fakebroker.Script{}, "900", "1")
	origin, _ := consoleListener(t, f)
	token := rand.Text() + rand.Text()
	_ = startConsole(t, f, origin, rand.Text()+rand.Text(), token)
	anon := consoleClient{origin: origin}
	first := anon.login(t, token)
	current := first.login(t, token)
	first.check(t, "GET", "/api/operator/session", nil, 401, nil)
	in := store.ConsoleAction{Key: "original"}
	current.check(t, "POST", "/api/proposals/fixed", in, 200, nil)
	marker := filepath.Join(f.cfg.RuntimeDir, "RECOVERY_REQUIRED")
	if err := os.WriteFile(marker, []byte("maintenance"), 0600); err != nil {
		t.Fatal(err)
	}
	current.check(t, "POST", "/api/proposals/fixed", store.ConsoleAction{Key: "fenced"}, 409, nil)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	reset := f.begin(t)
	current.check(t, "POST", "/api/proposals/fixed", store.ConsoleAction{Key: "paused"}, 409, nil)
	_, _, path := f.replacement(t, reset, capacityBalances("900", "1"))
	f.quotes(t, "100")
	reviewed := f.review(t, path)
	f.confirm(t, path, reviewed.ReviewHash)
	var issue map[string]string
	current.check(t, "GET", "/api/operator/overview", nil, 401, &issue)
	if issue["error"] != "SESSION_EPOCH_CHANGED" {
		t.Fatal(issue)
	}
	current.check(t, "POST", "/api/proposals/fixed", in, 401, nil)
	current = anon.login(t, token)
	current.check(t, "GET", "/api/operator/receipts/original", nil, 404, nil)
	current.check(t, "POST", "/api/proposals/fixed", in, 409, nil)
	var board store.ConsoleBoard
	current.check(t, "GET", "/api/operator/overview", nil, 200, &board)
	if board.Binding.Epoch != reset.Next || board.Pending != 0 || len(board.Orders.Recent) != 0 {
		t.Fatal(board.Binding, board.Pending, board.Orders)
	}
	f.check(t, f.rows(t), 0, 0, 0, 0)
}

func TestReplayConsoleLegacyProposalAndFinalRisk(t *testing.T) {
	ctx := t.Context()
	pool := isolatedPool(t)
	schemaThrough(t, pool, "017_replay_late_baseline.sql")
	raw, err := os.ReadFile("../evals/fixtures/replay-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture store.Fixture
	if err = config.Decode(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UnixMilli() - 20
	a := seedCapacity(t, store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "legacy-" + rand.Text()}, fixture.Account, capacityBalances("900", "1"), at)
	f := epochFixture{senderFixture: senderForAccount(t, a, "BUY", "0.2", fakebroker.Script{})}
	legacy := a.create(t, "legacy-pending", etherBuy())
	oldRules, err := proposal.ReplayRules("ETHUSDT")
	if err != nil {
		t.Fatal(err)
	}
	for i := range oldRules.Market.Filters {
		if oldRules.Market.Filters[i].Type == "PRICE_FILTER" {
			oldRules.Market.Filters[i].Tick = "0.01"
		}
	}
	order := etherBuy()
	order.LimitPrice = "100.01"
	old, err := a.book.Create(ctx, a.b, "legacy-price", order, oldRules)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	op := f.riskOperator()
	op.Now = replayClock(at)
	card, err := op.ConsoleProposal(ctx, a.b, "legacy-pending")
	if err != nil || card.Preview == nil || card.Preview.Amount != "25.025" || card.PayloadHash != legacy.v.PayloadHash {
		t.Fatal(card, err)
	}
	changed, err := op.ConsoleProposal(ctx, a.b, "legacy-price")
	if err != nil || changed.PayloadHash != old.PayloadHash || changed.Preview != nil || changed.PreviewIssue != proposal.ErrTerms.Error() {
		t.Fatal(changed, err)
	}
	selection := store.ConsoleAction{Key: "old-terms", Number: 1, Hash: old.PayloadHash}
	if _, err = op.ConsoleWrite(ctx, a.b, "approve", "legacy-price", 0, selection); !errors.Is(err, proposal.ErrTerms) {
		t.Fatal(err)
	}
	selection.Key = "decline-old-terms"
	declined, err := op.ConsoleWrite(ctx, a.b, "reject", "legacy-price", 0, selection)
	if err != nil || declined.State != "REJECTED" {
		t.Fatal(declined, err)
	}
	prior, err := op.ConsoleProposal(ctx, a.b, "send")
	if err != nil || prior.State != "APPROVED" || prior.Preview != nil {
		t.Fatal(prior, err)
	}
	draft, err := op.ConsoleWrite(ctx, a.b, "fixed", "", 0, store.ConsoleAction{Key: "archive-preview"})
	if err != nil {
		t.Fatal(err)
	}
	archived, err := op.ConsoleProposal(ctx, a.b, draft.ProposalID)
	if err != nil || archived.Preview == nil {
		t.Fatal(archived, err)
	}
	f.a.mark(t, at+1, "50", false)
	op.Now = replayClock(at + 1)
	in := store.ConsoleAction{Key: "halted-confirm", Number: archived.Payload.Version, Hash: archived.PayloadHash}
	denied, err := op.ConsoleWrite(ctx, a.b, "approve", draft.ProposalID, 0, in)
	if err != nil || denied.Issue != "DAILY_DRAWDOWN_HALT" || denied.Intent != nil ||
		denied.ProposalID != draft.ProposalID || denied.Key != in.Key || denied.Version != in.Number || denied.Action != "approve" {
		t.Fatal(denied, err)
	}
	again, err := op.ConsoleWrite(ctx, a.b, "approve", draft.ProposalID, 0, in)
	if err != nil || !reflect.DeepEqual(again, denied) {
		t.Fatal(again, err)
	}
	assertConsoleEffects(t, f, draft.ProposalID, [5]int{0, 0, 0, 0, 1})
	nowCard, err := op.ConsoleProposal(ctx, a.b, draft.ProposalID)
	if err != nil || !reflect.DeepEqual(nowCard.Preview, archived.Preview) || nowCard.State != "PENDING_APPROVAL" {
		t.Fatal(nowCard, err)
	}
	op.Now = replayClock(archived.Payload.ExpiresAt)
	in.Key = "expired-confirm"
	if _, err = op.ConsoleWrite(ctx, a.b, "approve", draft.ProposalID, 0, in); !errors.Is(err, proposal.ErrExpired) {
		t.Fatal(err)
	}
	if _, err = op.ConsoleReceipt(ctx, a.b, in.Key); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "DELETE FROM replay_proposal_previews WHERE proposal_id=$1", draft.ProposalID); err == nil {
		t.Fatal("mutable archived precheck")
	}
	if _, err = pool.Exec(ctx, "DELETE FROM replay_console_actions WHERE request_key=$1", denied.Key); err == nil {
		t.Fatal("mutable console receipt")
	}
	assertConsoleEffects(t, f, draft.ProposalID, [5]int{0, 0, 0, 0, 1})
	f.check(t, f.rows(t), 0, 0, 0, 0)
	t.Log("017→018 twice: legacy pending preview 25.025 USDT, immutable precheck, latest drawdown denied twice with one negative decision; expired confirmation refused")
}

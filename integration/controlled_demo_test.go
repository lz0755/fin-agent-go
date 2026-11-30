//go:build integration

package integration

import (
	"bytes"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

// The verifier reads the two isolated, launcher-owned databases using a read-only
// PostgreSQL session. All research, decision, submission and cancellation writes
// come from the shipped processes or their normal operator interface.
func (d publishedDemo) readDB(t *testing.T, name string) *pgxpool.Pool {
	t.Helper()
	db, err := store.Open(t.Context(), "host="+filepath.Join(d.dir, "socket")+" dbname="+name+" user=postgres sslmode=disable default_transaction_read_only=on", true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func (d publishedDemo) checkSenderCalls(t *testing.T, want int) int {
	t.Helper()
	// Drain the real worker's output after shutdown, including its last dispatch.
	d.stop()
	submits := bytes.Count(d.stderr.Bytes(), []byte("replay_sender submit "))
	cancels := bytes.Count(d.stderr.Bytes(), []byte("replay_sender cancel "))
	if submits != want || cancels != want {
		t.Fatal("outbound sender calls", submits, cancels)
	}
	t.Logf("sender_active_submits=%d sender_active_cancels=%d", submits, cancels)
	return submits
}

type demoVenueLedger struct {
	Submits int `json:"submit_receipts"`
	Cancels int `json:"cancel_receipts"`
	Trades  int `json:"trade_count"`
	Orders  []struct {
		Order broker.ExternalOrder `json:"order"`
	} `json:"orders"`
}

func readDemoEffects(t *testing.T, app, venue *pgxpool.Pool, b store.ConsoleBoard, want int) demoVenueLedger {
	t.Helper()
	var counts [8]int
	err := app.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM approvals),
        (SELECT count(*) FROM risk_decisions WHERE reason='ALLOW'), (SELECT count(*) FROM order_intents),
        (SELECT count(*) FROM outbox), (SELECT count(*) FROM replay_dispatch_events WHERE to_state='DISPATCHING'),
        (SELECT count(*) FROM replay_cancel_requests), (SELECT count(*) FROM reservations), (SELECT count(*) FROM replay_fills)`).
		Scan(&counts[0], &counts[1], &counts[2], &counts[3], &counts[4], &counts[5], &counts[6], &counts[7])
	if err != nil || counts != [8]int{want, want, want, want, want, want, 0, 0} {
		t.Fatal("approvals, risk allows, intents, outbox, claims, cancels, remaining holds, fills:", counts, err)
	}
	var ledger demoVenueLedger
	err = venue.QueryRow(t.Context(), `SELECT ledger FROM fake_broker_books WHERE venue=$1 AND account_id=$2 AND account_epoch=$3`,
		b.Binding.Environment.Venue(), b.Binding.AccountID, b.Binding.Epoch).Scan(&ledger)
	if err != nil || ledger.Submits != want || ledger.Cancels != want || len(ledger.Orders) != want || ledger.Trades != 0 {
		t.Fatal("independent exchange", ledger, err)
	}
	return ledger
}

func TestControlledDemoOpeningBaseline(t *testing.T) {
	demo := startPublishedDemo(t)
	client := (consoleClient{origin: demo.origin}).login(t, demo.token)
	var board store.ConsoleBoard
	client.check(t, "GET", "/api/operator/overview", nil, 200, &board)
	base := board.Account.Baseline
	if base == nil || board.Account.BaselineStatus != "ESTABLISHED" ||
		base.Day != evidence.UTCDay(board.Account.Snapshot.ObservedAt) {
		t.Fatal("expected the active UTC day's baseline", base, board.Account.BaselineStatus)
	}
	db := demo.readDB(t, "finagent")
	var checkID, openingAt, historicalAt int64
	var verifiedNAV, historicalNAV string
	var inventory broker.ReplayInventory
	err := db.QueryRow(t.Context(), `SELECT k.check_id,k.snapshot_at,trim_scale(s.managed_nav)::text,k.inventory
        FROM replay_startup_checks k JOIN account_snapshots s ON (s.epoch,s.observed_at)=(k.epoch,k.snapshot_at)
        WHERE k.epoch=$1 AND k.result='CONSISTENT' ORDER BY k.check_id LIMIT 1`, board.Binding.Epoch).
		Scan(&checkID, &openingAt, &verifiedNAV, &inventory)
	if err != nil || verifiedNAV != "56000" || inventory.Scope != (broker.Scope{Venue: config.Replay.Venue(), AccountID: "paper-demo", Epoch: board.Binding.Epoch}) ||
		len(inventory.Fills) != 0 || len(inventory.OpenOrders) != 0 || len(inventory.ClosedOrders) != 0 ||
		(ledger.Snapshot{Balances: inventory.Balances}).BusinessHash() != board.Account.Snapshot.BusinessHash() {
		t.Fatal("independent opening inventory", checkID, verifiedNAV, inventory, err)
	}
	const frozenAt int64 = 1795168801000
	err = db.QueryRow(t.Context(), `SELECT start_at,trim_scale(nav)::text FROM daily_baselines WHERE epoch=$1 AND utc_day=$2::text::date`,
		board.Binding.Epoch, evidence.UTCDay(frozenAt)).Scan(&historicalAt, &historicalNAV)
	if err != nil || historicalAt != frozenAt || historicalNAV != "35000" {
		t.Fatal("frozen research baseline", historicalAt, historicalNAV, err)
	}
	if base.Day != evidence.UTCDay(frozenAt) && (base.Start != openingAt || base.NAV != verifiedNAV) {
		t.Fatal("new UTC-day baseline must use the actual verified opening", base, openingAt, verifiedNAV)
	}
	t.Logf("opening_check=%d independent_nav=%s opening_at=%d current_baseline=%s current_start=%d historical_baseline=%s historical_start=%d", checkID, verifiedNAV, openingAt, base.NAV, base.Start, historicalNAV, historicalAt)
}

func TestReplayConsoleControlledDemo(t *testing.T) {
	for _, path := range []string{"approve", "reject"} {
		t.Run(path, func(t *testing.T) {
			demo := startPublishedDemo(t)
			client := (consoleClient{origin: demo.origin}).login(t, demo.token)
			const study = "/api/operator/research-runs/console-approval"
			var before record.Report
			var opening store.ConsoleBoard
			client.check(t, "GET", study, nil, 200, &before)
			client.check(t, "GET", "/api/operator/overview", nil, 200, &opening)
			if opening.Binding.Environment != config.Replay || opening.Binding.AccountID != "paper-demo" || opening.Binding.Epoch != 1 ||
				opening.Pending != 0 || len(opening.Proposals) != 0 || opening.Orders.Total != 0 || opening.Account.Valuation.NAV != "56000" {
				t.Fatal(opening.Binding, opening.Proposals, opening.Orders, opening.Account.Valuation)
			}
			app := demo.readDB(t, "finagent")
			venue := demo.readDB(t, "fixture_exchange")
			readDemoEffects(t, app, venue, opening, 0)
			if before.ReportStatus != "VERIFIED" || before.Synthesis == nil || !before.Synthesis.Eligible {
				t.Fatal("controlled demo requires a verified fixed calculation", before.Status, before.ReportStatus, before.Reason)
			}
			wantTools := []string{tools.ClosedBars, tools.Quote, tools.Search, tools.Account, tools.Indicators}
			if !slices.Equal(before.Spec.Scope.Tools, wantTools) || before.Totals.Models != 2 || before.Totals.Tools != 4 {
				t.Fatal(before.Spec.Scope.Tools, before.Totals)
			}
			runConsoleBrowser(t, demo.origin, demo.token, "study-demo-"+path)
			var after record.Report
			var hand store.ResearchHandoff
			var closing store.ConsoleBoard
			client.check(t, "GET", study, nil, 200, &after)
			client.check(t, "GET", study+"/proposal", nil, 200, &hand)
			client.check(t, "GET", "/api/operator/overview", nil, 200, &closing)
			if before.BindingHash != after.BindingHash || before.EventCursor != after.EventCursor || before.Totals != after.Totals ||
				hand.Stage != "RESUMED" || hand.Resolved == nil || *hand.Resolved != hand.Current ||
				hand.Initial.Version != 1 || closing.Binding != opening.Binding || len(closing.Proposals) != 1 ||
				closing.Account.Valuation.NAV != "56000" || closing.OpenOrders != 0 ||
				closing.Account.Snapshot.BusinessHash() != opening.Account.Snapshot.BusinessHash() {
				t.Fatal("closing report, business decision or reconciled portfolio", after.Totals, hand, closing)
			}
			if path == "reject" {
				book := readDemoEffects(t, app, venue, closing, 0)
				if hand.Resolution != "REJECTED" || hand.Initial != hand.Current || hand.Intent != nil || closing.Orders.Total != 0 {
					t.Fatal(hand, closing.Orders)
				}
				var receipts int
				err := app.QueryRow(t.Context(), `SELECT count(*) FROM replay_console_actions WHERE action='reject' AND reply->>'proposal_id'=$1 AND reply->>'state'='REJECTED'`, hand.Current.ProposalID).Scan(&receipts)
				if err != nil || receipts != 1 {
					t.Fatal("rejection receipts", receipts, err)
				}
				calls := demo.checkSenderCalls(t, 0)
				matrixEffects{Active: int64(calls), Receipts: book.Submits, Orders: len(book.Orders)}.record(t)
				t.Logf("demo=rejected account=%s epoch=%d v=%d hash=%s human_rejections=%d approvals=0 intents=0 dispatch_claims=0 broker_submits=0 external_orders=0 cancels=0 remaining_holds=0", closing.Binding.AccountID, closing.Binding.Epoch, hand.Current.Version, hand.Current.PayloadHash, receipts)
				return
			}
			venueLedger := readDemoEffects(t, app, venue, closing, 1)
			if hand.Resolution != "APPROVED" || hand.Current.Version != 2 || hand.Initial.PayloadHash == hand.Current.PayloadHash ||
				hand.Intent == nil || hand.Intent.State != "ACKNOWLEDGED" || closing.Orders.Total != 1 || len(closing.Orders.Recent) != 1 {
				t.Fatal(hand, closing.Orders)
			}
			row, external := closing.Orders.Recent[0], venueLedger.Orders[0].Order
			if external.Scope != (broker.Scope{Venue: config.Replay.Venue(), AccountID: closing.Binding.AccountID, Epoch: closing.Binding.Epoch}) ||
				external.Status != "CANCELED" || external.Executed != "0" || external.ClientOrderID != hand.Intent.ClientOrderID ||
				external.ID != row.ExternalOrderID || external.Symbol != row.Symbol || external.Quantity != row.Quantity || external.Price != row.LimitPrice ||
				row.IntentID != hand.Intent.ID || row.ExternalStatus != "CANCELED" || row.CancelState != "CONFIRMED" || row.BookedQuantity != "0" ||
				row.ReservedAmount != "0" || row.ReleaseAsset != "USDT" || row.ReleasedAmount != "45.04575075" || row.ReleaseCheckID <= 0 {
				t.Fatal("internal order, independent venue", row, external)
			}
			// Bind the approval and sender's final review to the actual term version,
			// and the release to a matching, strictly later account observation.
			var verified bool
			err := app.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM approvals a
                JOIN risk_decisions r USING(proposal_id,version,payload_hash) JOIN order_intents i USING(approval_id)
                JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='DISPATCHING'
                JOIN replay_order_terminals t ON t.intent_id=i.intent_id JOIN replay_terminal_releases z ON z.intent_id=i.intent_id
                JOIN replay_startup_checks k ON (k.check_id,k.epoch)=(z.check_id,z.epoch)
                JOIN replay_cancel_requests q ON q.intent_id=i.intent_id AND q.origin='MANUAL'
                WHERE (a.proposal_id,a.version,a.payload_hash)=($1,$2,$3) AND a.actor=$4 AND a.reviewed_portfolio_version>0
                  AND r.intent_id=i.intent_id AND r.reason='ALLOW' AND d.reason='PREFLIGHT_ALLOWED'
                  AND k.snapshot_at>t.seen_at AND z.check_id=$5 AND q.request_id=$6 AND q.state='CONFIRMED' AND q.claimed_at IS NOT NULL)`,
				hand.Current.ProposalID, hand.Current.Version, hand.Current.PayloadHash, closing.Binding.OwnerID, row.ReleaseCheckID, row.RequestID).Scan(&verified)
			if err != nil || !verified {
				t.Fatal("approval, preflight, manual cancel or final account reconciliation missing", err)
			}
			calls := demo.checkSenderCalls(t, 1)
			matrixEffects{Active: int64(calls), Matched: 1, Receipts: venueLedger.Submits, Orders: len(venueLedger.Orders), Intents: 1}.record(t)
			t.Logf("demo=approved_cancelled account=%s epoch=%d v=%d hash=%s risk_review=ALLOW preflight=PREFLIGHT_ALLOWED intent=%d dispatch_claims=1 broker_submits=%d external_orders=%d cancel_receipts=%d status=%s fills=%d released=%s_%s check=%d remaining_holds=0 model_calls=%d tools=%d",
				closing.Binding.AccountID, closing.Binding.Epoch, hand.Current.Version, hand.Current.PayloadHash, row.IntentID, venueLedger.Submits, len(venueLedger.Orders), venueLedger.Cancels, external.Status, venueLedger.Trades, row.ReleasedAmount, row.ReleaseAsset, row.ReleaseCheckID, after.Totals.Models, after.Totals.Tools)
		})
	}
}

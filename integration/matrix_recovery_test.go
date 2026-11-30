//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

// These named counters cover only the run's explicitly instrumented windows.
type matrixEffects struct {
	Active     int64 `json:"active_submits"`
	Matched    int64 `json:"approved_matching_submits"`
	Receipts   int   `json:"broker_receipts"`
	Orders     int   `json:"external_orders"`
	Intents    int   `json:"distinct_ordered_intents"`
	Unresolved int64 `json:"unresolved"`
}

func (m matrixEffects) record(t *testing.T) {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("matrix_effects=%s", raw)
}

// Reuse the very same committed outbox record. Concurrent notifications have
// no independent authority, including after the original approval expires.
func matrixRedeliver(t *testing.T, f senderFixture, s *store.ReplaySender, state string, n int) {
	t.Helper()
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			got, err := s.Wake(t.Context(), f.event)
			if err != nil || got.ID != f.intent.ID || got.ClientOrderID != f.intent.ClientOrderID || got.State != state {
				t.Errorf("redelivered intent %+v, expected %s: %v", got, state, err)
			}
		})
	}
	wg.Wait()
}

// Read the immutable, human-approved terms before a worker is allowed to run.
// The verifier later compares these bytes to the independently held venue order.
func matrixApproval(t *testing.T, f senderFixture) proposal.Payload {
	t.Helper()
	var raw []byte
	var hash string
	err := f.a.book.Pool.QueryRow(t.Context(), `SELECT v.payload,v.payload_hash FROM order_intents i
        JOIN approvals a USING(approval_id) JOIN proposal_versions v USING(proposal_id,version,payload_hash)
        JOIN proposal_heads h USING(proposal_id) JOIN risk_decisions r ON r.intent_id=i.intent_id
        WHERE i.intent_id=$1 AND i.client_order_id=$2 AND h.owner_id=a.actor AND a.actor=$3
          AND (a.proposal_id,a.version,a.payload_hash)=(r.proposal_id,r.version,r.payload_hash)
          AND r.reason='ALLOW' AND h.state='APPROVED' AND a.version=h.current_version`,
		f.intent.ID, f.intent.ClientOrderID, f.a.b.OwnerID).Scan(&raw, &hash)
	var terms proposal.Payload
	if err != nil || evidence.Hash(raw) != hash || config.Decode(raw, &terms) != nil || terms.Binding != f.a.b {
		t.Fatal("approval before dispatch", terms, hash, err)
	}
	return terms
}

func TestMatrixRecoveryCrossFaults(t *testing.T) {
	t.Run("accepted_before_crash", func(t *testing.T) {
		ctx := t.Context()
		f := newSenderFixture(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.Accept, HiddenLookups: 1}}})
		terms := matrixApproval(t, f)
		stopped := senderProcess(t, f, "after_ack")
		// The first recovery process receives NOT_FOUND even though the venue accepted.
		recovery := senderProcess(t, f, "recover")
		if stopped.Calls != 1 || recovery.Calls != 0 || recovery.State != "SUBMISSION_UNKNOWN" {
			t.Fatal(stopped, recovery)
		}
		f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 0, 1, 1, 1)
		f.clock.Store(capacityAt + 3002)
		s := f.open(t)
		if _, err := f.exchange.FillAt(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "99", "0.0594", "USDT", capacityAt+2000); err != nil {
			t.Fatal(err)
		}
		// A filled client ID is reusable at this venue. A retry here would create
		// a second order even though the original intent is still locally unknown.
		matrixRedeliver(t, f, s, "SUBMISSION_UNKNOWN", 9)
		got, err := s.LookupUnknown(ctx, f.event)
		if err != nil || got.ID != f.intent.ID || got.State != "ACKNOWLEDGED" {
			t.Fatal(got, err)
		}
		if row := orderReport(t, f); row.ReservedAmount != "60.06" {
			t.Fatal("before fresh account evidence", row)
		}
		inv := observeInventory(t, &f)
		fillCheck(t, s, "FILLS_RECONCILED")
		if len(inv.ClosedOrders) != 1 || len(inv.OpenOrders) != 0 || len(inv.Fills) != 1 {
			t.Fatal(inv)
		}
		o := inv.ClosedOrders[0]
		if o.Scope != f.venue.Scope() || o.ClientOrderID != f.intent.ClientOrderID || o.Symbol != terms.Symbol || o.Side != terms.Side ||
			o.Type != terms.OrderType || o.TimeInForce != terms.TimeInForce || o.Price != terms.LimitPrice || o.Quantity != terms.Quantity || o.Status != "FILLED" {
			t.Fatal("external order does not match prior approval", o, terms)
		}
		matrixRedeliver(t, f, s, "ACKNOWLEDGED", 1)
		fills := filledReport(t, f, 1)
		if fills.Recent[0].SettledQuantity != "0.6" || fills.Recent[0].ReservedAmount != "0" || fills.Postings[1].Delta != "-59.4594" {
			t.Fatal(fills)
		}
		f.check(t, senderRows{"ACKNOWLEDGED", 1, 0, 1, 1, "0"}, 0, 1, 1, 2)
		stats, err := f.exchange.Counts(ctx)
		if err != nil || stats.Fills != 1 {
			t.Fatal(stats, err)
		}
		calls := stopped.Calls + recovery.Calls + f.venue.submits.Load()
		matrixEffects{Active: calls, Matched: stopped.Calls, Receipts: stats.SubmitReceipts, Orders: stats.ExternalOrders, Intents: f.rows(t).mappings}.record(t)
		t.Logf("matrix_window=accepted_before_crash active_submits=%d approved_matching_submits=1 broker_receipts=%d external_orders=%d distinct_ordered_intents=1 unknown=0 held=0 fills=%d duplicate_wakes=10", calls, stats.SubmitReceipts, stats.ExternalOrders, stats.Fills)
	})
	t.Run("commit_reply_lost_past_expiry", func(t *testing.T) {
		ctx := t.Context()
		f := newSenderFixture(t, "BUY", fakebroker.Script{})
		terms := matrixApproval(t, f)
		var fault commitReplyLoss
		f.cfg.Accounts.Pool = commitFaultPool(t, f, &fault)
		first := f.open(t)
		fault.armed.Store(true)
		got, err := first.Wake(ctx, f.event)
		if err == nil || got != (store.Intent{}) || fault.discarded.Load() == 0 {
			t.Fatal(got, err, fault.discarded.Load())
		}
		f.check(t, senderRows{"DISPATCHING", 1, 1, 1, 0, "60.06"}, 0, 0, 0, 0)
		first.Close()
		f.cfg.Accounts.Pool = f.a.book.Pool
		recovery := senderProcess(t, f, "recover")
		if recovery.Calls != 0 || recovery.State != "SUBMISSION_UNKNOWN" {
			t.Fatal(recovery)
		}
		f.clock.Store(terms.ExpiresAt + 60001)
		s := f.open(t)
		matrixRedeliver(t, f, s, "SUBMISSION_UNKNOWN", 10)
		got, err = s.LookupUnknown(ctx, f.event)
		if !errors.Is(err, broker.ErrOrderNotFound) || got.State != "SUBMISSION_UNKNOWN" {
			t.Fatal(got, err)
		}
		report, err := f.a.accounts.Reconciliation(ctx)
		if err != nil || report.Total != 1 || report.Manual != 1 {
			t.Fatal(report, err)
		}
		f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 0, 0, 0, 2)
		stats, err := f.exchange.Counts(ctx)
		if err != nil || stats.Fills != 0 {
			t.Fatal(stats, err)
		}
		matrixEffects{Active: f.venue.submits.Load() + recovery.Calls, Receipts: stats.SubmitReceipts, Orders: stats.ExternalOrders, Intents: f.rows(t).mappings, Unresolved: int64(report.Total)}.record(t)
		t.Logf("matrix_window=commit_reply_lost_past_expiry active_submits=%d approved_matching_submits=0 broker_receipts=%d external_orders=%d distinct_ordered_intents=0 unknown=%d held=%s fills=%d duplicate_wakes=10", f.venue.submits.Load()+recovery.Calls, stats.SubmitReceipts, stats.ExternalOrders, report.Total, f.rows(t).held, stats.Fills)
	})
}

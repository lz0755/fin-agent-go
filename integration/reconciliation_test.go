//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/api"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

func lostOrder(t *testing.T, hidden int) (senderFixture, *store.ReplaySender) {
	t.Helper()
	f := newSenderFixture(t, "BUY", fakebroker.Script{Submits: []fakebroker.SubmitStep{{Reply: fakebroker.DropReply, HiddenLookups: hidden}}})
	s := f.open(t)
	i, err := s.Wake(t.Context(), f.event)
	if !errors.Is(err, broker.ErrOutcomeUnknown) || i.ID != f.intent.ID || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(i, err)
	}
	return f, s
}

func checkLookup(t *testing.T, f senderFixture, attempts, last, next int64, result string, manual bool) store.PendingLookup {
	t.Helper()
	r, err := f.a.accounts.Reconciliation(t.Context())
	if err != nil || r.Account != f.a.b.AccountID || r.Epoch != f.a.b.Epoch || r.Total != 1 || len(r.Pending) != 1 || (r.Manual == 1) != manual {
		t.Fatal(r, err)
	}
	p := r.Pending[0]
	since := capacityAt + 1
	if p.IntentID != f.intent.ID || p.ClientOrderID != f.intent.ClientOrderID || p.Amount != "60.06" || p.Asset != "USDT" ||
		p.UnknownSince != since || p.ManualReviewDue != since+60001 || p.Attempts != attempts || p.NextLookupAt != since+next || p.LastResult != result || (p.EscalatedAt != nil) != manual ||
		(p.LastAttemptAt == nil) != (attempts == 0) || (p.LastAttemptAt != nil && *p.LastAttemptAt != since+last) {
		t.Fatal(p)
	}
	return p
}

func TestReplayReconciliationSchedule(t *testing.T) {
	ctx := t.Context()
	f, s := lostOrder(t, 5)
	since := f.clock.Load()
	initial, err := f.a.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkLookup(t, f, 0, 0, 1000, "WAITING", false)
	for idx, offset := range []int64{1000, 3000, 7000, 15000, 45000} {
		f.clock.Store(since + offset - 1)
		if i, err := s.LookupUnknown(ctx, f.event); !errors.Is(err, store.ErrLookupNotDue) || i.ID != f.intent.ID {
			t.Fatal(i, err)
		}
		f.clock.Add(1)
		// Mix directed and general wakeups, sharing exactly one persisted lookup slot.
		var wg sync.WaitGroup
		results := make(chan error, 10)
		for n := range 10 {
			wg.Go(func() {
				var err error
				if n%2 == 0 {
					_, err = s.NextLookup(ctx)
				} else {
					_, err = s.LookupUnknown(ctx, f.event)
				}
				results <- err
			})
		}
		wg.Wait()
		close(results)
		seen := 0
		for err := range results {
			if errors.Is(err, broker.ErrOrderNotFound) {
				seen++
			} else if !errors.Is(err, store.ErrLookupNotDue) {
				t.Fatal(err)
			}
		}
		if seen != 1 {
			t.Fatal("reads performed", seen)
		}
		next := []int64{3000, 7000, 15000, 45000, 75000}[idx]
		checkLookup(t, f, int64(idx+1), offset, next, "NOT_FOUND", false)
		if _, err = s.Wake(ctx, f.event); err != nil {
			t.Fatal(err)
		}
		f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 1, 1, 1, idx+1)
		if idx == 1 {
			s.Close()
			s = f.open(t)
		}
	}
	f.clock.Store(since + 60000)
	if _, err = s.NextLookup(ctx); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal(err)
	}
	checkLookup(t, f, 5, 45000, 75000, "NOT_FOUND", false)
	f.clock.Add(1)
	if _, err = s.NextLookup(ctx); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal(err)
	}
	p := checkLookup(t, f, 5, 45000, 75000, "NOT_FOUND", true)
	if *p.EscalatedAt != since+60001 || p.Status != "MANUAL_REVIEW_REQUIRED" {
		t.Fatal(p)
	}
	checkLookupAPI(t, f)
	s.Close()
	s = f.open(t)
	f.clock.Store(since + 64000)
	if _, err = s.NextLookup(ctx); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal(err)
	}
	p = checkLookup(t, f, 5, 45000, 75000, "NOT_FOUND", true)
	if *p.EscalatedAt != since+60001 {
		t.Fatal(p)
	}
	account, err := f.a.accounts.Current(ctx)
	if err != nil || account.Version != initial.Version {
		t.Fatal("query scheduling changed risk version", account, err)
	}
	f.a.mark(t, since+64000, "100", false)
	f.a.expectDecision(t, f.a.create(t, "while-overdue", atPar("BUY", "0.1")), risk.UnknownSubmission)
	if _, err = f.exchange.Fill(ctx, broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.2", "100"); err != nil {
		t.Fatal(err)
	}
	f.clock.Store(since + 75000)
	i, err := s.NextLookup(ctx)
	if err != nil || i.State != "ACKNOWLEDGED" || i.ID != f.intent.ID {
		t.Fatal(i, err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 6)
	r, err := f.a.accounts.Reconciliation(ctx)
	if err != nil || r.Total != 0 || r.Manual != 0 || len(r.Pending) != 0 {
		t.Fatal(r, err)
	}
	var resolved, alert, attempts int64
	var result string
	if err = f.a.book.Pool.QueryRow(ctx, "SELECT attempts,resolved_at,escalated_at,last_result FROM replay_unknown_schedule WHERE intent_id=$1", i.ID).Scan(&attempts, &resolved, &alert, &result); err != nil || attempts != 6 || resolved != since+75000 || alert != since+60001 || result != "FOUND" {
		t.Fatal(attempts, resolved, alert, result, err)
	}
	t.Log("lookup_offsets_ms=[1000,3000,7000,15000,45000,75000] concurrent_wakes_per_miss=10 manual_at_ms=60001 alerts=1 actual_lookups=6 first_five=NOT_FOUND final=PARTIALLY_FILLED executed=0.2 submits=1 receipts=1 external_orders=1 holds=1 reserved=60.06")
}

func checkLookupAPI(t *testing.T, f senderFixture) {
	t.Helper()
	token := strings.Repeat("a", 32)
	h, err := (api.Server{Archive: store.Archive{Mode: config.Replay}, Accounts: f.a.accounts}).Handler(token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	for _, tc := range []struct {
		method, path string
		auth         bool
		status       int
	}{
		{"GET", "/api/reconciliation", false, 401}, {"POST", "/api/reconciliation", true, 405}, {"GET", "/api/reconciliation?epoch=99", true, 400}, {"GET", "/api/reconciliation", true, 200},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.auth {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != tc.status {
			resp.Body.Close()
			t.Fatal(resp.Status)
		}
		if tc.status == 200 {
			var r store.ReconciliationReport
			err = json.NewDecoder(resp.Body).Decode(&r)
			if err != nil || r.Epoch != f.a.b.Epoch || r.Manual != 1 || len(r.Pending) != 1 || r.Pending[0].Status != "MANUAL_REVIEW_REQUIRED" || r.Pending[0].Amount != "60.06" {
				resp.Body.Close()
				t.Fatal(r, err)
			}
		}
		resp.Body.Close()
	}
	foreign := f.a.accounts
	foreign.AccountID = "other"
	if _, err := foreign.Reconciliation(t.Context()); !errors.Is(err, evidence.ErrMissing) {
		t.Fatal(err)
	}
	foreign.Mode = config.Testnet
	if _, err := foreign.Reconciliation(t.Context()); !errors.Is(err, evidence.ErrScope) {
		t.Fatal(err)
	}
}

// The venue is unavailable on this read. Its account inventory remains independently accessible.
type failedRead struct {
	*countedVenue
	advance func()
}

func (v failedRead) Lookup(ctx context.Context, _ broker.OrderRef) (broker.ExternalOrder, error) {
	v.advance()
	return broker.ExternalOrder{}, broker.ErrUnavailable
}

func TestReplayReconciliationUnavailable(t *testing.T) {
	f, s := lostOrder(t, 0)
	s.Close()
	s, err := store.OpenReplaySender(t.Context(), f.cfg, failedRead{f.venue, func() { f.clock.Add(5000) }})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	f.clock.Add(1000)
	i, err := s.NextLookup(t.Context())
	if !errors.Is(err, broker.ErrUnavailable) || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(i, err)
	}
	checkLookup(t, f, 1, 1000, 8000, "UNAVAILABLE", false)
	if _, err = s.NextLookup(t.Context()); !errors.Is(err, store.ErrLookupNotDue) {
		t.Fatal("missing backoff after slow failure", err)
	}
	f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 1, 1, 1, 0)
	s.Close()
	s = f.open(t)
	f.clock.Add(50000)
	if _, err = s.NextLookup(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 1)
}

func TestReplayReconciliationGracefulReopen(t *testing.T) {
	f := newSenderFixture(t, "BUY", fakebroker.Script{})
	for range 16 {
		s := f.open(t)
		s.Close()
	}
	f.check(t, senderRows{"READY", 1, 1, 0, 0, "60.06"}, 0, 0, 0, 0)
}

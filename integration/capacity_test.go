//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
)

const capacityAt int64 = 1795168801000

type capacityCase struct {
	Name     string           `json:"name"`
	Balances []ledger.Balance `json:"balances"`
	First    proposal.Draft   `json:"first"`
	Second   proposal.Draft   `json:"second"`
	Want     struct {
		Reason       risk.Reason `json:"reason"`
		NAV          string      `json:"nav"`
		Cash         string      `json:"cash"`
		Base         string      `json:"base"`
		LocalBuys    string      `json:"local_buys"`
		Projected    string      `json:"projected"`
		RequiredCash string      `json:"required_cash"`
	} `json:"want"`
}

type capacityAccount struct {
	book     store.Proposals
	accounts store.Accounts
	b        proposal.Binding
	snapshot ledger.Snapshot
	rules    proposal.RuleSnapshot
}

func newCapacityAccount(t *testing.T, balances []ledger.Balance, at int64) capacityAccount {
	t.Helper()
	return newNamedCapacityAccount(t, "test", balances, at)
}

func newNamedCapacityAccount(t *testing.T, accountID string, balances []ledger.Balance, at int64) capacityAccount {
	t.Helper()
	_, accounts, f := setup(t)
	accounts.AccountID = accountID
	return seedCapacity(t, accounts, f.Account, balances, at)
}

func seedCapacity(t *testing.T, accounts store.Accounts, account ledger.Snapshot, balances []ledger.Balance, at int64) capacityAccount {
	t.Helper()
	account.ObservedAt, account.Balances, account.OpenOrders = at, balances, []ledger.Order{}
	for k := range account.Quotes {
		q := &account.Quotes[k]
		q.Bid, q.Ask, q.ReceivedAt, q.SourceTime = "99.9", "100.1", at, at-10
	}
	if err := accounts.Record(t.Context(), account, at, false); err != nil {
		t.Fatal(err)
	}
	state, err := accounts.Current(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, rules := manualTerms(t)
	return capacityAccount{store.Proposals{Pool: accounts.Pool, Now: replayClock(at)}, accounts,
		proposal.Binding{OwnerID: "operator-1", AccountID: accounts.AccountID, Epoch: state.Epoch, Environment: config.Replay}, account, rules}
}

type capacitySelection struct {
	v     proposal.Version
	rules proposal.RuleSnapshot
}

func (a capacityAccount) create(t *testing.T, id string, d proposal.Draft) capacitySelection {
	t.Helper()
	rules := a.rules
	rules.Market.Symbol, rules.Market.Base = d.Symbol, strings.TrimSuffix(d.Symbol, "USDT")
	v, err := a.book.Create(t.Context(), a.b, id, d, rules)
	if err != nil {
		t.Fatal(err)
	}
	return capacitySelection{v, rules}
}

func (s capacitySelection) confirm(ctx context.Context, p store.Proposals) (store.Intent, error) {
	return p.ConfirmReplayCapacity(ctx, s.v.Payload.Binding, s.v.Reference(), s.rules)
}

func competeCapacity(t *testing.T, a capacityAccount, first, second capacitySelection) (store.Intent, store.Intent, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	winner, firstPID := dedicatedSession(t, a.book.Pool)
	waiter, secondPID := dedicatedSession(t, a.book.Pool)
	locked, release := make(chan struct{}), make(chan struct{})
	pause := sync.OnceFunc(func() {
		close(locked)
		select {
		case <-release:
		case <-ctx.Done():
		}
	})
	one := store.Proposals{Pool: winner, Now: func() time.Time { pause(); return time.UnixMilli(a.snapshot.ObservedAt + 1) }}
	two := store.Proposals{Pool: waiter, Now: replayClock(a.snapshot.ObservedAt + 2)}
	type outcome struct {
		i   store.Intent
		err error
	}
	start := func(s capacitySelection, p store.Proposals) <-chan outcome {
		ch := make(chan outcome, 1)
		go func() { i, err := s.confirm(ctx, p); ch <- outcome{i, err} }()
		return ch
	}
	w := start(first, one)
	select {
	case <-locked:
	case res := <-w:
		t.Fatal("first call failed before locking", res)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	l := start(second, two)
	waitForDatabaseLock(t, ctx, a.book.Pool, firstPID, secondPID)
	close(release)
	r1, r2 := <-w, <-l
	if r1.err != nil || r1.i.State != "READY" {
		t.Fatal("first proposal", r1)
	}
	return r1.i, r2.i, r2.err
}

func decisionFor(t *testing.T, a capacityAccount, s capacitySelection) (risk.Decision, int64, *int64) {
	t.Helper()
	var raw []byte
	var portfolio int64
	var intent *int64
	var reason, policy string
	var accountAsOf, quoteAsOf int64
	err := a.book.Pool.QueryRow(t.Context(), `SELECT facts,portfolio_version,intent_id,reason,policy_version,account_as_of,quote_as_of
		FROM risk_decisions WHERE (proposal_id,version,payload_hash)=($1,$2,$3) ORDER BY decision_id DESC LIMIT 1`,
		s.v.Payload.ProposalID, s.v.Payload.Version, s.v.PayloadHash).Scan(&raw, &portfolio, &intent, &reason, &policy, &accountAsOf, &quoteAsOf)
	if err != nil {
		t.Fatal(err)
	}
	var d risk.Decision
	if err := json.Unmarshal(raw, &d); err != nil || string(d.Reason) != reason || policy != risk.PolicyVersion ||
		accountAsOf != a.snapshot.ObservedAt || quoteAsOf != d.QuoteAsOf {
		t.Fatal(d, reason, policy, accountAsOf, quoteAsOf, err)
	}
	return d, portfolio, intent
}

func checkCapacityRows(t *testing.T, a capacityAccount, approvals, decisions int) {
	t.Helper()
	var ok bool
	err := a.book.Pool.QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM approvals)=$1::bigint AND (SELECT count(*) FROM order_intents)=$1 AND
		(SELECT count(*) FROM reservations)=$1 AND (SELECT count(*) FROM outbox)=$1 AND
		(SELECT count(*) FROM audit_events WHERE action='APPROVED')=$1 AND
		(SELECT count(*) FROM risk_decisions WHERE reason='ALLOW')=$1 AND (SELECT count(*) FROM risk_decisions)=$2::bigint`,
		approvals, decisions).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("expected %d complete approvals and %d durable risk decisions, err=%v", approvals, decisions, err)
	}
}

func TestReplayCapacityConcurrentProposals(t *testing.T) {
	raw, err := os.ReadFile("../evals/fixtures/replay-capacity-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		ObservedAt int64          `json:"observed_at"`
		Cases      []capacityCase `json:"cases"`
	}
	if err := config.Decode(raw, &f); err != nil || len(f.Cases) != 6 {
		t.Fatal("frozen scenarios", err)
	}
	for _, tc := range f.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			a := newCapacityAccount(t, tc.Balances, f.ObservedAt)
			first := a.create(t, "manual-first", tc.First)
			second := a.create(t, "manual-second", tc.Second)
			i1, i2, err := competeCapacity(t, a, first, second)
			allowed := 1
			if tc.Want.Reason == risk.Allow {
				allowed++
				if err != nil || i2.ID <= 0 || i1.ID == i2.ID {
					t.Fatal(i1, i2, err)
				}
			} else if !errors.Is(err, tc.Want.Reason) || i2 != (store.Intent{}) {
				t.Fatal(i2, err)
			}
			f1, version1, link1 := decisionFor(t, a, first)
			d, version2, link2 := decisionFor(t, a, second)
			if f1.Reason != risk.Allow || version1 != 1 || version2 != 2 || link1 == nil || *link1 != i1.ID ||
				((link2 == nil) != (i2.ID == 0)) || (link2 != nil && *link2 != i2.ID) {
				t.Fatal(version1, version2, link1, link2)
			}
			w := tc.Want
			if d.Reason != w.Reason || d.ManagedNAV.String() != w.NAV || d.AvailableCash.String() != w.Cash ||
				d.AvailableBase.String() != w.Base || d.LocalBuys.String() != w.LocalBuys || d.Projected.String() != w.Projected || d.RequiredCash.String() != w.RequiredCash {
				t.Fatalf("second decision=%+v, frozen=%+v", d, w)
			}
			state, err := a.accounts.Current(t.Context())
			if err != nil || state.Version != int64(allowed+1) {
				t.Fatal(state.Version, err)
			}
			head, err := a.book.Current(t.Context(), a.b, second.v.Payload.ProposalID)
			if err != nil || (head.State == "APPROVED") != (i2.ID != 0) {
				t.Fatal(head.State, err)
			}
			got, err := first.confirm(t.Context(), a.book)
			if err != nil || got != i1 {
				t.Fatal("repeat changed decision", got, err)
			}
			checkCapacityRows(t, a, allowed, 2)
			t.Logf("case=%s row_lock_verified=true read_versions=%d,%d second=%s cash=%s base=%s projected=%s intents=%d reservations=%d decisions=2",
				tc.Name, version1, version2, d.Reason, d.AvailableCash, d.AvailableBase, d.Projected, allowed, allowed)
		})
	}
}

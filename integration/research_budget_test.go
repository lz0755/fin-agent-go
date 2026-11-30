//go:build integration

package integration

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func researchLease(t *testing.T, f researchFixture, id string, policy research.Policy) *research.Lease {
	t.Helper()
	scope := f.scope
	scope.RunID = id
	j := research.Journal{Pool: f.archive.Pool, Account: f.accounts.AccountID}
	l, prior, err := j.Begin(t.Context(), scope, policy, strings.Repeat("a", 64))
	if err != nil || prior != nil || l == nil {
		t.Fatal(prior, err)
	}
	t.Cleanup(l.Close)
	return l
}

// Release all callers together and count committed reservations, including
// every rejection. The two workers use independent PostgreSQL connections.
func raceReservations(t *testing.T, count, allowed int, denied string, reserve func(int) error) {
	t.Helper()
	start := make(chan struct{})
	results := make(chan error, count)
	for i := range count {
		go func() { <-start; results <- reserve(i) }()
	}
	close(start)
	n := 0
	for range count {
		err := <-results
		if err == nil {
			n++
		} else if err.Error() != denied {
			t.Fatal(err)
		}
	}
	if n != allowed {
		t.Fatalf("admitted %d of %d, want %d", n, count, allowed)
	}
}
func TestSingleAgentSharedReservations(t *testing.T) {
	t.Run("parallel-actors", func(t *testing.T) {
		f := researchDemo(t)
		p := loopBudget(t)
		p.RunModels = 2
		p.RunTools = 3
		l := researchLease(t, f, "parallel", p)
		raceReservations(t, 7, 2, "BUDGET_RUN_MODEL_CALLS", func(i int) error { _, err := l.ReserveModel(t.Context(), fmt.Sprintf("branch-%d", i), 25); return err })
		raceReservations(t, 8, 3, "BUDGET_RUN_TOOL_CALLS", func(i int) error {
			_, err := l.ReserveTool(t.Context(), fmt.Sprintf("branch-%d", i), tools.Quote)
			return err
		})
		if _, err := l.ReserveTool(t.Context(), "single", "order.submit"); err == nil || err.Error() != "TOOL_NOT_ALLOWED" {
			t.Fatal(err)
		}
		r := readResearch(t, f, "parallel")
		if r.Totals.Models != 2 || r.Totals.Tools != 3 || r.Totals.Tokens != 2*(25+p.OutputCap) {
			t.Fatal(r.Totals)
		}
		t.Logf("competing_actors model_requests=7 accepted=%d tool_requests=8 accepted=%d", r.Totals.Models, r.Totals.Tools)
	})
	t.Run("parallel-tokens", func(t *testing.T) {
		f := researchDemo(t)
		p := loopBudget(t)
		p.OutputCap = 40
		p.RunTokens = 120
		l := researchLease(t, f, "tokens", p)
		raceReservations(t, 7, 2, "BUDGET_TOKENS", func(i int) error { _, err := l.ReserveModel(t.Context(), fmt.Sprintf("actor-%d", i), 20); return err })
		if r := readResearch(t, f, "tokens"); r.Totals.Tokens != 120 {
			t.Fatal(r.Totals)
		}
	})
	for _, period := range []string{"daily", "monthly"} {
		t.Run(period+"-across-runs", func(t *testing.T) {
			f := researchDemo(t)
			p := loopBudget(t)
			p.OutputCap = 4
			const cost = 32000 // 20 input at 1,000 nUSD and 4 output at 3,000 nUSD
			reason := "BUDGET_DAILY_COST"
			if period == "daily" {
				p.DailyCost = cost
			} else {
				p.MonthlyCost = cost
				reason = "BUDGET_MONTHLY_COST"
			}
			first := researchLease(t, f, "first", p)
			second := researchLease(t, f, "second", p)
			// A prior calendar month has a known fully charged settlement.
			_, err := f.archive.Pool.Exec(t.Context(), `INSERT INTO research_calls(run_id,actor,name,kind,budget_day,estimate_input,output_cap,actual_input,actual_output,reserved_nusd,accounted_nusd,status,usage_basis,finished_at)
		VALUES('first','single','fixture-model-v1','model',(date_trunc('month',clock_timestamp() AT TIME ZONE 'UTC')-interval '1 day')::date,20,4,20,4,32000,32000,'OK','PROVIDER',clock_timestamp())`)
			if err != nil {
				t.Fatal(err)
			}
			workers := []*research.Lease{first, second}
			raceReservations(t, 2, 1, reason, func(i int) error { _, err := workers[i].ReserveModel(t.Context(), "single", 20); return err })
			var charged, count int64
			err = f.archive.Pool.QueryRow(t.Context(), `SELECT COALESCE(sum(accounted_nusd),0),count(*) FROM research_calls WHERE budget_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`).Scan(&charged, &count)
			if err != nil || charged != cost || count != 1 {
				t.Fatal(charged, count, err)
			}
			t.Logf("shared_%s_nusd=%d simultaneous_workers=2 admitted=1 previous_month_excluded=true", period, charged)
		})
	}
	t.Run("usage-correction", func(t *testing.T) {
		f := researchDemo(t)
		p := loopBudget(t)
		// Exactly enough for each request when the previous reservation is
		// corrected. Holding both maximum outputs would exceed this limit.
		p.RunTokens = 2400
		script := loopScript(functionsTurn(t, quoteCall(t, "q")), decisionTurn(t, researchDecision("NO_ACTION")))
		r := runArgs(t, f, researchArgs(t, f, "settled", p, script, "/unused/compute.sock"), "")
		if r.Status != "COMPLETED" || r.Totals.Tokens != 160 || r.Calls[0].EstimateInput+r.Calls[0].OutputCap+r.Calls[2].EstimateInput+r.Calls[2].OutputCap <= p.RunTokens {
			t.Fatal(r.Totals, r.Calls)
		}
		foreign := research.Journal{Pool: f.archive.Pool, Account: "unrelated"}
		if _, err := foreign.Cancel(t.Context(), r.ID); err == nil || err.Error() != "RESEARCH_NOT_FOUND" {
			t.Fatal("cross-account", err)
		}
	})
}

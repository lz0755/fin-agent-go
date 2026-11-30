//go:build integration

package integration

import (
	"slices"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/research"
)

func TestSingleAgentPeriodOverrun(t *testing.T) {
	for _, period := range []string{"daily", "monthly"} {
		t.Run(period, func(t *testing.T) {
			f := researchDemo(t)
			p := loopBudget(t)
			reason := "BUDGET_DAILY_COST"
			if period == "daily" {
				p.DailyCost = 4000000
			} else {
				p.MonthlyCost = 4000000
				reason = "BUDGET_MONTHLY_COST"
			}
			turn := assistantTurn(t, "stop", map[string]any{"content": string(rawJSON(t, researchDecision("NO_ACTION")))}, research.Usage{Input: 5000, Output: 0, Total: 5000})
			args := researchArgs(t, f, "overrun", p, loopScript(turn), "/unused/compute.sock")
			r := runArgs(t, f, args, reason)
			if r.Status != "BUDGET_EXHAUSTED" || r.Result != nil || r.Totals.Models != 1 || r.Totals.Tokens != 5000 || r.Totals.Cost != 5000000 || r.Calls[0].UsageBasis != "PROVIDER" || r.Calls[0].ReservedCost > 4000000 {
				t.Fatal(r.Totals, r.Result)
			}
			next := runArgs(t, f, researchArgs(t, f, "next", p, loopScript(turn), "/unused/compute.sock"), reason)
			if next.Status != "BUDGET_EXHAUSTED" || len(next.Calls) != 0 {
				t.Fatal(next)
			}
			t.Logf("%s cap_nusd=4000000 actual_nusd=%d next_run_calls=%d", period, r.Totals.Cost, len(next.Calls))
		})
	}
}
func TestSingleAgentStaleMarket(t *testing.T) {
	f := researchDemo(t)
	f.scope.AsOf += 6000
	script := loopScript(functionsTurn(t, quoteCall(t, "stale")), decisionTurn(t, researchDecision("BUY")))
	r := runArgs(t, f, researchArgs(t, f, "stale", loopBudget(t), script, "/unused/compute.sock"), "STALE_DATA")
	if r.Status != "FAILED" || r.Result != nil || len(r.Calls) != 2 || r.Calls[1].Status != "ERROR" || r.Calls[1].Reason != "STALE_DATA" {
		t.Fatal(r.Status, r.Result, r.Calls)
	}
	f.scope.AsOf -= 6000
	f.scope.Tools = slices.DeleteFunc(slices.Clone(f.scope.Tools), func(s string) bool { return s == "market.get_quote" })
	r = runArgs(t, f, researchArgs(t, f, "hidden-tool", loopBudget(t), script, "/unused/compute.sock"), "TOOL_NOT_ALLOWED")
	if r.Totals.Tools != 0 || r.Result != nil {
		t.Fatal(r.Totals, r.Result)
	}
	noResearchOrders(t, t.Context(), f)
}

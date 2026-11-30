//go:build integration

package integration

import (
	"bytes"
	"reflect"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestDualAgentOptionalTimeout(t *testing.T) {
	f := dualQuote(t)
	ctx := t.Context()
	tx, err := f.archive.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "LOCK TABLE artifacts IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	search := functionsTurn(t, functionCall(t, "optional", "news_search", searchArgs(f.scope.News[0].Query)))
	final := roleTerminal(t, "NO_ACTION", "optional")
	final.ExpectToolText = "TOOL_TIMED_OUT"
	s := roleFixture([]research.ModelTurn{search, final}, []research.ModelTurn{roleTerminal(t, "NO_ACTION")})
	start := time.Now()
	r := runArgs(t, f, dualArgs(t, f, "dual-news-timeout", loopBudget(t), s, "/unused/socket"), "")
	p := fetchReport(t, f, r.ID)
	reportGate(t, p, false, "MISSING_SHARED_EVIDENCE")
	if time.Since(start) < 5*time.Second || p.Branches[1].Decision == nil || p.Branches[0].Status != "COMPLETED" || !slices.Equal(p.Synthesis.OptionalMissing, []string{"intel/news.search/TOOL_TIMED_OUT"}) {
		t.Fatal(p.Synthesis, p.Branches)
	}
	noResearchOrders(t, ctx, f)
	t.Logf("optional_news_timeout_ms=%d sibling_complete=true missing=%s", p.ElapsedMS, p.Synthesis.OptionalMissing[0])
}

func TestDualAgentBudgetAndRepair(t *testing.T) {
	f := dualQuote(t)
	stop := roleTerminal(t, "NO_ACTION")
	look := functionsTurn(t, quoteCall(t, "extra"))
	bad := assistantTurn(t, "stop", map[string]any{"content": "{"}, research.Usage{Input: 30, Output: 10, Total: 40})
	t.Run("shared-model-limit", func(t *testing.T) {
		paused := stop
		paused.DelayMS = 5000
		p := loopBudget(t)
		p.RunModels = 1
		r := runArgs(t, f, dualArgs(t, f, "dual-model-limit", p, roleFixture([]research.ModelTurn{paused}, []research.ModelTurn{paused}), "/unused/socket"), "BUDGET_RUN_MODEL_CALLS")
		v := fetchReport(t, f, r.ID)
		reportGate(t, v, false, "RUN_BUDGET_EXHAUSTED")
		if r.Totals.Models != 1 || r.Totals.Tools != 2 || r.Totals.Unreported != 1 || r.Totals.Cost == 0 || r.Status != "BUDGET_EXHAUSTED" || v.Decision != nil {
			t.Fatal(r.Status, r.Totals, v.Synthesis)
		}
		for _, b := range r.Branches {
			if b.Status != "BUDGET_EXHAUSTED" || b.Result != nil {
				t.Fatal(b)
			}
		}
	})
	t.Run("shared-tool-limit", func(t *testing.T) {
		p := loopBudget(t)
		p.RunTools = 3
		r := runArgs(t, f, dualArgs(t, f, "dual-tool-limit", p, roleFixture([]research.ModelTurn{look, stop}, []research.ModelTurn{look, stop}), "/unused/socket"), "BUDGET_RUN_TOOL_CALLS")
		v := fetchReport(t, f, r.ID)
		reportGate(t, v, false, "RUN_BUDGET_EXHAUSTED")
		if r.Totals.Tools != 3 || r.Totals.Models < 2 || v.Decision != nil {
			t.Fatal(r.Status, r.Totals, v.Synthesis)
		}
	})
	t.Run("per-role-limit", func(t *testing.T) {
		p := loopBudget(t)
		p.AgentModels = 1
		r := runArgs(t, f, dualArgs(t, f, "dual-role-limit", p, roleFixture([]research.ModelTurn{look, stop}, []research.ModelTurn{stop}), "/unused/socket"), "BUDGET_AGENT_MODEL_CALLS")
		v := fetchReport(t, f, r.ID)
		reportGate(t, v, false, "RUN_BUDGET_EXHAUSTED")
		if r.Totals.Models != 2 || v.Branches[1].Status != "COMPLETED" || v.Branches[0].Status != "BUDGET_EXHAUSTED" || len(v.Branches[0].Observations) != 1 {
			t.Fatal(r.Totals, v.Branches)
		}
	})
	t.Run("one-repair-for-run", func(t *testing.T) {
		r := runArgs(t, f, dualArgs(t, f, "dual-repair", loopBudget(t), roleFixture([]research.ModelTurn{bad, stop}, []research.ModelTurn{bad, stop}), "/unused/socket"), "INVALID_AGENT_OUTPUT")
		v := fetchReport(t, f, r.ID)
		reportGate(t, v, false, "RUN_FAILED")
		done := 0
		for _, b := range v.Branches {
			if b.Decision != nil && b.Status == "COMPLETED" {
				done++
			}
		}
		if done != 1 || r.Totals.Models != 3 || v.Decision != nil {
			t.Fatal(done, r.Totals, v.Branches)
		}
	})
	t.Run("shared-token-limit", func(t *testing.T) {
		p := loopBudget(t)
		p.RunTokens = p.OutputCap
		r := runArgs(t, f, dualArgs(t, f, "dual-token", p, roleFixture([]research.ModelTurn{stop}, []research.ModelTurn{stop}), "/unused/socket"), "BUDGET_TOKENS")
		v := fetchReport(t, f, r.ID)
		reportGate(t, v, false, "RUN_BUDGET_EXHAUSTED")
		if r.Totals.Models != 0 || r.Totals.Tools != 2 || r.Totals.Cost != 0 {
			t.Fatal(r.Totals)
		}
	})
	noResearchOrders(t, t.Context(), f)
}

func TestDualAgentCancellationRecovery(t *testing.T) {
	f := dualQuote(t)
	fast := roleTerminal(t, "NO_ACTION")
	slow := fast
	slow.DelayMS = 20000
	s := roleFixture([]research.ModelTurn{fast}, []research.ModelTurn{slow})
	for _, mode := range []string{"cancel", "kill", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			id := "dual-stop-" + mode
			policy := loopBudget(t)
			if mode == "deadline" {
				policy.DeadlineMS = 1800
			}
			args := dualArgs(t, f, id, policy, s, "/unused/socket")
			proc := startResearch(t, f, args)
			live := waitDual(t, f, id, func(r research.Run) bool {
				return len(r.Branches) == 2 && r.Branches[0].Status == "COMPLETED" && r.Branches[1].Status == "RUNNING" && slices.ContainsFunc(r.Calls, func(c record.CallRecord) bool {
					return c.Actor == record.Counter && c.Kind == "model" && c.Status == "RESERVED"
				})
			})
			running := fetchReport(t, f, id)
			reportGate(t, running, false, "RUN_RUNNING")
			state, reason := "TIMED_OUT", "RESEARCH_TIMED_OUT"
			switch mode {
			case "cancel":
				state, reason = "CANCELLED", "RESEARCH_CANCELLED"
				got := runArgs(t, f, []string{"cancel-research", id}, "")
				if !got.CancelRequested {
					t.Fatal(got.Status)
				}
			case "kill":
				state, reason = "INTERRUPTED", "RESEARCH_INTERRUPTED"
				if err := proc.cmd.Process.Signal(syscall.SIGKILL); err != nil {
					t.Fatal(err)
				}
			}
			awaitResearch(t, proc)
			r := waitDual(t, f, id, func(r research.Run) bool { return r.Status == state })
			p := fetchReport(t, f, id)
			reportGate(t, p, false, "RUN_"+state)
			if p.Decision != nil || r.Result != nil || p.Branches[0].Status != "COMPLETED" || p.Branches[0].Decision == nil || p.Branches[1].Status != state || p.Branches[1].Decision != nil || live.Totals != r.Totals || p.Totals.Models != 2 || p.Totals.Unreported != 1 {
				t.Fatal(r.Status, p.Branches, p.Totals, live.Totals)
			}
			beforeRetry := readResearch(t, f, id)
			if !bytes.Equal(rawJSON(t, r), rawJSON(t, beforeRetry)) || !reflect.DeepEqual(beforeRetry, runArgs(t, f, args, reason)) {
				t.Fatal("retry after stop changed durable research")
			}
			reader := record.Reader{Pool: f.archive.Pool, Account: f.accounts.AccountID}
			end, err := reader.Events(t.Context(), id, r.EventCursor-1)
			if err != nil || len(end.Events) != 1 || end.Events[0].Kind != "finished" || end.Events[0].State != state {
				t.Fatal(end, err)
			}
			noResearchOrders(t, t.Context(), f)
			t.Logf("A23 mode=%s run=%s intel=COMPLETED counter=%s models=%d pending_usage_estimated=%d retry_additional_calls=0 proposal_approval_intent_rows=0", mode, r.Status, p.Branches[1].Status, r.Totals.Models, r.Totals.Unreported)
		})
	}
}

func TestDualAgentMigration(t *testing.T) {
	f := researchDemo(t)
	// Use a second database through schema 023 with an existing single run.
	old := runArgs(t, f, researchArgs(t, f, "v1-preserved", loopBudget(t), loopScript(decisionTurn(t, researchDecision("NO_ACTION"))), "/unused/socket"), "")
	pool := isolatedPool(t)
	schemaThrough(t, pool, "023_research_events.sql")
	ctx := t.Context()
	_, err := pool.Exec(ctx, `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,finished_at,status,result)
		VALUES($1,$2,$3,$4,1,$5,$6,$7,'COMPLETED',$8)`, old.ID, old.Account, old.BindingHash, rawJSON(t, old.Spec), old.Started, old.Deadline, old.Finished, rawJSON(t, old.Result))
	if err != nil {
		t.Fatal(err)
	}
	j := record.Reader{Pool: pool, Account: old.Account}
	before, err := j.Read(ctx, old.ID)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	after, err := j.Read(ctx, old.ID)
	if err != nil || !reflect.DeepEqual(after, before) || after.Branches != nil {
		t.Fatal(after, err)
	}
	var branches int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM research_branches").Scan(&branches); err != nil || branches != 0 {
		t.Fatal(branches, err)
	}
	t.Log("migration=023 repeated=true unchanged_single_run=true fabricated_branches=0")
}

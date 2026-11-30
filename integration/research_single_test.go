//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

type replayScript struct {
	Version string               `json:"schema_version"`
	Model   string               `json:"model"`
	Turns   []research.ModelTurn `json:"turns"`
}

func loadReplayJSON(t *testing.T, path string, out any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
}
func loopBudget(t *testing.T) research.Policy {
	t.Helper()
	var p research.Policy
	loadReplayJSON(t, "../deploy/research-budget.json", &p)
	return p
}
func loopScript(turns ...research.ModelTurn) replayScript {
	return replayScript{"model-replay/v1", "fixture-model-v1", turns}
}
func rawJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func assistantTurn(t *testing.T, finish string, msg map[string]any, usage any) research.ModelTurn {
	t.Helper()
	msg["role"] = "assistant"
	body := map[string]any{"model": "fixture-model-v1", "choices": []any{map[string]any{"index": 0, "finish_reason": finish, "message": msg}}}
	if usage != nil {
		body["usage"] = usage
	}
	return research.ModelTurn{HTTPStatus: 200, Response: rawJSON(t, body)}
}
func researchDecision(action string) research.Decision {
	return research.Decision{Status: "COMPLETE", Action: action, Summary: "Fixture decision from the frozen research scope.", Citations: []tools.NewsCitation{}, Warnings: []string{}, Missing: []string{}}
}
func decisionTurn(t *testing.T, d research.Decision) research.ModelTurn {
	return assistantTurn(t, "stop", map[string]any{"content": string(rawJSON(t, d))}, research.Usage{Input: 80, Output: 20, Total: 100})
}
func functionCall(t *testing.T, id, name string, args any) map[string]any {
	t.Helper()
	return map[string]any{"id": id, "type": "function", "function": map[string]any{"name": name, "arguments": string(rawJSON(t, args))}}
}
func functionsTurn(t *testing.T, calls ...map[string]any) research.ModelTurn {
	return assistantTurn(t, "tool_calls", map[string]any{"tool_calls": calls}, research.Usage{Input: 45, Output: 15, Total: 60})
}
func quoteCall(t *testing.T, id string) map[string]any {
	return functionCall(t, id, "market_get_quote", map[string]string{"symbol": "BTCUSDT"})
}

func researchArgs(t *testing.T, f researchFixture, id string, p research.Policy, script replayScript, socket string) []string {
	t.Helper()
	scope := f.scope
	scope.RunID = id
	return []string{"run-research", evidenceFile(t, scope), evidenceFile(t, p), evidenceFile(t, script), socket}
}
func runArgs(t *testing.T, f researchFixture, args []string, reason string) research.Run {
	t.Helper()
	var r research.Run
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, args...), &r, reason)
	return r
}
func readResearch(t *testing.T, f researchFixture, id string) research.Run {
	t.Helper()
	return runArgs(t, f, []string{"research-run", id}, "")
}
func noResearchOrders(t *testing.T, ctx context.Context, f researchFixture) {
	t.Helper()
	var n int
	err := f.archive.Pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM proposal_heads)+(SELECT count(*) FROM approvals)+(SELECT count(*) FROM order_intents)").Scan(&n)
	if err != nil || n != 0 {
		t.Fatal("research business writes", n, err)
	}
}

func TestSingleAgentRecordedLoop(t *testing.T) {
	f := researchDemo(t)
	args := []string{"run-research", "../deploy/research-replay.json", "../deploy/research-budget.json", "../evals/fixtures/single-agent-no-action.json", filepath.Join(t.TempDir(), "executor.sock")}
	r := runArgs(t, f, args, "")
	if r.Status != "COMPLETED" || r.Result == nil || r.Result.Action != "NO_ACTION" || r.Result.Status != "COMPLETE" || r.Totals != (research.Totals{Models: 2, Tools: 2, Tokens: 506, Cost: 738000}) || len(r.Calls) != 4 {
		t.Fatalf("run=%s totals=%+v outcome=%+v calls=%d", r.Status, r.Totals, r.Result, len(r.Calls))
	}
	if len(r.Result.EvidenceIDs) != 1 || !slices.Equal(r.Result.EvidenceIDs, []string{"a708aa8b840c468fd39b89b27278781d1846964269b299fae4526b772a7b1ddc"}) ||
		r.Calls[1].Name != tools.Quote || r.Calls[2].Name != tools.Search || r.Spec.Provider != "eino-openai-replay" || r.Spec.ResponseFormat != "json_object" || len(r.Spec.PromptHash) != 64 || r.Spec.Prices.Version != "fixture-prices/v1" || !r.Spec.Prices.Synthetic || len(r.Spec.FixtureHash) != 64 {
		t.Fatal(r.Result, r.Spec)
	}
	var search struct {
		CallID  string            `json:"tool_call_id"`
		Receipt tools.NewsReceipt `json:"news_receipt"`
		Result  tools.NewsResult  `json:"result"`
	}
	if err := json.Unmarshal(r.Calls[2].Detail, &search); err != nil || search.CallID != "news-1" || search.Receipt.ID == "" || search.Result.Receipt != search.Receipt || len(search.Result.Items) != 1 || search.Result.Items[0].ID != r.Result.EvidenceIDs[0] {
		t.Fatal(search, err)
	}
	for _, c := range r.Calls {
		if c.Status != "OK" || c.Finished == nil || c.Actor != "single" || c.Day != c.Started.UTC().Format("2006-01-02") {
			t.Fatal(c)
		}
		if c.Kind == "model" && (c.ActualInput == nil || c.ActualOutput == nil || c.UsageBasis != "PROVIDER" || c.ReservedCost <= c.AccountedCost || !strings.Contains(string(c.Detail), "request_sha256")) {
			t.Fatal(c)
		}
	}
	read := readResearch(t, f, r.ID)
	replayed := runArgs(t, f, args, "")
	if !reflect.DeepEqual(read, r) || !reflect.DeepEqual(replayed, r) {
		t.Fatal("stored terminal record changed")
	}
	changed := loopBudget(t)
	changed.RunModels--
	changedArgs := slices.Clone(args)
	changedArgs[2] = evidenceFile(t, changed)
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, changedArgs...), nil, "RESEARCH_BINDING_MISMATCH")
	noResearchOrders(t, t.Context(), f)
	t.Logf("run=%s verified_evidence=%s receipt=%s model_calls=2 tool_calls=2 tokens=%d synthetic_nusd=%d replay_same_call_ids=true", r.Status, r.Result.EvidenceIDs[0], search.Receipt.ID, r.Totals.Tokens, r.Totals.Cost)
}

func TestSingleAgentDecisionsAndBounds(t *testing.T) {
	f := researchDemo(t)
	p := loopBudget(t)
	socket := filepath.Join(t.TempDir(), "executor.sock")
	ok := decisionTurn(t, researchDecision("NO_ACTION"))
	wrongModel := ok
	wrongModel.Response = json.RawMessage(strings.Replace(string(ok.Response), "fixture-model-v1", "other-model", 1))
	bad := assistantTurn(t, "stop", map[string]any{"content": "invalid"}, research.Usage{Input: 45, Output: 15, Total: 60})
	buy := decisionTurn(t, researchDecision("BUY"))
	forged := researchDecision("NO_ACTION")
	forged.Citations = []tools.NewsCitation{{EvidenceID: strings.Repeat("f", 64)}}
	partial := researchDecision("NO_ACTION")
	partial.Status = "INSUFFICIENT_EVIDENCE"
	partial.Missing = []string{"archived market commentary unavailable"}
	search := functionsTurn(t, functionCall(t, "search", "news_search", searchArgs("no recorded search")))
	quote := functionsTurn(t, quoteCall(t, "q"))
	unauthorized := functionCall(t, "write", "order_submit", map[string]string{})
	unknown := assistantTurn(t, "stop", map[string]any{"content": string(rawJSON(t, researchDecision("NO_ACTION")))}, nil)
	badUsage := assistantTurn(t, "stop", map[string]any{"content": "{}"}, map[string]int{"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 2})
	over := assistantTurn(t, "stop", map[string]any{"content": string(rawJSON(t, researchDecision("NO_ACTION")))}, research.Usage{Input: 6000, Output: 2, Total: 6002})
	capped := assistantTurn(t, "stop", map[string]any{"content": "{}"}, research.Usage{Input: 30, Output: 1025, Total: 1055})
	apiErr := research.ModelTurn{HTTPStatus: 429, Response: rawJSON(t, map[string]any{"error": map[string]string{"message": "fixture rate limit", "type": "rate_limit"}, "usage": research.Usage{Input: 17, Output: 0, Total: 17}})}
	type scenario struct {
		id             string
		script         replayScript
		policy         func(*research.Policy)
		status, reason string
		models, tools  int
	}
	cases := []scenario{
		{"explicit-partial", loopScript(decisionTurn(t, partial)), nil, "INSUFFICIENT_EVIDENCE", "", 1, 0},
		{"missing-core", loopScript(buy), nil, "INSUFFICIENT_EVIDENCE", "", 1, 0},
		{"optional-missing", loopScript(search, ok), nil, "INSUFFICIENT_EVIDENCE", "", 2, 1},
		{"forged-citation", loopScript(quote, decisionTurn(t, forged)), nil, "FAILED", "INVALID_EVIDENCE_CITATION", 2, 1},
		{"blocked-batch", loopScript(functionsTurn(t, quoteCall(t, "q"), unauthorized)), nil, "FAILED", "TOOL_NOT_ALLOWED", 1, 0},
		{"duplicate-call", loopScript(quote, quote), nil, "FAILED", "INVALID_TOOL_CALL", 2, 1},
		{"scope-override", loopScript(functionsTurn(t, functionCall(t, "a", "account_get_snapshot", map[string]string{"account_id": "other"}))), nil, "FAILED", "INVALID_TOOL_ARGUMENTS", 1, 1},
		{"unexpected-model", loopScript(wrongModel), nil, "FAILED", "INVALID_MODEL_RESPONSE", 1, 0},
		{"one-repair", loopScript(bad, ok), nil, "COMPLETED", "", 2, 0},
		{"two-bad-results", loopScript(bad, bad, ok), nil, "FAILED", "INVALID_AGENT_OUTPUT", 2, 0},
		{"repair-tools", loopScript(bad, quote), nil, "FAILED", "INVALID_MODEL_RESPONSE", 2, 0},
		{"actor-model-limit", loopScript(bad, ok), func(p *research.Policy) { p.AgentModels = 1 }, "BUDGET_EXHAUSTED", "BUDGET_AGENT_MODEL_CALLS", 1, 0},
		{"run-model-limit", loopScript(bad, ok), func(p *research.Policy) { p.RunModels = 1 }, "BUDGET_EXHAUSTED", "BUDGET_RUN_MODEL_CALLS", 1, 0},
		{"actor-tool-limit", loopScript(functionsTurn(t, quoteCall(t, "q"), quoteCall(t, "q2"))), func(p *research.Policy) { p.AgentTools = 1 }, "BUDGET_EXHAUSTED", "BUDGET_AGENT_TOOL_CALLS", 1, 1},
		{"run-tool-limit", loopScript(quote), func(p *research.Policy) { p.RunTools = 0 }, "BUDGET_EXHAUSTED", "BUDGET_RUN_TOOL_CALLS", 1, 0},
		{"token-admission", loopScript(ok), func(p *research.Policy) { p.RunTokens = 100 }, "BUDGET_EXHAUSTED", "BUDGET_TOKENS", 0, 0},
		{"actual-overrun", loopScript(over), func(p *research.Policy) { p.RunTokens = 4000 }, "BUDGET_EXHAUSTED", "BUDGET_TOKENS", 1, 0},
		{"output-cap", loopScript(capped), nil, "FAILED", "MODEL_OUTPUT_CAP_EXCEEDED", 1, 0},
		{"daily-limit", loopScript(ok), func(p *research.Policy) { p.DailyCost = 0 }, "BUDGET_EXHAUSTED", "BUDGET_DAILY_COST", 0, 0},
		{"monthly-limit", loopScript(ok), func(p *research.Policy) { p.MonthlyCost = 0 }, "BUDGET_EXHAUSTED", "BUDGET_MONTHLY_COST", 0, 0},
		{"provider-error", loopScript(apiErr, ok), nil, "FAILED", "MODEL_CALL_FAILED", 1, 0},
		{"usage-absent", loopScript(unknown, ok), nil, "FAILED", "MODEL_USAGE_UNKNOWN", 1, 0},
		{"usage-malformed", loopScript(badUsage, ok), nil, "FAILED", "MODEL_USAGE_UNKNOWN", 1, 0},
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) {
			policy := p
			if c.policy != nil {
				c.policy(&policy)
			}
			r := runArgs(t, f, researchArgs(t, f, c.id, policy, c.script, socket), c.reason)
			if r.Status != c.status || r.Reason != c.reason || r.Totals.Models != c.models || r.Totals.Tools != c.tools || r.Finished == nil {
				t.Fatalf("status=%s reason=%s totals=%+v", r.Status, r.Reason, r.Totals)
			}
			if c.reason != "" && r.Result != nil {
				t.Fatal(r.Result)
			}
			if c.status == "INSUFFICIENT_EVIDENCE" && (r.Result == nil || r.Result.Action != "NO_ACTION" || len(r.Result.Missing) == 0) {
				t.Fatal(r.Result)
			}
			switch c.id {
			case "optional-missing":
				if r.Calls[1].Reason != "SNAPSHOT_MISSING" || !slices.Contains(r.Result.Missing, "news.search/SNAPSHOT_MISSING") {
					t.Fatal(r.Calls[1], r.Result)
				}
			case "one-repair":
				var meter struct {
					Repair bool `json:"format_repair"`
				}
				if json.Unmarshal(r.Calls[1].Detail, &meter) != nil || !meter.Repair || r.Totals.Tokens != 160 {
					t.Fatal(r.Calls, r.Totals)
				}
			case "actual-overrun":
				if r.Totals.Tokens != 6002 || r.Totals.Cost != 6006000 {
					t.Fatal(r.Totals)
				}
			case "provider-error":
				if r.Totals.Tokens != 17 || r.Totals.Cost != 17000 || r.Calls[0].Status != "ERROR" || r.Calls[0].UsageBasis != "PROVIDER" {
					t.Fatal(r.Calls, r.Totals)
				}
			case "usage-absent", "usage-malformed":
				call := r.Calls[0]
				if r.Totals.Unreported != 1 || r.Totals.Tokens != call.EstimateInput+call.OutputCap || call.ActualInput != nil || call.AccountedCost != call.ReservedCost || call.UsageBasis != "ESTIMATED" {
					t.Fatal(call, r.Totals)
				}
			}
		})
	}
	noResearchOrders(t, t.Context(), f)
}

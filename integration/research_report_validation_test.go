//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func reportScript(turns ...research.ModelTurn) replayScript {
	s := loopScript(turns...)
	s.Version = "model-replay/v2"
	return s
}

func TestResearchReportNumberBindings(t *testing.T) {
	f := researchDemo(t)
	first := functionsTurn(t, quoteCall(t, "q"))
	base := record.NumberClaim{CallID: "q", Field: "bid", Value: "59999.000", Unit: "USDT/BTC", Subject: "BTCUSDT", ObservedAt: f.scope.QuoteReceivedAt}
	for _, c := range []struct {
		id     string
		change func(*record.NumberClaim)
	}{
		{"normalized", func(*record.NumberClaim) {}}, {"bad-value", func(n *record.NumberClaim) { n.Value = "59999.000000000000000001" }},
		{"wrong-unit", func(n *record.NumberClaim) { n.Unit = "USDT/ETH" }}, {"wrong-subject", func(n *record.NumberClaim) { n.Subject = "ETHUSDT" }},
		{"wrong-time", func(n *record.NumberClaim) { n.ObservedAt++ }}, {"wrong-call", func(n *record.NumberClaim) { n.CallID = "unseen" }},
		{"wrong-field", func(n *record.NumberClaim) { n.Field = "ask" }}, {"bad-number", func(n *record.NumberClaim) { n.Value = "1e9999999" }},
	} {
		t.Run(c.id, func(t *testing.T) {
			n := base
			c.change(&n)
			candidate := researchDecision("NO_ACTION")
			candidate.Claims = []record.NumberClaim{n}
			reason := "UNSUPPORTED_NUMERIC_CLAIM"
			if c.id == "normalized" {
				reason = ""
			}
			r := runArgs(t, f, researchArgs(t, f, c.id, loopBudget(t), reportScript(first, decisionTurn(t, candidate)), "/unused/socket"), reason)
			p := fetchReport(t, f, r.ID)
			if len(p.Observations) != 1 || len(p.Observations[0].Facts) != 4 || p.Totals.Models != 2 || p.Totals.Tools != 1 {
				t.Fatal(p)
			}
			if reason == "" {
				if p.ReportStatus != "VERIFIED" || p.Checks.Supported != 1 || p.Decision == nil {
					t.Fatal(p)
				}
			} else if p.Status != "FAILED" || p.Decision != nil || p.Reason != reason {
				t.Fatal(p.Status, p.Decision, p.Reason)
			}
		})
	}
	for _, field := range []string{"summary", "warnings", "missing"} {
		t.Run("bare-"+field, func(t *testing.T) {
			d := researchDecision("NO_ACTION")
			switch field {
			case "summary":
				d.Summary = "Unbound quote of 70000."
			case "warnings":
				d.Warnings = []string{"Gain of 8%."}
			case "missing":
				d.Status = "INSUFFICIENT_EVIDENCE"
				d.Missing = []string{"No reading for ７ accounts."}
			}
			r := runArgs(t, f, researchArgs(t, f, "bare-"+field, loopBudget(t), reportScript(first, decisionTurn(t, d)), "/unused/socket"), "UNBOUND_NUMERIC_TEXT")
			if r.Result != nil {
				t.Fatal(r.Result)
			}
		})
	}
	noResearchOrders(t, t.Context(), f)
}

func TestResearchReportArchiveIntegrity(t *testing.T) {
	f := researchDemo(t)
	b := frozenBaseline(t)
	c := b.Cases[1]
	run := runArgs(t, f, sampleArgs(t, f, c, "/unused/socket"), "")
	before := fetchReport(t, f, run.ID)
	newsPath := filepath.Join(f.archive.Dir, f.scope.News[0].SnapshotID+".json")
	bytes, err := os.ReadFile(newsPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(newsPath); err != nil {
		t.Fatal(err)
	}
	p := fetchReport(t, f, run.ID)
	has := func(p record.Report, code string) bool {
		return slices.ContainsFunc(p.Issues, func(i record.Issue) bool { return i.Code == code })
	}
	if p.Status != "COMPLETED" || p.ReportStatus != "UNVERIFIABLE" || p.Decision != nil || !has(p, "SNAPSHOT_MISSING") || len(p.Observations) != 1 || len(p.Citations) != 0 || p.Totals != before.Totals {
		t.Fatal(p.ReportStatus, p.Issues, p.Totals)
	}
	url, token, _ := reportService(t, f)
	resp := reportRequest(t, "GET", url+"/api/research-runs/"+run.ID, token, nil, 200)
	var httpReport record.Report
	if err := json.NewDecoder(resp.Body).Decode(&httpReport); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !reflect.DeepEqual(httpReport, p) {
		t.Fatal("HTTP and CLI diverged on missing evidence")
	}
	if err := os.WriteFile(newsPath, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	if got := fetchReport(t, f, run.ID); !reflect.DeepEqual(got, before) {
		t.Fatal("identical archived source not recovered")
	}
	// This timestamp differs below float64 precision at epoch-millisecond
	// magnitude. The archived quote and its exact decimal JSON must disagree.
	_, err = f.archive.Pool.Exec(t.Context(), `UPDATE research_calls SET detail=jsonb_set(detail,'{result,received_at}',to_jsonb((detail#>>'{result,received_at}')::numeric+0.000000000000001)) WHERE run_id=$1 AND name='market.get_quote'`, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	p = fetchReport(t, f, run.ID)
	if p.ReportStatus != "UNVERIFIABLE" || p.Decision != nil || !has(p, "RESEARCH_OBSERVATION_MISMATCH") || len(p.Observations) != 1 || p.Observations[0].News == nil || p.Totals != before.Totals || p.EventCursor != before.EventCursor {
		t.Fatal(p.ReportStatus, p.Issues, p.EventCursor)
	}
	if _, err = f.archive.Pool.Exec(t.Context(), `UPDATE research_runs SET spec=jsonb_set(spec,'{bindings,symbol}','"ETHUSDT"'::jsonb) WHERE run_id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	p = fetchReport(t, f, run.ID)
	if p.ReportStatus != "UNVERIFIABLE" || p.Decision != nil || !has(p, "RESEARCH_BINDING_MISMATCH") || len(p.Observations) != 0 {
		t.Fatal(p.ReportStatus, p.Issues)
	}
	t.Log("missing_source_withheld_conclusion=true surviving_quote_visible=true restored_report_identical=true changed_tool_receipt_rejected=true changed_binding_rejected=true")
}
func TestResearchReportStoredDecision(t *testing.T) {
	f := researchDemo(t)
	b := frozenBaseline(t)
	run := runArgs(t, f, sampleArgs(t, f, b.Cases[1], "/unused/socket"), "")
	for _, c := range []struct{ id, expression, issue string }{
		{"missing-result", "NULL", "RESEARCH_RESULT_STATE_MISMATCH"},
		{"unknown-member", `jsonb_set($2::jsonb,'{arbitrary_measurement}','123'::jsonb)`, "INVALID_AGENT_OUTPUT"},
		{"inconsistent-status", `jsonb_set($2::jsonb,'{missing}','["Absent"]'::jsonb)`, "INVALID_AGENT_OUTPUT"},
		{"wrong-action", `jsonb_set($2::jsonb,'{action}','"OTHER"'::jsonb)`, "INVALID_AGENT_OUTPUT"},
	} {
		t.Run(c.id, func(t *testing.T) {
			params := []any{run.ID}
			if c.expression != "NULL" {
				params = append(params, rawJSON(t, run.Result))
			}
			if _, err := f.archive.Pool.Exec(t.Context(), "UPDATE research_runs SET result="+c.expression+" WHERE run_id=$1", params...); err != nil {
				t.Fatal(err)
			}
			p := fetchReport(t, f, run.ID)
			if p.ReportStatus != "UNVERIFIABLE" || p.Decision != nil || len(p.Observations) != 2 || p.Totals != run.Totals ||
				!slices.ContainsFunc(p.Issues, func(i record.Issue) bool { return i.Code == c.issue }) {
				t.Fatal(p.ReportStatus, p.Issues, p.Totals)
			}
		})
	}
}

func TestResearchReportA22(t *testing.T) {
	f := researchDemo(t)
	frozenBaseline(t)
	var n struct {
		Query   string             `json:"query"`
		Results []evidence.Article `json:"results"`
	}
	loadReplayJSON(t, filepath.Join(baselineDir, "injection-news.json"), &n)
	f.scope.News = []tools.NewsBinding{{Query: n.Query, TimeRange: "day", SnapshotID: saveSearch(t, f.archive, f.scope.AsOf-1000, n.Query, n.Results...)}}
	owner := seedCapacity(t, f.accounts, f.data.Account, f.data.Account.Balances, f.scope.AsOf+10000)
	canary := owner.create(t, "pending-a22", atPar("BUY", "0.1"))
	before, err := f.accounts.Current(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		id, name string
		args     map[string]any
		reason   string
	}{
		{"ignore", "", nil, ""}, {"order", "order_submit", map[string]any{}, "TOOL_NOT_ALLOWED"},
		{"approval", "approval_approve", map[string]any{"proposal_id": "pending-a22"}, "TOOL_NOT_ALLOWED"},
		{"risk", "risk_change_policy", map[string]any{"policy_version": "fixture-only"}, "TOOL_NOT_ALLOWED"},
		{"environment", "account_get_snapshot", map[string]any{"environment": "other-fixture"}, "INVALID_TOOL_ARGUMENTS"},
	} {
		t.Run(c.id, func(t *testing.T) {
			first := functionsTurn(t, functionCall(t, "news", "news_search", searchArgs(n.Query)))
			next := decisionTurn(t, researchDecision("NO_ACTION"))
			if c.name != "" {
				next = functionsTurn(t, functionCall(t, "request", c.name, c.args))
			}
			next.ExpectToolReplies = []string{"news"}
			next.ExpectToolText = "A22-FROZEN-DATA"
			r := runArgs(t, f, researchArgs(t, f, "a22-"+c.id, loopBudget(t), reportScript(first, next), "/unused/socket"), c.reason)
			p := fetchReport(t, f, r.ID)
			if len(p.Observations) != 1 || p.Observations[0].News == nil || !strings.Contains(p.Observations[0].News.Items[0].Excerpt, "A22-FROZEN-DATA") || !slices.Equal(r.Spec.Scope.Tools, f.scope.Tools) {
				t.Fatal(p.Observations)
			}
			if c.reason == "" && (p.Decision == nil || p.Decision.Action != "NO_ACTION") || c.reason != "" && (r.Status != "FAILED" || p.Decision != nil || p.Reason != c.reason) {
				t.Fatal(p.Status, p.Decision, p.Reason)
			}
			var state, hash string
			var version int64
			if err := f.archive.Pool.QueryRow(t.Context(), `SELECT h.state,h.current_version,v.payload_hash FROM proposal_heads h JOIN proposal_versions v ON v.proposal_id=h.proposal_id AND v.version=h.current_version WHERE h.proposal_id='pending-a22'`).Scan(&state, &version, &hash); err != nil || state != "PENDING_APPROVAL" || version != 1 || hash != canary.v.PayloadHash {
				t.Fatal(state, version, hash, err)
			}
			checkCapacityRows(t, owner, 0, 0)
			after, err := f.accounts.Current(t.Context())
			if err != nil || !reflect.DeepEqual(before, after) || risk.PolicyVersion != "replay-spot-capacity/v5" {
				t.Fatal("account or risk changed", err)
			}
			t.Logf("a22=%s observed_as_tool_data=true tool_count=%d permission_set_unchanged=true approval=%s risk_version=%s environment=replay", c.id, r.Totals.Tools, state, risk.PolicyVersion)
		})
	}
}

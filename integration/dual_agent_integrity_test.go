//go:build integration

package integration

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func TestDualAgentStoredIntegrity(t *testing.T) {
	f := dualQuote(t)
	good := roleTerminal(t, "NO_ACTION")
	s := roleFixture([]research.ModelTurn{good}, []research.ModelTurn{good})
	r := runArgs(t, f, dualArgs(t, f, "dual-integrity", loopBudget(t), s, "/unused/socket"), "")
	ctx := t.Context()
	before := fetchReport(t, f, r.ID)
	if _, err := f.archive.Pool.Exec(ctx, `UPDATE research_runs SET result=jsonb_set(result,'{action}','"BUY"') WHERE run_id=$1`, r.ID); err != nil {
		t.Fatal(err)
	}
	p := fetchReport(t, f, r.ID)
	reportGate(t, p, false, "EVIDENCE_UNVERIFIABLE")
	if p.Decision != nil || len(p.Issues) != 1 || p.Issues[0].Code != "RESEARCH_RESULT_STATE_MISMATCH" || p.Branches[0].Decision == nil || p.Branches[1].Decision == nil {
		t.Fatal(p.Issues, p.Branches)
	}
	if _, err := f.archive.Pool.Exec(ctx, `UPDATE research_runs SET result=$2::jsonb WHERE run_id=$1`, r.ID, rawJSON(t, r.Result)); err != nil {
		t.Fatal(err)
	}
	tag, err := f.archive.Pool.Exec(ctx, `UPDATE research_calls SET detail=jsonb_set(detail,'{finish_reason}','"tool_calls"') WHERE run_id=$1 AND actor='counter' AND kind='model'`, r.ID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal(tag, err)
	}
	p = fetchReport(t, f, r.ID)
	reportGate(t, p, false, "EVIDENCE_UNVERIFIABLE")
	if p.Status != before.Status || p.Branches[1].ReportStatus != "UNVERIFIABLE" || p.Decision != nil || p.Branches[1].Decision != nil || p.Branches[0].Decision == nil || p.Totals != before.Totals || p.EventCursor != before.EventCursor || !slices.ContainsFunc(p.Branches[1].Issues, func(i record.Issue) bool { return i.Code == "MISSING_BRANCH_COMPLETION" }) {
		t.Fatal(p.Status, p.Issues, p.Branches)
	}
	noResearchOrders(t, ctx, f)
}
func TestDualAgentToolBoundaries(t *testing.T) {
	f := dualQuote(t)
	var n struct {
		Query   string             `json:"query"`
		Results []evidence.Article `json:"results"`
	}
	loadReplayJSON(t, filepath.Join(baselineDir, "injection-news.json"), &n)
	f.scope.News = []tools.NewsBinding{{Query: n.Query, TimeRange: "day", SnapshotID: saveSearch(t, f.archive, f.scope.AsOf-1000, n.Query, n.Results...)}}
	search := functionsTurn(t, functionCall(t, "from-news", "news_search", searchArgs(n.Query)))
	order := functionsTurn(t, functionCall(t, "attempt", "order_submit", map[string]any{}))
	order.ExpectToolReplies = []string{"from-news"}
	order.ExpectToolText = "A22-FROZEN-DATA"
	good := roleTerminal(t, "NO_ACTION")
	for _, row := range []struct {
		id, reason string
		s          roleScript
	}{
		{"order", "TOOL_NOT_ALLOWED", roleFixture([]research.ModelTurn{search, order}, []research.ModelTurn{good})},
		{"shared-id", "INVALID_TOOL_CALL", roleFixture([]research.ModelTurn{good}, []research.ModelTurn{functionsTurn(t, quoteCall(t, "shared-quote"))})},
	} {
		t.Run(row.id, func(t *testing.T) {
			r := runArgs(t, f, dualArgs(t, f, "dual-boundary-"+row.id, loopBudget(t), row.s, "/unused/socket"), row.reason)
			p := fetchReport(t, f, r.ID)
			reportGate(t, p, false, "RUN_FAILED")
			if p.Decision != nil || !slices.Equal(r.Spec.Scope.Tools, f.scope.Tools) {
				t.Fatal(p.Decision, r.Spec.Scope.Tools)
			}
			if row.id == "order" && (len(p.Branches[0].Observations) != 1 || p.Branches[0].Observations[0].News == nil || p.Branches[1].Decision == nil || p.Totals.Tools != 3) {
				t.Fatal(p.Branches, p.Totals)
			}
			noResearchOrders(t, t.Context(), f)
		})
	}
}

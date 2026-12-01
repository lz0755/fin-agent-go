//go:build integration

package integration

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func fixedShared(t *testing.T, p record.Report, quality string) tools.VerifiedObservation {
	t.Helper()
	for _, o := range p.Observations {
		if o.Tool == tools.Indicators && o.Quality == quality && o.Job != "" && o.Attempt != "" {
			return o
		}
	}
	t.Fatalf("required real shared calculation missing: status=%s, observations=%+v, issues=%+v", p.Status, p.Observations, p.Issues)
	return tools.VerifiedObservation{}
}

// Use a real enforcing executor. Holding core data constant makes a failed
// branch the sole reason the A23 positive control loses eligibility.
func TestDualAgentFixedResearch(t *testing.T) {
	f := researchDemo(t)
	dir := computeRuntime(t)
	executor := launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	socket := filepath.Join(dir, "executor.sock")
	ids := []string{"shared-quote", "shared-bars", "shared-account", "shared-indicators"}
	buy := roleTerminal(t, "BUY", ids...)
	consensus := roleFixture([]research.ModelTurn{buy}, []research.ModelTurn{buy})
	const control = "dual-direction"
	t.Run("published-disagreement", func(t *testing.T) {
		args := dualArgs(t, f, "dual-disagreement", loopBudget(t), consensus, socket)
		args[3] = dualSample
		r := runArgs(t, f, args, "")
		p := fetchReport(t, f, r.ID)
		fixedShared(t, p, "OK")
		reportGate(t, p, false, "BRANCH_DISAGREEMENT")
		if p.Status != "COMPLETED" || p.ReportStatus != "VERIFIED" || p.Decision == nil || p.Decision.Action != "NO_ACTION" || len(p.Observations) != 4 || p.Checks.Supported != 2 || p.Checks.Claims != 2 || p.Checks.References != 1 || p.Checks.Verified != 1 || p.Citations[0].Grade != "RECONSTRUCTED" {
			t.Fatal(p.Status, p.ReportStatus, p.Checks, p.Issues)
		}
		if len(p.Synthesis.Disagreement) != 2 || p.Branches[0].Decision.Action != "BUY" || p.Branches[1].Decision.Action != "NO_ACTION" || len(p.Branches[0].EvidenceIDs) != 1 || p.Spec.FixtureHash != "85911375f152ca4f9c3f87659c154e4fbaec8ef7218eabfc487ad7165ce91a36" {
			t.Fatal(p.Synthesis)
		}
		for i, b := range p.Branches {
			if len(b.Observations) != 1 || b.Observations[0].CallID != "followup" || i == 0 && b.Observations[0].Tool != tools.Search || i == 1 && b.Observations[0].Tool != tools.Quote {
				t.Fatal(b.Observations)
			}
		}
		if p.Totals.Models != 4 || p.Totals.Tools != 6 || p.Totals.Tokens != 400 || p.Totals.Cost != 560000 || !reflect.DeepEqual(r, runArgs(t, f, args, "")) {
			t.Fatal(p.Totals)
		}
		var jobs int
		if err := f.archive.Pool.QueryRow(t.Context(), "SELECT count(*) FROM calculation_jobs WHERE job_id LIKE 'dual-disagreement-%'").Scan(&jobs); err != nil || jobs != 1 {
			t.Fatal(jobs, err)
		}
		noResearchOrders(t, t.Context(), f)
		t.Logf("views=BUY,NO_ACTION aggregate=NO_ACTION shared_calculations=%d tools=%d models=%d numeric=2/2 citations=1/1 tokens=%d synthetic_nusd=%d elapsed_ms=%d", jobs, p.Totals.Tools, p.Totals.Models, p.Totals.Tokens, p.Totals.Cost, p.ElapsedMS)
	})
	t.Run("same-direction", func(t *testing.T) {
		r := runArgs(t, f, dualArgs(t, f, control, loopBudget(t), consensus, socket), "")
		p := fetchReport(t, f, r.ID)
		fixedShared(t, p, "OK")
		reportGate(t, p, true, "ELIGIBLE_FOR_PRECHECK")
		if p.Decision == nil || p.Decision.Action != "BUY" || p.Synthesis.Agreement != "BUY" || len(p.Synthesis.Missing) != 0 || p.Totals.Tools != 4 || p.Totals.Models != 2 {
			t.Fatal(p.Synthesis, p.Totals)
		}
		noResearchOrders(t, t.Context(), f)
		t.Log("A23 positive_control=BUY common_core_valid=true both_complete=true proposal_precheck_eligible=true persisted_proposals=0")
	})
	failed := research.ModelTurn{HTTPStatus: 429, Response: rawJSON(t, map[string]any{"error": map[string]string{"message": "frozen rate limit"}, "usage": research.Usage{Input: 7, Total: 7}})}
	for _, actor := range []string{record.Intel, record.Counter} {
		t.Run("healthy-core-failed-"+actor, func(t *testing.T) {
			s := roleFixture([]research.ModelTurn{buy}, []research.ModelTurn{buy})
			s.Roles[actor] = []research.ModelTurn{failed}
			r := runArgs(t, f, dualArgs(t, f, "dual-a23-"+actor, loopBudget(t), s, socket), "MODEL_CALL_FAILED")
			p := fetchReport(t, f, r.ID)
			fixedShared(t, p, "OK")
			reportGate(t, p, false, "RUN_FAILED")
			if len(p.Observations) != 4 || p.Decision != nil {
				t.Fatal(p.Status, p.Decision)
			}
			for _, b := range p.Branches {
				if b.Actor == actor && b.Status != "FAILED" || b.Actor != actor && (b.Decision == nil || b.Decision.Action != "BUY") {
					t.Fatal(b)
				}
			}
			noResearchOrders(t, t.Context(), f)
			t.Logf("A23 common_core_valid=true failed_actor=%s surviving_direction=BUY aggregate=null eligible=false proposals=0 approvals=0 intents=0", actor)
		})
	}
	t.Run("optional-with-complete-core", func(t *testing.T) {
		opt := f
		opt.scope.News = slices.Clone(f.scope.News)
		opt.scope.News[0].SnapshotID = strings.Repeat("c", 64)
		search := functionsTurn(t, functionCall(t, "news", "news_search", searchArgs(opt.scope.News[0].Query)))
		last := roleTerminal(t, "NO_ACTION", "news")
		last.ExpectToolText = "SNAPSHOT_MISSING"
		s := roleFixture([]research.ModelTurn{search, last}, []research.ModelTurn{roleTerminal(t, "NO_ACTION", ids...)})
		r := runArgs(t, opt, dualArgs(t, opt, "dual-optional-full", loopBudget(t), s, socket), "")
		p := fetchReport(t, opt, r.ID)
		fixedShared(t, p, "OK")
		reportGate(t, p, false, "NO_ACTION")
		if p.Status != "COMPLETED" || p.ReportStatus != "VERIFIED" || !slices.Equal(p.Synthesis.OptionalMissing, []string{"intel/news.search/SNAPSHOT_MISSING"}) || len(p.Synthesis.Missing) != 0 {
			t.Fatal(p.Synthesis, p.Status, p.Issues)
		}
	})
	t.Run("missing-quote", func(t *testing.T) {
		missing := f
		missing.scope.QuoteReceivedAt--
		r := runArgs(t, missing, dualArgs(t, missing, "dual-quote-missing", loopBudget(t), consensus, socket), "")
		p := fetchReport(t, missing, r.ID)
		fixedShared(t, p, "OK")
		reportGate(t, p, false, "MISSING_SHARED_EVIDENCE")
		if p.Status != "INSUFFICIENT_EVIDENCE" || p.Decision.Action != "NO_ACTION" || !slices.Equal(p.Synthesis.Missing, []string{tools.Quote}) {
			t.Fatal(p.Synthesis, p.Status)
		}
	})
	t.Run("unknown-account", func(t *testing.T) {
		missing := f
		missing.scope.AccountObservedAt--
		r := runArgs(t, missing, dualArgs(t, missing, "dual-account-missing", loopBudget(t), consensus, socket), "")
		p := fetchReport(t, missing, r.ID)
		fixedShared(t, p, "OK")
		reportGate(t, p, false, "INCOMPLETE_RESEARCH_BRANCHES")
		if p.Status != "INSUFFICIENT_EVIDENCE" || p.Decision.Action != "NO_ACTION" || !slices.Contains(p.Synthesis.Missing, tools.Account) {
			t.Fatal(p.Synthesis, p.Status)
		}
	})
	t.Run("indicator-warmup", func(t *testing.T) {
		short := f.data.Dataset
		short.Bars = short.Bars[len(short.Bars)-14:]
		meta, err := f.archive.SaveDataset(t.Context(), short)
		if err != nil {
			t.Fatal(err)
		}
		warm := f
		warm.scope.Bars = []tools.BarBinding{{Limit: 14, DatasetID: meta.ID}}
		r := runArgs(t, warm, dualArgs(t, warm, "dual-warmup", loopBudget(t), consensus, socket), "")
		p := fetchReport(t, warm, r.ID)
		fixedShared(t, p, "INSUFFICIENT_HISTORY")
		reportGate(t, p, false, "INCOMPLETE_RESEARCH_BRANCHES")
		if p.Status != "INSUFFICIENT_EVIDENCE" || p.Decision.Action != "NO_ACTION" || !slices.Contains(p.Synthesis.Missing, tools.Indicators) {
			t.Fatal(p.Synthesis, p.Status)
		}
	})
	executor.stop(t, false)
	t.Run("archive-recheck", func(t *testing.T) {
		p := fetchReport(t, f, control)
		c := fixedShared(t, p, "OK")
		tag, err := f.archive.Pool.Exec(t.Context(), `UPDATE calculation_jobs SET cleanup_status='QUARANTINED' WHERE run_id=$1 AND job_id=$2`, c.Attempt, c.Job)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal(tag, err)
		}
		now := fetchReport(t, f, control)
		reportGate(t, now, false, "EVIDENCE_UNVERIFIABLE")
		if now.Status != "COMPLETED" || now.ReportStatus != "UNVERIFIABLE" || now.Decision != nil || now.Totals != p.Totals || now.EventCursor != p.EventCursor {
			t.Fatal(now.Status, now.ReportStatus, now.Issues)
		}
		noResearchOrders(t, t.Context(), f)
		t.Log("executor_stopped=true quarantined_receipt_withdraws_eligibility=true original_cost_unchanged=true")
	})
}

//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

type roleScript struct {
	Version string                          `json:"schema_version"`
	Model   string                          `json:"model"`
	Roles   map[string][]research.ModelTurn `json:"roles"`
}

const dualSample = "../evals/fixtures/dual-agent-disagreement-v1.json"

func roleFixture(intel, counter []research.ModelTurn) roleScript {
	return roleScript{"dual-model-replay/v1", "fixture-model-v1", map[string][]research.ModelTurn{record.Intel: intel, record.Counter: counter}}
}
func dualArgs(t *testing.T, f researchFixture, id string, p research.Policy, script roleScript, socket string) []string {
	t.Helper()
	s := f.scope
	s.RunID = id
	return []string{"run-dual-research", evidenceFile(t, s), evidenceFile(t, p), evidenceFile(t, script), socket}
}
func dualQuote(t *testing.T) researchFixture {
	t.Helper()
	f := researchDemo(t)
	f.scope.Tools = []string{tools.Quote, tools.Search, tools.Account}
	return f
}
func roleTerminal(t *testing.T, action string, ids ...string) research.ModelTurn {
	turn := decisionTurn(t, researchDecision(action))
	turn.ExpectToolReplies = ids
	return turn
}
func waitDual(t *testing.T, f researchFixture, id string, condition func(research.Run) bool) research.Run {
	t.Helper()
	j := record.Reader{Pool: f.archive.Pool, Account: f.accounts.AccountID}
	until := time.Now().Add(12 * time.Second)
	var r research.Run
	for time.Now().Before(until) {
		var err error
		r, err = j.Read(t.Context(), id)
		if err == nil && condition(r) {
			return r
		}
		if err != nil && err != record.ErrNotFound {
			t.Fatal(err)
		}
		if err == nil && r.Status != "RUNNING" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("run %s status=%s reason=%s calls=%d branches=%v", id, r.Status, r.Reason, len(r.Calls), r.Branches)
	return r
}
func reportGate(t *testing.T, p record.Report, eligible bool, reason string) {
	t.Helper()
	if p.Schema != "dual-research-report/v1" || p.Synthesis == nil || p.Synthesis.Eligible != eligible || p.Synthesis.Reason != reason || len(p.Branches) != 2 || p.Branches[0].Actor != record.Intel || p.Branches[1].Actor != record.Counter {
		t.Fatal(p.Status, p.ReportStatus, p.Synthesis, p.Issues, p.Branches)
	}
}
func TestDualAgentParallelReports(t *testing.T) {
	f := dualQuote(t)
	ids := []string{"shared-quote", "shared-account"}
	d := researchDecision("NO_ACTION")
	d.Claims = []record.NumberClaim{{CallID: "shared-quote", Field: "bid", Value: "59999", Unit: "USDT/BTC", Subject: f.scope.Symbol, ObservedAt: f.scope.QuoteReceivedAt}}
	a := decisionTurn(t, d)
	a.DelayMS = 1500
	a.ExpectToolReplies = ids
	b := a
	args := dualArgs(t, f, "dual-parallel", loopBudget(t), roleFixture([]research.ModelTurn{a}, []research.ModelTurn{b}), "/unused/socket")
	proc := startResearch(t, f, args)
	overlap := waitDual(t, f, "dual-parallel", func(r research.Run) bool {
		n := 0
		for _, c := range r.Calls {
			if c.Kind == "model" && c.Status == "RESERVED" {
				n++
			}
		}
		return n == 2
	})
	for _, b := range overlap.Branches {
		if b.Status != "RUNNING" {
			t.Fatal(b)
		}
	}
	active := fetchReport(t, f, overlap.ID)
	reportGate(t, active, false, "RUN_RUNNING")
	select {
	case <-proc.done:
	case <-time.After(12 * time.Second):
		t.Fatal("run did not finish")
	}
	if proc.err != nil {
		t.Fatal(proc.err, proc.stderr.String())
	}
	r := readResearch(t, f, overlap.ID)
	p := fetchReport(t, f, r.ID)
	reportGate(t, p, false, "MISSING_SHARED_EVIDENCE")
	if r.Status != "INSUFFICIENT_EVIDENCE" || r.Result == nil || r.Result.Action != "NO_ACTION" || p.ReportStatus != "PARTIAL" || p.Checks.Supported != 2 || len(p.Observations) != 2 || r.Totals.Models != 2 || r.Totals.Tools != 2 || r.Totals.Tokens != 200 || r.Totals.Cost != 280000 {
		t.Fatal(r.Status, p.ReportStatus, p.Checks, r.Totals, p.Synthesis)
	}
	if p.Spec.RolePrompts[record.Intel] == p.Spec.RolePrompts[record.Counter] || len(p.Spec.RolePrompts) != 2 {
		t.Fatal(p.Spec.RolePrompts)
	}
	hashes := map[string]string{}
	for _, c := range r.Calls {
		if c.Kind == "model" {
			var meter struct {
				Hash string `json:"request_sha256"`
			}
			if json.Unmarshal(c.Detail, &meter) != nil || !evidence.DigestPattern.MatchString(meter.Hash) {
				t.Fatal(c)
			}
			hashes[c.Actor] = meter.Hash
		}
	}
	if len(hashes) != 2 || hashes[record.Intel] == hashes[record.Counter] {
		t.Fatal(hashes)
	}
	if got := runArgs(t, f, args, ""); !reflect.DeepEqual(r, got) {
		t.Fatal("retry changed the run")
	}
	if !reflect.DeepEqual(p, fetchReport(t, f, r.ID)) {
		t.Fatal("reread changed report")
	}
	url, token, _ := reportService(t, f)
	resp := reportRequest(t, "GET", url+"/api/research-runs/"+r.ID, token, nil, 200)
	var apiReport record.Report
	if err := json.NewDecoder(resp.Body).Decode(&apiReport); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !reflect.DeepEqual(p, apiReport) {
		t.Fatal("CLI and HTTP mismatch")
	}
	events := sseRecords(t, reportRequest(t, "GET", url+"/api/research-runs/"+r.ID+"/events", token, nil, 200), 0)
	states := map[string][]string{}
	for i, e := range events {
		if e.Seq != int64(i+1) {
			t.Fatal(e)
		}
		if e.Kind == "branch" {
			states[e.Actor] = append(states[e.Actor], e.State)
		}
		if e.CallID != nil && e.Actor == "" {
			t.Fatal(e)
		}
	}
	for _, actor := range []string{record.Intel, record.Counter} {
		if !slices.Equal(states[actor], []string{"PENDING", "RUNNING", "COMPLETED"}) {
			t.Fatal(states)
		}
	}
	if events[len(events)-1].Kind != "finished" || events[len(events)-1].Seq != r.EventCursor {
		t.Fatal(events)
	}
	noResearchOrders(t, t.Context(), f)
	t.Logf("parallel_reserved=2 shared_tools=%d models=%d verified_role_claims=%d tokens=%d synthetic_nusd=%d final_event=%d retry_additional_calls=0", r.Totals.Tools, r.Totals.Models, p.Checks.Supported, r.Totals.Tokens, r.Totals.Cost, r.EventCursor)
}

func TestDualAgentA23(t *testing.T) {
	f := dualQuote(t)
	good := roleTerminal(t, "NO_ACTION", "shared-quote", "shared-account")
	failed := research.ModelTurn{HTTPStatus: 429, Response: rawJSON(t, map[string]any{"error": map[string]string{"message": "frozen rate limit"}, "usage": research.Usage{Input: 7, Total: 7}})}
	for _, role := range []string{record.Intel, record.Counter} {
		t.Run(role+"-failed", func(t *testing.T) {
			s := roleFixture([]research.ModelTurn{good}, []research.ModelTurn{good})
			s.Roles[role] = []research.ModelTurn{failed}
			r := runArgs(t, f, dualArgs(t, f, "dual-fail-"+role, loopBudget(t), s, "/unused/socket"), "MODEL_CALL_FAILED")
			p := fetchReport(t, f, r.ID)
			reportGate(t, p, false, "RUN_FAILED")
			if r.Status != "FAILED" || r.Result != nil || p.Decision != nil || len(p.Observations) != 2 || p.Totals.Models != 2 || p.Totals.Cost != 147000 || p.Totals.Unreported != 0 {
				t.Fatal(p.Status, p.Totals, p.Issues)
			}
			for _, b := range p.Branches {
				if b.Actor == role && (b.Status != "FAILED" || b.Reason != "MODEL_CALL_FAILED" || b.Decision != nil) || b.Actor != role && (b.Status != "COMPLETED" || b.Decision == nil) {
					t.Fatal(b)
				}
			}
			noResearchOrders(t, t.Context(), f)
			t.Logf("A23 failed_actor=%s sibling_complete=true proposals=0 approvals=0 intents=0 accounted_tokens=%d", role, p.Totals.Tokens)
		})
	}
	t.Run("explicitly-insufficient", func(t *testing.T) {
		d := researchDecision("NO_ACTION")
		d.Status = "INSUFFICIENT_EVIDENCE"
		d.Missing = []string{"Independent event confirmation"}
		s := roleFixture([]research.ModelTurn{good}, []research.ModelTurn{decisionTurn(t, d)})
		r := runArgs(t, f, dualArgs(t, f, "dual-insufficient", loopBudget(t), s, "/unused/socket"), "")
		p := fetchReport(t, f, r.ID)
		reportGate(t, p, false, "INCOMPLETE_RESEARCH_BRANCHES")
		if p.Status != "INSUFFICIENT_EVIDENCE" || p.Decision == nil || p.Decision.Action != "NO_ACTION" || p.Branches[1].Decision == nil || !slices.Contains(p.Synthesis.Missing, "counter/Independent event confirmation") {
			t.Fatal(p.Synthesis, p.Decision)
		}
	})
	t.Run("cross-role-claim", func(t *testing.T) {
		look := functionsTurn(t, quoteCall(t, "private-read"))
		d := researchDecision("NO_ACTION")
		d.Claims = []record.NumberClaim{{CallID: "private-read", Field: "bid", Value: "59999", Unit: "USDT/BTC", Subject: f.scope.Symbol, ObservedAt: f.scope.QuoteReceivedAt}}
		bad := decisionTurn(t, d)
		bad.DelayMS = 300
		s := roleFixture([]research.ModelTurn{look, roleTerminal(t, "NO_ACTION", "private-read")}, []research.ModelTurn{bad})
		r := runArgs(t, f, dualArgs(t, f, "dual-cross-claim", loopBudget(t), s, "/unused/socket"), "UNSUPPORTED_NUMERIC_CLAIM")
		p := fetchReport(t, f, r.ID)
		reportGate(t, p, false, "RUN_FAILED")
		if p.Branches[0].Decision == nil || p.Branches[1].Decision != nil || len(p.Branches[0].Observations) != 1 || len(p.Branches[1].Observations) != 0 {
			t.Fatal(p.Branches)
		}
	})
	noResearchOrders(t, t.Context(), f)
}

func TestDualAgentOptionalSource(t *testing.T) {
	f := dualQuote(t)
	f.scope.News[0].SnapshotID = strings.Repeat("a", 64)
	search := functionsTurn(t, functionCall(t, "optional", "news_search", searchArgs(f.scope.News[0].Query)))
	final := roleTerminal(t, "NO_ACTION", "optional")
	final.ExpectToolText = "SNAPSHOT_MISSING"
	s := roleFixture([]research.ModelTurn{search, final}, []research.ModelTurn{roleTerminal(t, "NO_ACTION")})
	r := runArgs(t, f, dualArgs(t, f, "dual-optional", loopBudget(t), s, "/unused/socket"), "")
	p := fetchReport(t, f, r.ID)
	reportGate(t, p, false, "MISSING_SHARED_EVIDENCE")
	if p.Branches[0].Status != "COMPLETED" || p.Branches[1].Status != "COMPLETED" || !slices.Equal(p.Branches[0].OptionalMissing, []string{"news.search/SNAPSHOT_MISSING"}) || !slices.Equal(p.Synthesis.OptionalMissing, []string{"intel/news.search/SNAPSHOT_MISSING"}) {
		t.Fatal(p.Branches, p.Synthesis)
	}
	if p.Totals.Models != 3 || p.Totals.Tools != 3 {
		t.Fatal(p.Totals)
	}
	noResearchOrders(t, t.Context(), f)
}
func TestDualAgentFixtureBoundary(t *testing.T) {
	f := dualQuote(t)
	good := roleTerminal(t, "NO_ACTION")
	s := roleFixture([]research.ModelTurn{good}, []research.ModelTurn{good})
	args := dualArgs(t, f, "dual-wrong-entry", loopBudget(t), s, "/unused/socket")
	args[0] = "run-research"
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, args...), nil, "MODEL_FIXTURE_WORKFLOW_MISMATCH")
	args[0] = "run-dual-research"
	args[3] = "../evals/fixtures/single-agent-no-action.json"
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, args...), nil, "MODEL_FIXTURE_WORKFLOW_MISMATCH")
	delete(s.Roles, record.Intel)
	s.Roles["order_sender"] = []research.ModelTurn{good}
	args[3] = evidenceFile(t, s)
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, args...), nil, "INVALID_MODEL_FIXTURE")
	var n int
	if err := f.archive.Pool.QueryRow(t.Context(), "SELECT count(*) FROM research_runs").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	raw, err := os.ReadFile(dualSample)
	if err != nil || evidence.Hash(raw) != "85911375f152ca4f9c3f87659c154e4fbaec8ef7218eabfc487ad7165ce91a36" {
		t.Fatal("sample hash", err)
	}
}

//go:build integration

package integration

import (
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func TestAgentComparisonPairs(t *testing.T) {
	protocol, samples := readComparison(t)
	for i, s := range samples {
		t.Run(s.ID, func(t *testing.T) {
			f := s.open(t)
			dir := computeRuntime(t)
			launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
			socket := filepath.Join(dir, "executor.sock")
			for j, profile := range protocol.Profiles {
				t.Run(profile, func(t *testing.T) {
					arms := []string{"single", "dual"}
					if (i+j)%2 == 1 {
						slices.Reverse(arms)
					}
					pair := map[string]armResult{}
					for n, arm := range arms {
						a := runComparisonArm(t, f, s, protocol.Cases[i], protocol.Contract, profile, arm, socket, n+1)
						t.Logf("comparison_arm=%s", rawJSON(t, a))
						pair[arm] = a
					}
					checkComparisonPair(t, s, profile, pair["single"], pair["dual"])
					noResearchOrders(t, t.Context(), f)
				})
			}
		})
	}
}

func runComparisonArm(t *testing.T, f researchFixture, s corpusSnapshot, c comparisonCase, contract, profile, arm, socket string, order int) armResult {
	t.Helper()
	id := s.ID + "-" + profile + "-" + arm
	policy := loopBudget(t)
	scripts := map[string][]research.ModelTurn{}
	var args []string
	if arm == "single" {
		scripts["single"] = comparisonTurns(t, s, f, c, profile, "single")
		args = researchArgs(t, f, id, policy, reportScript(scripts["single"]...), socket)
	} else {
		for _, actor := range []string{record.Intel, record.Counter} {
			scripts[actor] = comparisonTurns(t, s, f, c, profile, actor)
		}
		args = dualArgs(t, f, id, policy, roleFixture(scripts[record.Intel], scripts[record.Counter]), socket)
	}
	start := time.Now()
	reason := comparisonReason(c, arm)
	r := runArgs(t, f, args, reason)
	p := fetchReport(t, f, id)
	wall := time.Since(start).Milliseconds()
	scope := p.Spec.Scope
	scope.RunID = s.ID
	if !reflect.DeepEqual(scope, f.scope) || p.Spec.Policy != policy || p.Spec.Layer != "A" || p.Spec.Model != "fixture-model-v1" || p.Spec.Provider != "eino-openai-replay" || p.Spec.ResponseFormat != "json_object" || !p.Spec.Prices.Synthetic || p.Spec.Prices.LocalTool != 0 || p.Finished == nil || p.ElapsedMS < 0 || p.Reason != reason {
		t.Fatal("protocol mismatch", id, p.Status, p.Reason, p.Spec)
	}
	checkFrozenFile(t, args[3], p.Spec.FixtureHash)
	a := armResult{ID: s.ID, Event: s.Event, Split: s.Split, Profile: profile, Arm: arm, Run: id, Order: order, Input: s.Hash, Scope: evidence.Hash(rawJSON(t, scope)), Model: p.Spec.Model, Provider: p.Spec.Provider, Contract: contract, Format: p.Spec.ResponseFormat, Policy: policy, Rates: p.Spec.Prices, Risk: risk.PolicyVersion, Prompt: p.Spec.PromptHash, RolePrompts: p.Spec.RolePrompts, Script: p.Spec.FixtureHash, Binding: p.BindingHash, NativeSchema: p.Schema, Status: p.Status, Report: p.ReportStatus, Reason: p.Reason, Elapsed: p.ElapsedMS, Wall: wall, Totals: p.Totals, Nodes: map[string]nodeScore{}, Facts: map[string]string{}, Calls: map[string]int{}}
	if p.Decision != nil {
		a.Action = p.Decision.Action
	}
	if p.Synthesis != nil {
		a.Gate = p.Synthesis.Reason
	}
	for _, call := range r.Calls {
		if call.Kind == "tool" {
			a.Calls[call.Name]++
			continue
		}
		if call.ActualInput == nil || call.ActualOutput == nil {
			t.Fatal("missing actual fixture usage", call.ID)
		}
		a.InputTokens += *call.ActualInput
		a.OutputTokens += *call.ActualOutput
	}
	if a.Totals.Unreported != 0 || a.InputTokens+a.OutputTokens != a.Totals.Tokens || a.InputTokens*a.Rates.Input+a.OutputTokens*a.Rates.Output != a.Totals.Cost {
		t.Fatal("budget ledger mismatch", a.Totals)
	}
	recordObservations(t, &a, p.Observations)
	if arm == "single" {
		a.Nodes["single"] = scoreNode(t, r, "single", scripts["single"], p.Observations)
	} else {
		if p.Synthesis == nil || len(p.Branches) != 2 {
			t.Fatal("missing role reports")
		}
		for _, branch := range p.Branches {
			recordObservations(t, &a, branch.Observations)
			seen := append(slices.Clone(p.Observations), branch.Observations...)
			a.Nodes[branch.Actor] = scoreNode(t, r, branch.Actor, scripts[branch.Actor], seen)
		}
	}
	if p.ReportStatus == "UNVERIFIABLE" {
		t.Fatal("cannot reconstruct comparison", p.Issues)
	}
	wantStatus, wantAction := "COMPLETED", c.Single
	switch {
	case reason != "":
		wantStatus, wantAction = "FAILED", ""
	case c.Scenario == "stale" || c.Scenario == "insufficient":
		wantStatus, wantAction = "INSUFFICIENT_EVIDENCE", "NO_ACTION"
	case arm == "dual" && c.Intel != c.Counter:
		wantAction = "NO_ACTION"
	}
	if a.Status != wantStatus || a.Action != wantAction {
		t.Fatal("outcome", a.Status, a.Action, wantStatus, wantAction, p.Issues)
	}
	quality := "OK"
	if c.Scenario == "insufficient" {
		quality = "INSUFFICIENT_HISTORY"
	}
	if !slices.ContainsFunc(p.Observations, func(o tools.VerifiedObservation) bool {
		return o.Tool == tools.Indicators && o.SourceID == f.scope.Bars[0].DatasetID && o.Quality == quality && o.Attempt != "" && o.Job != ""
	}) {
		t.Fatal("missing verified, isolated fixed calculation", id, quality, p.Observations)
	}
	return a
}

func checkComparisonPair(t *testing.T, s corpusSnapshot, profile string, single, dual armResult) {
	t.Helper()
	if single.Scope != dual.Scope || single.Input != dual.Input || single.Risk != dual.Risk || single.Rates != dual.Rates || single.Policy != dual.Policy || single.Model != dual.Model || single.Contract != dual.Contract || single.Format != dual.Format || single.Order == dual.Order {
		t.Fatal("pair inputs differ", s.ID, profile)
	}
	for _, tool := range []string{tools.ClosedBars, tools.Indicators, tools.Account, tools.Quote, tools.Search} {
		left, right := single.Facts[tool], dual.Facts[tool]
		if tool == tools.Quote && profile == "news" {
			if left != "" || (right != "") != (s.Expected.Error == "") {
				t.Fatal("quote access", s.ID)
			}
			continue
		}
		if tool == tools.Search && profile == "news" && s.Expected.Error != "" {
			if left != "" || right == "" {
				t.Fatal("news after stale single arm", s.ID)
			}
			continue
		}
		needed := tool == tools.ClosedBars || tool == tools.Indicators || tool == tools.Search && profile == "news" || (tool == tools.Account || tool == tools.Quote) && s.Expected.Error == ""
		if left != right || (left != "") != needed {
			t.Fatalf("%s/%s %s verified facts differ: %q %q", s.ID, profile, tool, left, right)
		}
	}
}

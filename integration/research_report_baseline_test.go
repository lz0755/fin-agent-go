//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
)

const baselineDir = "../evals/fixtures/research-baseline-v1"

type sampleWant struct {
	Status string  `json:"status"`
	Report string  `json:"report_status"`
	Action *string `json:"action"`
	Reason string  `json:"reason"`
	Claims int     `json:"numeric_claims"`
	Refs   int     `json:"references"`
	Models int     `json:"model_calls"`
	Tools  int     `json:"tool_calls"`
	Input  int64   `json:"input_tokens"`
	Output int64   `json:"output_tokens"`
	Cost   int64   `json:"accounted_cost_nusd"`
}
type frozenSample struct {
	ID       string     `json:"id"`
	File     string     `json:"model_fixture"`
	Hash     string     `json:"model_sha256"`
	Delta    int64      `json:"as_of_delta_ms"`
	Expected sampleWant `json:"expected"`
}
type baseline struct {
	Schema     string            `json:"schema_version"`
	Layer      string            `json:"layer"`
	Group      string            `json:"group"`
	Provider   string            `json:"provider"`
	Model      string            `json:"model"`
	Prompt     string            `json:"prompt_version"`
	PromptHash string            `json:"system_prompt_sha256"`
	Workflow   string            `json:"workflow"`
	Report     string            `json:"report_schema"`
	Risk       string            `json:"hard_risk_policy"`
	Files      map[string]string `json:"frozen_files"`
	Cases      []frozenSample    `json:"cases"`
}

func checkFrozenFile(t *testing.T, path, hash string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil || evidence.Hash(raw) != hash {
		t.Fatalf("freeze mismatch %s hash=%s err=%v", path, evidence.Hash(raw), err)
	}
}
func frozenBaseline(t *testing.T) baseline {
	t.Helper()
	var b baseline
	loadReplayJSON(t, filepath.Join(baselineDir, "manifest.json"), &b)
	if b.Schema != "single-agent-baseline/v1" || b.Layer != "A" || b.Risk != risk.PolicyVersion || len(b.Files) != 5 || len(b.Cases) != 5 {
		t.Fatal(b)
	}
	for file, hash := range b.Files {
		checkFrozenFile(t, filepath.Join("..", file), hash)
	}
	var ids []string
	for _, c := range b.Cases {
		checkFrozenFile(t, filepath.Join(baselineDir, c.File), c.Hash)
		ids = append(ids, c.ID)
	}
	if !slices.Equal(ids, []string{"directional", "no-action", "insufficient", "stale", "model-failure"}) {
		t.Fatal(ids)
	}
	return b
}
func fetchReport(t *testing.T, f researchFixture, id string) record.Report {
	t.Helper()
	var p record.Report
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, "research-report", id), &p, "")
	return p
}
func sampleArgs(t *testing.T, f researchFixture, c frozenSample, socket string) []string {
	t.Helper()
	scope := f.scope
	scope.RunID = "baseline-" + c.ID
	scope.AsOf += c.Delta
	return []string{"run-research", evidenceFile(t, scope), "../deploy/research-budget.json", filepath.Join(baselineDir, c.File), socket}
}
func measureSample(t *testing.T, f researchFixture, b baseline, c frozenSample, socket string) {
	t.Helper()
	args := sampleArgs(t, f, c, socket)
	want := c.Expected
	r := runArgs(t, f, args, want.Reason)
	p := fetchReport(t, f, r.ID)
	if p.Status != want.Status || p.Reason != want.Reason || p.ReportStatus != want.Report || r.Status != p.Status || p.EventCursor != r.EventCursor || p.ElapsedMS < 0 || p.Finished == nil ||
		p.Spec.FixtureHash != c.Hash || p.Spec.Model != b.Model || p.Spec.Provider != b.Provider || p.Spec.Prompt != b.Prompt || p.Spec.PromptHash != b.PromptHash || p.Spec.Workflow != b.Workflow || p.Schema != b.Report || p.Spec.Layer != b.Layer || len(p.Issues) != 0 {
		t.Fatalf("%s status=%s/%s reason=%s checks=%+v issues=%+v", c.ID, p.Status, p.ReportStatus, p.Reason, p.Checks, p.Issues)
	}
	if (want.Action == nil) != (p.Decision == nil) || want.Action != nil && p.Decision.Action != *want.Action {
		t.Fatal(p.Decision, want.Action)
	}
	if p.Checks.Claims != want.Claims || p.Checks.Supported != want.Claims || p.Checks.References != want.Refs || p.Checks.Verified != want.Refs {
		t.Fatal(p.Checks, want)
	}
	var in, out int64
	for _, call := range p.Calls {
		if len(call.Detail) != 0 {
			t.Fatal("raw tool or model output escaped")
		}
		if call.Kind == "model" {
			if call.ActualInput == nil || call.ActualOutput == nil {
				t.Fatal(call)
			}
			in += *call.ActualInput
			out += *call.ActualOutput
		}
	}
	if in != want.Input || out != want.Output || p.Totals.Tokens != in+out || p.Totals.Models != want.Models || p.Totals.Tools != want.Tools || p.Totals.Cost != want.Cost {
		t.Fatal(p.Totals, in, out, want)
	}
	switch c.ID {
	case "directional":
		if len(p.Observations) != 3 || p.Observations[2].Quality != "OK" || p.Observations[2].Attempt == "" || p.Observations[2].SourceID != f.scope.Bars[0].DatasetID {
			t.Fatal(p.Observations)
		}
	case "no-action":
		if len(p.Citations) != 1 || p.Citations[0].URL != "https://example.org/fixture/btc" || p.Citations[0].Grade != "RECONSTRUCTED" || len(p.Observations) != 2 {
			t.Fatal(p.Citations, p.Observations)
		}
	case "insufficient":
		if len(p.Observations) != 1 || len(p.Decision.Missing) == 0 {
			t.Fatal(p)
		}
	case "stale":
		if len(p.Observations) != 0 || p.Calls[1].Reason != "STALE_DATA" {
			t.Fatal(p.Observations, p.Calls)
		}
	case "model-failure":
		if len(p.Observations) != 1 || p.Observations[0].Tool != "market.get_quote" || p.Calls[2].Status != "ERROR" {
			t.Fatal(p.Observations, p.Calls)
		}
	}
	if again := fetchReport(t, f, r.ID); !reflect.DeepEqual(again, p) {
		t.Fatal("terminal report changed on reread")
	}
	noResearchOrders(t, t.Context(), f)
	sample := map[string]any{"case_id": c.ID, "run_id": r.ID, "group": b.Group, "layer": b.Layer, "model_fixture_sha256": c.Hash, "binding_sha256": r.BindingHash, "prompt_sha256": p.Spec.PromptHash, "status": p.Status, "report_status": p.ReportStatus, "action": want.Action, "reason": p.Reason, "elapsed_ms": p.ElapsedMS, "checks": p.Checks, "totals": p.Totals, "input_tokens": in, "output_tokens": out, "external_cost_usd": "0", "proposal_approval_intent_rows": 0}
	data, err := json.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("baseline_sample=%s", data)
}
func TestResearchReportBaseline(t *testing.T) {
	f := researchDemo(t)
	b := frozenBaseline(t)
	for _, c := range b.Cases {
		if c.ID != "directional" {
			t.Run(c.ID, func(t *testing.T) { measureSample(t, f, b, c, "/unused/executor.sock") })
		}
	}
}
func TestResearchReportFixedBaseline(t *testing.T) {
	f := researchDemo(t)
	b := frozenBaseline(t)
	dir := computeRuntime(t)
	executor := launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	measureSample(t, f, b, b.Cases[0], filepath.Join(dir, "executor.sock"))
	executor.stop(t, false)

	const id = "baseline-directional"
	original := fetchReport(t, f, id)
	if original.ReportStatus != "VERIFIED" || len(original.Observations) != 3 {
		t.Fatal(original.ReportStatus, original.Issues)
	}
	calculation := original.Observations[2]
	tag, err := f.archive.Pool.Exec(t.Context(), `UPDATE calculation_jobs SET cleanup_status='QUARANTINED' WHERE job_id=$1 AND run_id=$2`, calculation.Job, calculation.Attempt)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal(tag, err)
	}
	p := fetchReport(t, f, id)
	if p.Status != "COMPLETED" || p.ReportStatus != "UNVERIFIABLE" || p.Decision != nil || len(p.Observations) != 2 ||
		p.Checks.Claims != 2 || p.Checks.Supported != 1 || p.Totals != original.Totals || p.EventCursor != original.EventCursor {
		t.Fatal(p.Status, p.ReportStatus, p.Checks, p.Issues)
	}
	var attempts int
	if err := f.archive.Pool.QueryRow(t.Context(), "SELECT count(*) FROM calculation_jobs").Scan(&attempts); err != nil || attempts != 1 {
		t.Fatal(attempts, err)
	}
	t.Log("executor_stopped=true verified_before_quarantine=true attempts=1 quarantined_result_withheld=true surviving_claims=1/2")
}

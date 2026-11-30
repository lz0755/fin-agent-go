//go:build integration

package integration

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

// Run against the real private executor. Its cgroup enforcement is part of
// this acceptance test, including when the host lacks the required limits.
func TestSingleAgentFixedFacts(t *testing.T) {
	f := researchDemo(t)
	short := f.data.Dataset
	short.Bars = short.Bars[len(short.Bars)-14:]
	m, err := f.archive.SaveDataset(t.Context(), short)
	if err != nil {
		t.Fatal(err)
	}
	f.scope.Bars = append(f.scope.Bars, tools.BarBinding{Limit: 14, DatasetID: m.ID})
	dir := computeRuntime(t)
	launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	socket := filepath.Join(dir, "executor.sock")
	for _, c := range []struct {
		id                                         string
		rows                                       int
		dataset, proposed, status, action, quality string
	}{
		{"direction", 24, f.scope.Bars[0].DatasetID, "BUY", "COMPLETED", "BUY", "OK"},
		{"warmup", 14, m.ID, "NO_ACTION", "INSUFFICIENT_EVIDENCE", "NO_ACTION", "INSUFFICIENT_HISTORY"},
	} {
		t.Run(c.id, func(t *testing.T) {
			read := functionsTurn(t, functionCall(t, "bars", "market_get_closed_bars", barArgs(c.rows)), functionCall(t, "account", "account_get_snapshot", map[string]any{}))
			calc := functionsTurn(t, functionCall(t, "calc", "analysis_compute_indicators", indicatorArgs(c.dataset)))
			calc.ExpectToolReplies = []string{"bars", "account"}
			final := decisionTurn(t, researchDecision(c.proposed))
			final.ExpectToolReplies = []string{"calc"}
			r := runArgs(t, f, researchArgs(t, f, c.id, loopBudget(t), loopScript(read, calc, final), socket), "")
			if r.Status != c.status || r.Result == nil || r.Result.Action != c.action || r.Totals.Models != 3 || r.Totals.Tools != 3 || len(r.Calls) != 6 {
				t.Fatal(r.Status, r.Result, r.Totals)
			}
			var obs struct {
				Job     string               `json:"compute_job_id"`
				Attempt string               `json:"compute_run_id"`
				Result  computeclient.Result `json:"result"`
			}
			if err := json.Unmarshal(r.Calls[4].Detail, &obs); err != nil {
				t.Fatal(err)
			}
			v := obs.Result.Indicators
			if obs.Job == "" || obs.Job != obs.Result.JobID || obs.Attempt == "" || obs.Attempt != obs.Result.RunID || v.DatasetID != c.dataset || v.Window.Rows != c.rows || v.Quality != c.quality {
				t.Fatal(obs)
			}
			var state, cleanup string
			if err := f.archive.Pool.QueryRow(t.Context(), "SELECT state,cleanup_status FROM calculation_jobs WHERE job_id=$1 AND run_id=$2", obs.Job, obs.Attempt).Scan(&state, &cleanup); err != nil || state != "SUCCEEDED" || cleanup != "CLEAN" {
				t.Fatal(state, cleanup, err)
			}
			if c.rows == 24 && (v.Metrics.RSI == nil || *v.Metrics.RSI != 100 || v.Metrics.Bollinger == nil || v.Metrics.Bollinger.Middle != 59990.5) {
				t.Fatal(v.Metrics)
			}
			if c.rows == 14 && (v.Metrics.RSI != nil || !slices.Contains(r.Result.Missing, "analysis.compute_indicators/VALID_MATCHING_WINDOW")) {
				t.Fatal(r.Result, v.Metrics)
			}
			noResearchOrders(t, t.Context(), f)
			t.Logf("fixed_rows=%d quality=%s job=%s attempt=%s result=%s/%s models=3 tools=3 proposal_approval_intent_rows=0", c.rows, c.quality, obs.Job, obs.Attempt, r.Status, r.Result.Action)
		})
	}
}

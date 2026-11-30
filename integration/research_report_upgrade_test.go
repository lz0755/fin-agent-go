//go:build integration

package integration

import (
	"reflect"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestResearchReportUpgrade(t *testing.T) {
	ctx := t.Context()
	f := researchDemo(t)
	old := runArgs(t, f, researchArgs(t, f, "old-terminal", loopBudget(t), loopScript(decisionTurn(t, researchDecision("NO_ACTION"))), "/unused/socket"), "")
	if len(old.Calls) != 1 || old.Result == nil || old.Spec.Prompt != "single-research/v1" {
		t.Fatal(old.Status, old.Spec.Prompt)
	}
	pool := isolatedPool(t)
	schemaThrough(t, pool, "022_single_agent_runs.sql")
	_, err := pool.Exec(ctx, `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,finished_at,status,result)
		VALUES($1,$2,$3,$4,1,$5,$6,$7,'COMPLETED',$8)`, old.ID, old.Account, old.BindingHash, rawJSON(t, old.Spec), old.Started, old.Deadline, old.Finished, rawJSON(t, old.Result))
	if err != nil {
		t.Fatal(err)
	}
	spec := old.Spec
	spec.Scope.RunID = "old-pending"
	raw := rawJSON(t, spec)
	_, err = pool.Exec(ctx, `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,status)
		VALUES($1,$2,$3,$4,1,$5,$6,'RUNNING')`, spec.Scope.RunID, old.Account, evidence.Hash(raw), raw, old.Started, old.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	c := old.Calls[0]
	_, err = pool.Exec(ctx, `INSERT INTO research_calls(run_id,actor,kind,name,started_at,budget_day,finished_at,status,estimate_input,output_cap,actual_input,actual_output,reserved_nusd,accounted_nusd,usage_basis,detail)
		VALUES($1,$2,'model',$3,$4,$4::timestamptz AT TIME ZONE 'UTC',$5,'OK',$6,$7,$8,$9,$10,$11,'PROVIDER',$12),
		      ('old-pending',$2,'model',$3,$4,$4::timestamptz AT TIME ZONE 'UTC',NULL,'RESERVED',$6,$7,NULL,NULL,$10,$10,'RESERVED',NULL)`,
		old.ID, c.Actor, c.Name, c.Started, c.Finished, c.EstimateInput, c.OutputCap, c.ActualInput, c.ActualOutput, c.ReservedCost, c.AccountedCost, []byte(c.Detail))
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	j := research.Journal{Pool: pool, Account: old.Account}
	reader := record.Reader(j)
	events, err := reader.Events(ctx, old.ID, 0)
	if err != nil || !events.Terminal || events.Latest != 1 || len(events.Events) != 1 || events.Events[0].Kind != "snapshot" || events.Events[0].State != "COMPLETED" {
		t.Fatal(events, err)
	}
	lease, retry, err := j.Begin(ctx, old.Spec.Scope, old.Spec.Policy, old.Spec.FixtureHash)
	if err != nil || lease != nil || retry == nil || retry.BindingHash != old.BindingHash || retry.Totals != old.Totals || !reflect.DeepEqual(retry.Result, old.Result) {
		t.Fatal(retry, err)
	}
	a, accounts := f.archive, f.accounts
	a.Pool, accounts.Pool = pool, pool
	report, err := record.BuildReport(ctx, a, accounts, *retry)
	if err != nil || report.ReportStatus != "VERIFIED" || report.Decision == nil || report.Decision.Action != "NO_ACTION" || report.EventCursor != 1 {
		t.Fatal(report.ReportStatus, report.Issues, err)
	}
	orphans, err := reader.Events(ctx, "old-pending", 0)
	if err != nil || !orphans.Terminal || len(orphans.Events) != 3 {
		t.Fatal(orphans, err)
	}
	for i, want := range []struct{ kind, state string }{{"snapshot", "RUNNING"}, {"settled", "UNKNOWN"}, {"finished", "INTERRUPTED"}} {
		ev := orphans.Events[i]
		if ev.Seq != int64(i+1) || ev.Kind != want.kind || ev.State != want.state {
			t.Fatal(i, ev)
		}
	}
	recovered, err := j.Read(ctx, "old-pending")
	if err != nil || recovered.Totals.Cost != c.ReservedCost || recovered.Totals.Unreported != 1 || len(recovered.Calls) != 1 || recovered.EventCursor != 3 {
		t.Fatal(recovered.Totals, recovered.EventCursor, err)
	}
	t.Log("migrated_from=022 migrations_applied_twice=true historical_terminal_events=1 unchanged_result_and_cost=true duplicate_dispatches=0 old_pending_events=snapshot,settled,finished")
}

func TestResearchReportEventRollback(t *testing.T) {
	ctx := t.Context()
	f := researchDemo(t)
	const id = "event-rollback"
	l := researchLease(t, f, id, loopBudget(t))
	j := research.Journal{Pool: f.archive.Pool, Account: f.accounts.AccountID}
	tx, err := j.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "UPDATE research_runs SET cancel_requested=true WHERE run_id=$1", id); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := j.Read(ctx, id)
	if err != nil || r.EventCursor != 1 || r.CancelRequested {
		t.Fatal(r.EventCursor, r.CancelRequested, err)
	}
	for range 2 {
		r, err = j.Cancel(ctx, id)
		if err != nil || r.EventCursor != 2 || !r.CancelRequested || r.Status != "RUNNING" {
			t.Fatal(r.EventCursor, r.CancelRequested, r.Status, err)
		}
	}
	l.Close()
	p, err := record.Reader(j).Events(ctx, id, 1)
	if err != nil || len(p.Events) != 2 || p.Events[0].Kind != "cancel_requested" || p.Events[1].Seq != 3 || p.Events[1].Kind != "finished" {
		t.Fatal(p, err)
	}
	t.Log("rolled_back_events=0 repeated_cancel_events=1 terminal_seq=3")
}

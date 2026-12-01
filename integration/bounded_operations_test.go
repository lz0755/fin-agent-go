//go:build integration && operating_drill

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

const operatingProtocolSHA = "13afdf9d32dd2067cdd3b443905961769a87ff18acd3733aefedcb418be8ed67"

type operatingPlan struct {
	Window   int `json:"window_seconds"`
	Actions  int `json:"action_deadline_seconds"`
	Interval int `json:"sample_interval_ms"`
	Gap      int `json:"max_sample_gap_ms"`
	CloseLag int `json:"max_close_lag_ms"`
	Research struct {
		Runs         []string `json:"runs"`
		Models       int      `json:"model_calls_per_run"`
		Tools        int      `json:"tool_calls_per_run"`
		Tokens       int64    `json:"tokens_per_run"`
		Output       int64    `json:"output_tokens_per_call"`
		Deadline     int      `json:"deadline_ms"`
		Cost         int64    `json:"total_cost_limit_nusd"`
		ExternalCost int64    `json:"external_cost_limit_nusd"`
		Provider     string   `json:"provider"`
		Prices       string   `json:"price_version"`
	} `json:"research"`
	Order struct {
		Submits   int    `json:"max_submits"`
		Cancels   int    `json:"max_cancels"`
		Symbol    string `json:"symbol"`
		Side      string `json:"side"`
		Type      string `json:"order_type"`
		TIF       string `json:"time_in_force"`
		Price     string `json:"limit_price"`
		Quantity  string `json:"quantity"`
		Notional  string `json:"max_notional_usdt"`
		Hold      string `json:"initial_hold_usdt"`
		Fill      string `json:"partial_fill_quantity"`
		FillPrice string `json:"fill_price"`
		Fee       string `json:"fill_fee_usdt"`
		Remaining string `json:"remaining_hold_usdt"`
	} `json:"order"`
	Compute struct {
		Max   int    `json:"max_jobs"`
		Image string `json:"image"`
	} `json:"compute"`
}

type operatingWindow struct {
	plan  operatingPlan
	start time.Time
	f     approvalDemo
}

func (w operatingWindow) log(t *testing.T, kind string, data any) {
	t.Helper()
	now := time.Now()
	raw, err := json.Marshal(map[string]any{"event": kind, "at": now.UTC(), "elapsed_ms": now.Sub(w.start).Milliseconds(), "data": data})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("bounded_event=%s", raw)
}

type operatingSample struct {
	Runs      int    `json:"research_runs"`
	Models    int    `json:"model_calls"`
	Tools     int    `json:"tool_calls"`
	Cost      int64  `json:"accounted_nusd"`
	Proposals int    `json:"proposals"`
	Approvals int    `json:"approvals"`
	Intents   int    `json:"intents"`
	Claims    int    `json:"dispatch_claims"`
	Unknown   int    `json:"unresolved_orders"`
	Held      string `json:"held_usdt"`
	Receipts  int    `json:"submit_receipts"`
	Cancels   int    `json:"cancel_receipts"`
	Orders    int    `json:"external_orders"`
	Fills     int64  `json:"venue_fills"`
	Jobs      int    `json:"jobs"`
	Unclean   int    `json:"unclean_jobs"`
}

func (w operatingWindow) read(ctx context.Context) (s operatingSample, err error) {
	// The dedicated application and exchange stores need separate reads. Only
	// monotonic upper bounds are compared between them during live sampling.
	ctx, done := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer done()
	err = w.f.archive.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM research_runs),
	   count(*) FILTER (WHERE kind='model'), count(*) FILTER (WHERE kind='tool'),coalesce(sum(accounted_nusd),0),
	   (SELECT count(*) FROM proposal_heads),(SELECT count(*) FROM approvals),(SELECT count(*) FROM order_intents),
	   (SELECT count(*) FROM replay_dispatch_events WHERE to_state='DISPATCHING'),
	   (SELECT count(*) FROM order_intents WHERE state='SUBMISSION_UNKNOWN'),
	   (SELECT trim_scale(coalesce(sum(amount),0))::text FROM reservations WHERE asset='USDT'),
	   (SELECT count(*) FROM calculation_jobs),(SELECT count(*) FROM calculation_jobs WHERE cleanup_status <> 'CLEAN')
	   FROM research_calls`).Scan(&s.Runs, &s.Models, &s.Tools, &s.Cost, &s.Proposals, &s.Approvals, &s.Intents, &s.Claims, &s.Unknown, &s.Held, &s.Jobs, &s.Unclean)
	if err != nil {
		return s, err
	}
	counts, err := w.f.book.Counts(ctx)
	if err != nil {
		return s, err
	}
	s.Receipts, s.Cancels, s.Orders, s.Fills = counts.SubmitReceipts, counts.CancelReceipts, counts.ExternalOrders, counts.Fills
	p := w.plan
	if s.Runs > len(p.Research.Runs) || s.Models > len(p.Research.Runs)*p.Research.Models || s.Tools > len(p.Research.Runs)*p.Research.Tools ||
		s.Cost > p.Research.Cost || s.Jobs > p.Compute.Max || s.Proposals > 1 || s.Approvals > 1 || s.Intents > 1 ||
		s.Claims > p.Order.Submits || s.Receipts > p.Order.Submits || s.Orders > p.Order.Submits || s.Cancels > p.Order.Cancels || s.Fills > 1 {
		return s, fmt.Errorf("operating limit exceeded: %+v", s)
	}
	return s, nil
}

func (w operatingWindow) monitor(ctx context.Context, t *testing.T) error {
	last := w.start
	end := w.start.Add(time.Duration(w.plan.Window) * time.Second)
	interval := time.Duration(w.plan.Interval) * time.Millisecond
	for next := w.start.Add(interval); ; next = next.Add(interval) {
		if err := waitPerformanceTime(ctx, next); err != nil {
			return err
		}
		s, err := w.read(ctx)
		if err != nil {
			return err
		}
		now := time.Now()
		if now.Sub(last) > time.Duration(w.plan.Gap)*time.Millisecond {
			return errors.New("observation gap exceeded")
		}
		w.log(t, "sample", s)
		last = now
		if !next.Before(end) {
			if now.Sub(end) > time.Duration(w.plan.CloseLag)*time.Millisecond {
				return errors.New("late closing observation")
			}
			return nil
		}
	}
}

func (w operatingWindow) research(t *testing.T, ctx context.Context) {
	t.Helper()
	f, p := w.f.researchFixture, w.plan.Research
	f.scope.Tools = []string{tools.Quote, tools.Search, tools.Account}
	b := loopBudget(t)
	b.RunModels, b.RunTools, b.RunTokens, b.OutputCap, b.DeadlineMS, b.DailyCost, b.MonthlyCost = p.Models, p.Tools, p.Tokens, p.Output, p.Deadline, p.Cost, p.Cost
	scope := f.scope
	scope.RunID = p.Runs[0]
	var first research.Run
	cliJSON(t, recoveryCommand(ctx, f.dsn, f.cfg, "run-research", evidenceFile(t, scope), evidenceFile(t, b), "../evals/fixtures/single-agent-no-action.json", "/unused-bounded-compute"), &first, "")
	if first.ID != scope.RunID || first.Status != "COMPLETED" || first.Result == nil || first.Result.Action != "NO_ACTION" {
		t.Fatal(first.Status, first.Reason)
	}
	fast := roleTerminal(t, "NO_ACTION")
	slow := fast
	slow.DelayMS = 15000
	args := dualArgs(t, f, p.Runs[1], b, roleFixture([]research.ModelTurn{fast}, []research.ModelTurn{slow}), "/unused-bounded-compute")
	cmd := recoveryCommand(ctx, f.dsn, f.cfg, args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	waitDual(t, f, p.Runs[1], func(r research.Run) bool {
		if len(r.Branches) != 2 || r.Branches[0].Status != "COMPLETED" {
			return false
		}
		for _, c := range r.Calls {
			if c.Actor == record.Counter && c.Kind == "model" && c.Status == "RESERVED" {
				return true
			}
		}
		return false
	})
	var requested research.Run
	cliJSON(t, recoveryCommand(ctx, f.dsn, f.cfg, "cancel-research", p.Runs[1]), &requested, "")
	if !requested.CancelRequested || cmd.Wait() == nil {
		t.Fatal("research cancellation not observed")
	}
	second := readResearch(t, f, p.Runs[1])
	if second.Status != "CANCELLED" || second.Result != nil || second.Totals.Unreported != 1 {
		t.Fatal(second.Status, second.Totals)
	}
	for _, r := range []research.Run{first, second} {
		if r.Account != f.accounts.AccountID || r.Spec.Provider != p.Provider || r.Spec.Prices.Version != p.Prices || !r.Spec.Prices.Synthetic ||
			r.Totals.Models > p.Models || r.Totals.Tools > p.Tools || r.Totals.Tokens > p.Tokens || p.ExternalCost != 0 {
			t.Fatal("research scope or budget mismatch", r.ID, r.Totals)
		}
		w.log(t, "research", map[string]any{"run_id": r.ID, "status": r.Status, "reason": r.Reason, "account": r.Account, "binding": r.BindingHash, "totals": r.Totals, "paid_nusd": 0, "provider": r.Spec.Provider, "price_version": r.Spec.Prices.Version})
	}
	if first.Totals.Cost+second.Totals.Cost > p.Cost {
		t.Fatal("window cost exceeded")
	}
	noResearchOrders(t, ctx, f)
}

func TestBoundedOperationsWindow(t *testing.T) {
	raw, err := os.ReadFile("../evals/fixtures/bounded-operations-v1.json")
	var plan operatingPlan
	if err != nil || evidence.Hash(raw) != operatingProtocolSHA || json.Unmarshal(raw, &plan) != nil {
		t.Fatal("unrecognized frozen protocol", err)
	}
	f := newApprovalDemo(t)
	client, stopConsole := f.console(t)
	defer stopConsole()
	w := operatingWindow{plan, time.Now(), f}
	w.log(t, "opened", map[string]any{"protocol_sha256": evidence.Hash(raw), "account": f.binding.AccountID, "epoch": f.binding.Epoch, "started_at": w.start.UTC()})
	ctx, stop := context.WithCancelCause(t.Context())
	ops, stopOps := context.WithDeadline(ctx, w.start.Add(time.Duration(plan.Actions)*time.Second))
	defer stopOps()
	first, err := w.read(ctx)
	if err != nil || first != (operatingSample{Held: "0"}) {
		t.Fatal("opening state", first, err)
	}
	w.log(t, "sample", first)
	monitor := make(chan struct{})
	go func() {
		defer close(monitor)
		if err := w.monitor(ctx, t); err != nil && ctx.Err() == nil {
			w.log(t, "monitor_stopped", map[string]any{"reason": err.Error()})
			stop(err)
		}
	}()
	defer func() { stop(context.Canceled); <-monitor }()
	defer func() {
		if t.Failed() {
			w.log(t, "stopped", map[string]any{"complete_window": false})
		}
	}()
	w.research(t, ops)
	reader := w.trade(t, ops, stop, client)
	w.compute(t, ops)
	if err := ops.Err(); err != nil {
		t.Fatal("action deadline or stop condition", context.Cause(ops))
	}
	stopOps()
	w.log(t, "actions_closed", map[string]any{"new_authority": false})
	<-monitor
	if err := context.Cause(ctx); err != nil {
		t.Fatal(err)
	}
	final, err := w.read(ctx)
	if err != nil || final.Runs != 2 || final.Models != 4 || final.Tools != 4 || final.Cost <= 0 || final.Proposals != 1 || final.Approvals != 1 ||
		final.Claims != 1 || final.Intents != 1 || final.Unknown != 0 || final.Held != "0" || final.Receipts != 1 || final.Orders != 1 || final.Cancels != 1 ||
		final.Fills != 1 || final.Jobs != 3 || final.Unclean != 0 {
		t.Fatal("closing state", final, err)
	}
	stream := w.stream(t)
	if stream == nil || stream.State != "CONNECTED" || stream.Quarantined != 0 {
		t.Fatal("closing reader", stream)
	}
	w.log(t, "closing_stream", stream)
	if time.Since(w.start) > time.Duration(plan.Window)*time.Second+time.Duration(plan.CloseLag)*time.Millisecond {
		t.Fatal("closing read exceeded its deadline")
	}
	w.log(t, "closed", final)
	if err := reader.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := reader.Wait(); err != nil {
		t.Fatal(err)
	}
	if st := w.stream(t); st == nil || st.State != "STOPPED" {
		t.Fatal("reader failed to stop cleanly", st)
	}
	stopConsole()
	w.log(t, "services_stopped", map[string]any{"reader_exit": reader.ProcessState.ExitCode(), "stream": w.stream(t), "operator_stopped": true})
}

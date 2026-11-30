package research

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
)

var (
	errActorModels = errors.New("BUDGET_AGENT_MODEL_CALLS")
	errActorTools  = errors.New("BUDGET_AGENT_TOOL_CALLS")
	errRunModels   = errors.New("BUDGET_RUN_MODEL_CALLS")
	errRunTools    = errors.New("BUDGET_RUN_TOOL_CALLS")
	errTokens      = errors.New("BUDGET_TOKENS")
	errDaily       = errors.New("BUDGET_DAILY_COST")
	errMonthly     = errors.New("BUDGET_MONTHLY_COST")
)

type Reservation struct {
	ID   int64
	Kind string
}
type counters struct {
	all, actor int
	tokens     int64
}

func (l *Lease) counters(ctx context.Context, tx pgx.Tx, actor, kind string) (c counters, err error) {
	err = tx.QueryRow(ctx, `SELECT count(*) FILTER(WHERE kind=$2),count(*) FILTER(WHERE kind=$2 AND actor=$3),
      COALESCE(sum(COALESCE(actual_input+actual_output,estimate_input+output_cap)),0)
      FROM research_calls WHERE run_id=$1`, l.spec.Scope.RunID, kind, actor).Scan(&c.all, &c.actor, &c.tokens)
	return
}
func (l *Lease) periodBudget(ctx context.Context, tx pgx.Tx, day string, additional int64) error {
	var daily, monthly int64
	err := tx.QueryRow(ctx, `SELECT COALESCE(sum(accounted_nusd) FILTER(WHERE budget_day=$1::text::date),0),COALESCE(sum(accounted_nusd),0)
       FROM research_calls WHERE budget_day>=date_trunc('month',$1::text::date::timestamp)::date
       AND budget_day<(date_trunc('month',$1::text::date::timestamp)+interval '1 month')::date`, day).Scan(&daily, &monthly)
	if err != nil {
		return err
	}
	if additional > l.spec.Policy.DailyCost-daily {
		return errDaily
	}
	if additional > l.spec.Policy.MonthlyCost-monthly {
		return errMonthly
	}
	return nil
}

// Actor is a server-assigned branch identity. All actors charge the same run
// and all active runs share the deployment's UTC day and month ledger.
func (l *Lease) ReserveModel(ctx context.Context, actor string, input int64) (Reservation, error) {
	if input < 1 || input > 1<<30 {
		return Reservation{}, evidence.ErrInvalid
	}
	return l.reserve(ctx, actor, "model", singleModel, input, l.spec.Policy.OutputCap)
}
func (l *Lease) ReserveTool(ctx context.Context, actor, name string) (Reservation, error) {
	if !slices.Contains(l.spec.Scope.Tools, name) {
		return Reservation{}, errors.New("TOOL_NOT_ALLOWED")
	}
	return l.reserve(ctx, actor, "tool", name, 0, 0)
}
func (l *Lease) reserve(ctx context.Context, actor, kind, name string, input, output int64) (Reservation, error) {
	if !config.ValidIdentifier(actor) {
		return Reservation{}, evidence.ErrInvalid
	}
	p, rates := l.spec.Policy, l.spec.Prices
	cost := rates.LocalTool
	basis := "LOCAL_TOOL"
	if kind == "model" {
		cost = input*rates.Input + output*rates.Output
		basis = "RESERVED"
	}
	var id int64
	err := pgx.BeginFunc(ctx, l.journal.Pool, func(tx pgx.Tx) error {
		if err := record.LockLedger(ctx, tx); err != nil {
			return err
		}
		if err := l.condition(ctx, tx); err != nil {
			return err
		}
		c, err := l.counters(ctx, tx, actor, kind)
		if err != nil {
			return err
		}
		switch {
		case kind == "model" && c.all >= p.RunModels:
			return errRunModels
		case kind == "model" && c.actor >= p.AgentModels:
			return errActorModels
		case kind == "tool" && c.all >= p.RunTools:
			return errRunTools
		case kind == "tool" && c.actor >= p.AgentTools && !(l.spec.Workflow == record.DualWorkflow && actor == record.Shared):
			return errActorTools
		case c.tokens+input+output > p.RunTokens:
			return errTokens
		}
		var started time.Time
		if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
			return err
		}
		day := started.UTC().Format(time.DateOnly)
		if err = l.periodBudget(ctx, tx, day, cost); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `INSERT INTO research_calls(run_id,actor,name,kind,budget_day,estimate_input,output_cap,reserved_nusd,accounted_nusd,usage_basis,started_at)
          VALUES($1,$2,$3,$4,$5::text::date,$6,$7,$8,$8,$9,$10) RETURNING id`, l.spec.Scope.RunID, actor, name, kind, day, input, output, cost, basis, started).Scan(&id)
	})
	return Reservation{id, kind}, err
}

// Settlement commits the reported usage even when it exceeds the reservation
// or the caller was cancelled. Overruns stop subsequent research calls.
func (l *Lease) settle(ctx context.Context, r Reservation, u *Usage, reason string, detail any) error {
	encoded, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalTimeout)
	defer cancel()
	var exhausted error
	err = pgx.BeginFunc(ctx, l.journal.Pool, func(tx pgx.Tx) error {
		if err := record.LockLedger(ctx, tx); err != nil {
			return err
		}
		var input, output, cost *int64
		basis := "LOCAL_TOOL"
		if r.Kind == "model" {
			basis = "ESTIMATED"
			if u.valid() {
				input, output = &u.Input, &u.Output
				amount := u.Input*l.spec.Prices.Input + u.Output*l.spec.Prices.Output
				cost = &amount
				basis = "PROVIDER"
			}
		}
		state := "OK"
		if reason != "" {
			state = "ERROR"
		}
		var day string
		err := tx.QueryRow(ctx, `UPDATE research_calls SET status=$3,reason=$4,finished_at=clock_timestamp(),actual_input=$5,actual_output=$6,
           accounted_nusd=COALESCE($7,reserved_nusd),usage_basis=$8,detail=$9
           WHERE id=$1 AND run_id=$2 AND status='RESERVED' RETURNING to_char(budget_day,'YYYY-MM-DD')`,
			r.ID, l.spec.Scope.RunID, state, reason, input, output, cost, basis, encoded).Scan(&day)
		if err != nil {
			return err
		}
		c, err := l.counters(ctx, tx, "", r.Kind)
		if err != nil {
			return err
		}
		if c.tokens > l.spec.Policy.RunTokens {
			exhausted = errTokens
		}
		if err := l.periodBudget(ctx, tx, day, 0); err != nil {
			if !errors.Is(err, errDaily) && !errors.Is(err, errMonthly) {
				return err
			}
			if exhausted == nil {
				exhausted = err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return exhausted
}

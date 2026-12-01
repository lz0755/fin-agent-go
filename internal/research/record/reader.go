package record

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type Reader struct {
	Pool    *pgxpool.Pool
	Account string
}

var ErrNotFound = errors.New("RESEARCH_NOT_FOUND")

func LockLedger(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(781350106,503)")
	return err
}
func MarkAbandoned(ctx context.Context, tx pgx.Tx, slot int) error {
	var id string
	err := tx.QueryRow(ctx, `SELECT run_id FROM research_runs WHERE slot=$1 AND status='RUNNING' FOR UPDATE`, slot).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = ClosePending(ctx, tx, id); err != nil {
		return err
	}
	if err = CloseBranches(ctx, tx, id, "INTERRUPTED", "RESEARCH_INTERRUPTED"); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE research_runs SET status='INTERRUPTED',reason='RESEARCH_INTERRUPTED',finished_at=clock_timestamp() WHERE run_id=$1", id)
	return err
}
func ClosePending(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `UPDATE research_calls SET status='UNKNOWN',finished_at=clock_timestamp(),reason='CALL_OUTCOME_UNKNOWN',
        usage_basis=CASE WHEN kind='model' THEN 'ESTIMATED' ELSE 'LOCAL_TOOL' END
        WHERE run_id=$1 AND status='RESERVED'`, id)
	return err
}

// Read reconciles a RUNNING row if PostgreSQL has released its worker's
// session lock. A status read after process death can thus close the pending
// accounting without loading a model fixture or replaying a call.
func (j Reader) Read(ctx context.Context, id string) (Run, error) {
	if !config.ValidIdentifier(id) || !config.ValidIdentifier(j.Account) {
		return Run{}, evidence.ErrInvalid
	}
	if err := j.reconcile(ctx, id); err != nil {
		return Run{}, err
	}
	return j.readRecorded(ctx, id)
}

// Avoid taking the shared ledger lock on ordinary status or event polls.
// Recheck under both locks before recovering an apparently abandoned slot.
func (j Reader) reconcile(ctx context.Context, id string) error {
	var unowned bool
	err := j.Pool.QueryRow(ctx, `SELECT EXISTS(
        SELECT 1 FROM research_runs r WHERE run_id=$1 AND account_id=$2 AND status='RUNNING'
        AND NOT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted AND
            database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND classid=781350106::oid AND objid=(500+r.slot)::oid AND objsubid=2))`, id, j.Account).Scan(&unowned)
	if err != nil || !unowned {
		return err
	}
	return pgx.BeginFunc(ctx, j.Pool, func(tx pgx.Tx) error {
		if err := LockLedger(ctx, tx); err != nil {
			return err
		}
		var slot int
		err := tx.QueryRow(ctx, "SELECT slot FROM research_runs WHERE run_id=$1 AND account_id=$2 AND status='RUNNING'", id, j.Account).Scan(&slot)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var owned bool
		if err = tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(781350106,$1)", 500+slot).Scan(&owned); err != nil || !owned {
			return err
		}
		return MarkAbandoned(ctx, tx, slot)
	})
}

func (j Reader) readRecorded(ctx context.Context, id string) (Run, error) {
	var r Run
	err := pgx.BeginTxFunc(ctx, j.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var spec, result []byte
		err := tx.QueryRow(ctx, `SELECT run_id,account_id,binding_hash,spec,status,reason,started_at,deadline_at,finished_at,cancel_requested,result,
        (SELECT COALESCE(max(seq),0) FROM research_events WHERE run_id=$1)
           FROM research_runs WHERE run_id=$1 AND account_id=$2`, id, j.Account).Scan(&r.ID, &r.Account, &r.BindingHash, &spec, &r.Status, &r.Reason, &r.Started, &r.Deadline, &r.Finished, &r.CancelRequested, &result, &r.EventCursor)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if err := jsonv2.Unmarshal(spec, &r.Spec, jsonv2.RejectUnknownMembers(true)); err != nil {
			r.RecordIssue = "RESEARCH_BINDING_MISMATCH"
		}
		if result != nil {
			if err := jsonv2.Unmarshal(result, &r.Result, jsonv2.RejectUnknownMembers(true)); err != nil {
				r.Result = nil
				if r.RecordIssue == "" {
					r.RecordIssue = ErrInvalidDecision.Error()
				}
			}
		}
		if r.Spec.Workflow == DualWorkflow {
			r.Branches, err = readBranches(ctx, tx, id)
			if err != nil {
				return err
			}
		}
		rows, err := tx.Query(ctx, `SELECT id,actor,kind,name,status,reason,started_at,finished_at,to_char(budget_day,'YYYY-MM-DD'),
            estimate_input,output_cap,actual_input,actual_output,reserved_nusd,accounted_nusd,usage_basis,detail
            FROM research_calls WHERE run_id=$1 ORDER BY id`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		r.Calls = []CallRecord{}
		for rows.Next() {
			var c CallRecord
			if err = rows.Scan(&c.ID, &c.Actor, &c.Kind, &c.Name, &c.Status, &c.Reason, &c.Started, &c.Finished, &c.Day, &c.EstimateInput, &c.OutputCap, &c.ActualInput, &c.ActualOutput, &c.ReservedCost, &c.AccountedCost, &c.UsageBasis, &c.Detail); err != nil {
				return err
			}
			r.Calls = append(r.Calls, c)
			r.Totals.Cost += c.AccountedCost
			if c.Kind == "tool" {
				r.Totals.Tools++
				continue
			}
			r.Totals.Models++
			if c.ActualInput != nil {
				r.Totals.Tokens += *c.ActualInput + *c.ActualOutput
			} else {
				r.Totals.Unreported++
				r.Totals.Tokens += c.EstimateInput + c.OutputCap
			}
		}
		return rows.Err()
	})
	return r, err
}

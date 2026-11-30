package research

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

type Journal struct {
	Pool    *pgxpool.Pool
	Account string
}
type Lease struct {
	journal  Journal
	spec     Spec
	owner    *pgx.Conn
	deadline time.Time
	ownerPID uint32
}

var (
	errActive     = errors.New("RESEARCH_ALREADY_ACTIVE")
	errBusy       = errors.New("RESEARCH_CONCURRENCY_LIMIT")
	errCancelled  = errors.New("RESEARCH_CANCELLED")
	errDeadline   = errors.New("RESEARCH_TIMED_OUT")
	errLost       = errors.New("RESEARCH_INTERRUPTED")
	errMissingRun = errors.New("RESEARCH_NOT_FOUND")
)

// Slot locks live on dedicated PostgreSQL connections. The separate, short
// transaction lock serializes admissions and reservations across both workers.
func ledgerLock(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(781350106,503)")
	return err
}
func (l *Lease) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Closing a hijacked connection also releases all session-owned slot locks.
	_ = l.owner.Close(ctx)
}
func markAbandoned(ctx context.Context, tx pgx.Tx, slot int) error {
	var id string
	err := tx.QueryRow(ctx, `UPDATE research_runs SET status='INTERRUPTED',reason='RESEARCH_INTERRUPTED',finished_at=clock_timestamp()
        WHERE slot=$1 AND status='RUNNING' RETURNING run_id`, slot).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return closePending(ctx, tx, id)
}
func closePending(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `UPDATE research_calls SET status='UNKNOWN',finished_at=clock_timestamp(),reason='CALL_OUTCOME_UNKNOWN',
        usage_basis=CASE WHEN kind='model' THEN 'ESTIMATED' ELSE 'LOCAL_TOOL' END
        WHERE run_id=$1 AND status='RESERVED'`, id)
	return err
}

// Begin returns either an owned run or the exact previously recorded outcome.
// An abandoned reservation is kept at its estimate and is never dispatched again.
func (j Journal) Begin(ctx context.Context, scope tools.Scope, policy Policy, fixtureHash string) (*Lease, *Run, error) {
	if !config.ValidIdentifier(j.Account) || !evidence.DigestPattern.MatchString(fixtureHash) {
		return nil, nil, evidence.ErrInvalid
	}
	raw, err := json.Marshal(scope)
	if err != nil {
		return nil, nil, err
	}
	// Reuse the same validation and take an immutable copy of all slices.
	scope, err = tools.ReadScope(bytes.NewReader(raw))
	if err != nil {
		return nil, nil, err
	}
	spec, err := newSpec(scope, policy, fixtureHash)
	if err != nil {
		return nil, nil, err
	}
	raw, err = json.Marshal(spec)
	if err != nil {
		return nil, nil, err
	}
	hash := evidence.Hash(raw)
	// Bound lock and pool waits as well as model and tool execution.
	ctx, stop := context.WithTimeout(ctx, time.Duration(policy.DeadlineMS)*time.Millisecond)
	defer stop()
	pooled, err := j.Pool.Acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	owner := pooled.Hijack()
	l := &Lease{journal: j, spec: spec, owner: owner, ownerPID: owner.PgConn().PID()}
	existing := false
	err = pgx.BeginFunc(ctx, l.owner, func(tx pgx.Tx) error {
		if err := ledgerLock(ctx, tx); err != nil {
			return err
		}
		var account, previous, status string
		var slot int
		err := tx.QueryRow(ctx, "SELECT account_id,binding_hash,status,slot FROM research_runs WHERE run_id=$1", scope.RunID).Scan(&account, &previous, &status, &slot)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		existing = err == nil
		if existing {
			if account != j.Account || previous != hash {
				return errors.New("RESEARCH_BINDING_MISMATCH")
			}
			if status != "RUNNING" {
				return nil
			}
		}
		candidates := []int{1, 2}
		if existing {
			candidates = []int{slot}
		}
		for _, candidate := range candidates {
			var owned bool
			if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_lock(781350106,$1)", 500+candidate).Scan(&owned); err != nil {
				return err
			}
			if !owned {
				continue
			}
			if err := markAbandoned(ctx, tx, candidate); err != nil {
				return err
			}
			if existing {
				return nil
			}
			return tx.QueryRow(ctx, `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,status)
                VALUES($1,$2,$3,$4,$5,transaction_timestamp(),transaction_timestamp()+$6::bigint*interval '1 millisecond','RUNNING')
                RETURNING deadline_at`, scope.RunID, j.Account, hash, raw, candidate, policy.DeadlineMS).Scan(&l.deadline)
		}
		if existing {
			return errActive
		}
		return errBusy
	})
	if err != nil || existing {
		l.Close()
		if err != nil {
			return nil, nil, err
		}
		r, err := j.Read(ctx, scope.RunID)
		return nil, &r, err
	}
	return l, nil, nil
}

// Read reconciles a RUNNING row if PostgreSQL has released its worker's
// session lock. A status read after process death can thus close the pending
// accounting without loading a model fixture or replaying a call.
func (j Journal) Read(ctx context.Context, id string) (Run, error) {
	if !config.ValidIdentifier(id) || !config.ValidIdentifier(j.Account) {
		return Run{}, evidence.ErrInvalid
	}
	r, err := j.readRecorded(ctx, id)
	if err != nil || r.Status != "RUNNING" {
		return r, err
	}
	var refresh bool
	err = pgx.BeginFunc(ctx, j.Pool, func(tx pgx.Tx) error {
		if err := ledgerLock(ctx, tx); err != nil {
			return err
		}
		var slot int
		err := tx.QueryRow(ctx, "SELECT slot FROM research_runs WHERE run_id=$1 AND account_id=$2 AND status='RUNNING'", id, j.Account).Scan(&slot)
		if errors.Is(err, pgx.ErrNoRows) {
			refresh = true
			return nil
		}
		if err != nil {
			return err
		}
		if err = tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(781350106,$1)", 500+slot).Scan(&refresh); err != nil || !refresh {
			return err
		}
		return markAbandoned(ctx, tx, slot)
	})
	if err != nil {
		return Run{}, err
	}
	if refresh {
		return j.readRecorded(ctx, id)
	}
	return r, nil
}

func (j Journal) readRecorded(ctx context.Context, id string) (Run, error) {
	var r Run
	err := pgx.BeginTxFunc(ctx, j.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var spec, result []byte
		err := tx.QueryRow(ctx, `SELECT run_id,account_id,binding_hash,spec,status,reason,started_at,deadline_at,finished_at,cancel_requested,result
           FROM research_runs WHERE run_id=$1 AND account_id=$2`, id, j.Account).Scan(&r.ID, &r.Account, &r.BindingHash, &spec, &r.Status, &r.Reason, &r.Started, &r.Deadline, &r.Finished, &r.CancelRequested, &result)
		if errors.Is(err, pgx.ErrNoRows) {
			return errMissingRun
		}
		if err != nil {
			return err
		}
		if err = json.Unmarshal(spec, &r.Spec); err != nil {
			return err
		}
		if result != nil {
			if err = json.Unmarshal(result, &r.Result); err != nil {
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
func (j Journal) Cancel(ctx context.Context, id string) (Run, error) {
	if !config.ValidIdentifier(id) {
		return Run{}, evidence.ErrInvalid
	}
	err := pgx.BeginFunc(ctx, j.Pool, func(tx pgx.Tx) error {
		if err := ledgerLock(ctx, tx); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE research_runs SET cancel_requested=true WHERE run_id=$1 AND account_id=$2 AND status='RUNNING'`, id, j.Account)
		return err
	})
	if err != nil {
		return Run{}, err
	}
	return j.Read(ctx, id)
}
func runCondition(status string, cancelled, expired bool) error {
	switch {
	case status != "RUNNING":
		return errLost
	case cancelled:
		return errCancelled
	case expired:
		return errDeadline
	}
	return nil
}

// A surviving worker may lose its dedicated PostgreSQL session during a
// server restart. Check the owning backend as well as the persisted status
// before permitting another dispatch or marking the run successful.
const leaseStateSQL = `SELECT status,cancel_requested,clock_timestamp()>=deadline_at,
	EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted AND pid=$2
		AND classid=781350106::oid AND objid=(500+r.slot)::oid AND objsubid=2)
	FROM research_runs r WHERE run_id=$1`

func (l *Lease) condition(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) error {
	var status string
	var cancelled, expired, owned bool
	err := db.QueryRow(ctx, leaseStateSQL, l.spec.Scope.RunID, l.ownerPID).Scan(&status, &cancelled, &expired, &owned)
	if err != nil {
		return err
	}
	if !owned {
		return errLost
	}
	return runCondition(status, cancelled, expired)
}

func (l *Lease) finish(ctx context.Context, status, reason string, out *Outcome) error {
	return pgx.BeginFunc(ctx, l.journal.Pool, func(tx pgx.Tx) error {
		if err := ledgerLock(ctx, tx); err != nil {
			return err
		}
		var actual string
		var cancelled, expired, owned bool
		if err := tx.QueryRow(ctx, leaseStateSQL+" FOR UPDATE OF r", l.spec.Scope.RunID, l.ownerPID).Scan(&actual, &cancelled, &expired, &owned); err != nil {
			return err
		}
		if actual != "RUNNING" {
			return errLost
		}
		if !owned {
			status, reason, out = "INTERRUPTED", errLost.Error(), nil
		} else if cancelled {
			status, reason, out = "CANCELLED", errCancelled.Error(), nil
		} else if expired {
			status, reason, out = "TIMED_OUT", errDeadline.Error(), nil
		}
		if err := closePending(ctx, tx, l.spec.Scope.RunID); err != nil {
			return err
		}
		var result []byte
		if out != nil {
			var err error
			result, err = json.Marshal(out)
			if err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, "UPDATE research_runs SET status=$2,reason=$3,finished_at=clock_timestamp(),result=$4 WHERE run_id=$1", l.spec.Scope.RunID, status, reason, result)
		return err
	})
}

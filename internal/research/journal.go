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
	"github.com/lz0755/fin-agent-go/internal/research/record"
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
	errActive    = errors.New("RESEARCH_ALREADY_ACTIVE")
	errBusy      = errors.New("RESEARCH_CONCURRENCY_LIMIT")
	errCancelled = errors.New("RESEARCH_CANCELLED")
	errDeadline  = errors.New("RESEARCH_TIMED_OUT")
	errLost      = errors.New("RESEARCH_INTERRUPTED")
)

// Slot locks live on dedicated PostgreSQL connections. The separate, short
// transaction lock serializes admissions and reservations across both workers.
func (l *Lease) Close() {
	if l.owner.IsClosed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// A TCP close can return before PostgreSQL processes Terminate. On an
	// orderly shutdown, acknowledge release on this dedicated session first.
	// Session loss still releases its locks server-side after process death.
	_, _ = l.owner.Exec(ctx, "SELECT pg_advisory_unlock_all()")
	_ = l.owner.Close(ctx)
}

// Begin returns either an owned run or the exact previously recorded outcome.
// An abandoned reservation is kept at its estimate and is never dispatched again.
func (j Journal) Begin(ctx context.Context, scope tools.Scope, policy Policy, fixtureHash string) (*Lease, *Run, error) {
	return j.begin(ctx, scope, policy, fixtureHash, "model-replay/v1")
}
func (j Journal) begin(ctx context.Context, scope tools.Scope, policy Policy, fixtureHash, modelVersion string) (*Lease, *Run, error) {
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
	if modelVersion == "model-replay/v2" {
		spec.Prompt = reportPromptVersion
		spec.PromptHash = evidence.Hash([]byte(reportPrompt))
	}
	if modelVersion == dualFixtureVersion {
		bindDual(&spec)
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
		if err := record.LockLedger(ctx, tx); err != nil {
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
			if err := record.MarkAbandoned(ctx, tx, candidate); err != nil {
				return err
			}
			if existing {
				return nil
			}
			err = tx.QueryRow(ctx, `INSERT INTO research_runs(run_id,account_id,binding_hash,spec,slot,started_at,deadline_at,status)
                VALUES($1,$2,$3,$4,$5,transaction_timestamp(),transaction_timestamp()+$6::bigint*interval '1 millisecond','RUNNING')
                RETURNING deadline_at`, scope.RunID, j.Account, hash, raw, candidate, policy.DeadlineMS).Scan(&l.deadline)
			if err == nil && spec.Workflow == record.DualWorkflow {
				_, err = tx.Exec(ctx, `INSERT INTO research_branches(run_id,actor,status) VALUES($1,$2,'PENDING'),($1,$3,'PENDING')`, scope.RunID, record.Intel, record.Counter)
			}
			return err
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

func (j Journal) Read(ctx context.Context, id string) (Run, error) {
	return record.Reader(j).Read(ctx, id)
}

func (j Journal) Cancel(ctx context.Context, id string) (Run, error) {
	if !config.ValidIdentifier(id) {
		return Run{}, evidence.ErrInvalid
	}
	err := pgx.BeginFunc(ctx, j.Pool, func(tx pgx.Tx) error {
		if err := record.LockLedger(ctx, tx); err != nil {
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
		if err := record.LockLedger(ctx, tx); err != nil {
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
		if err := record.ClosePending(ctx, tx, l.spec.Scope.RunID); err != nil {
			return err
		}
		if l.spec.Workflow == record.DualWorkflow {
			if out != nil {
				var ready bool
				if err := tx.QueryRow(ctx, `SELECT count(*)=2 AND count(*) FILTER(WHERE status IN ('COMPLETED','INSUFFICIENT_EVIDENCE'))=2 FROM research_branches WHERE run_id=$1`, l.spec.Scope.RunID).Scan(&ready); err != nil {
					return err
				}
				if !ready {
					status, reason, out = "FAILED", "INCOMPLETE_RESEARCH_BRANCHES", nil
				}
			}
			if out == nil {
				if err := record.CloseBranches(ctx, tx, l.spec.Scope.RunID, status, reason); err != nil {
					return err
				}
			}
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

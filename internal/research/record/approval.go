package record

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// ApprovalEvidence checks the original receipts, including the fixed job's current
// quarantine status. A separate read pool avoids waiting on a connection held by
// the enclosing proposal transaction if the normal pool is full of account-lock waiters.
func ApprovalEvidence(ctx context.Context, tx pgx.Tx, archive store.Archive, b proposal.Binding, runID string) (Report, string, error) {
	if b.Environment != config.Replay || archive.Mode != b.Environment || !config.ValidIdentifier(b.OwnerID) || !config.ValidIdentifier(b.AccountID) {
		return Report{}, "", evidence.ErrScope
	}
	cfg := archive.Pool.Config()
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.MaxConns = 2
	// A CLI, web worker and later recovery process may use different local timezones.
	// The report hash binds UTC instants independently of process presentation settings.
	afterConnect := cfg.AfterConnect
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if afterConnect != nil {
			if err := afterConnect(ctx, conn); err != nil {
				return err
			}
		}
		conn.TypeMap().RegisterType(&pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &pgtype.TimestamptzCodec{ScanLocation: time.UTC}})
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return Report{}, "", err
	}
	defer pool.Close()
	archive.Pool = pool
	reader := Reader{Pool: pool, Account: b.AccountID}
	run, err := reader.readRecorded(ctx, runID)
	if err != nil {
		return Report{}, "", err
	}
	if run.Status != "COMPLETED" || run.Spec.Workflow != DualWorkflow || run.Spec.Scope.AccountEpoch != b.Epoch {
		return Report{}, "", store.ErrResearchIneligible
	}
	// Hold mutable calculation receipts through the business commit. An in-flight
	// quarantine either finishes before verification or waits for this decision.
	_, err = tx.Exec(ctx, `SELECT j.run_id FROM calculation_jobs j JOIN research_calls c
	    ON (j.job_id,j.run_id)=(c.detail->>'compute_job_id',c.detail->>'compute_run_id')
	    WHERE c.run_id=$1 AND c.kind='tool' AND c.status='OK' FOR SHARE OF j`, runID)
	if err != nil {
		return Report{}, "", err
	}
	p, err := BuildReport(ctx, archive, store.Accounts{Pool: pool, Mode: b.Environment, AccountID: b.AccountID}, run)
	if err != nil {
		return Report{}, "", err
	}
	if p.ReportStatus != "VERIFIED" || p.Synthesis == nil || !p.Synthesis.Eligible || p.Decision == nil || (p.Decision.Action != "BUY" && p.Decision.Action != "SELL") {
		return Report{}, "", store.ErrResearchIneligible
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return Report{}, "", err
	}
	return p, evidence.Hash(raw), nil
}

func ProposalResearchCheck(archive store.Archive) store.ResearchCheck {
	return func(ctx context.Context, tx pgx.Tx, runID, expectedHash string, v proposal.Version) error {
		p, hash, err := ApprovalEvidence(ctx, tx, archive, v.Payload.Binding, runID)
		if err != nil {
			return err
		}
		if p.Decision.Action != v.Payload.Side || p.Spec.Scope.Symbol != v.Payload.Symbol {
			return store.ErrResearchIneligible
		}
		// The transaction that calls the reviewer already holds the business mapping.
		if hash != expectedHash {
			return store.ErrResearchIneligible
		}
		return nil
	}
}

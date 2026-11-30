//go:build integration

package integration

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// Pause the actual worker on the handoff write, after ADK persisted or consumed
// the checkpoint. Killing the process here tests both sides of the transaction.
func (f approvalDemo) killAtHandoff(t *testing.T, statement string, args ...string) {
	t.Helper()
	ctx := t.Context()
	gate := f.blockHandoff(t)
	cmd := f.cmd(ctx, args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	f.waitHandoffWrite(t, statement)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("worker did not die")
	}
	if err := gate.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func (f approvalDemo) blockHandoff(t *testing.T) pgx.Tx {
	t.Helper()
	gate, err := f.archive.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gate.Rollback(context.Background()) })
	if _, err = gate.Exec(t.Context(), "LOCK TABLE research_approval_handoffs IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	return gate
}

func (f approvalDemo) waitHandoffWrite(t *testing.T, statement string) {
	t.Helper()
	ctx := t.Context()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting bool
		err := f.archive.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE $1 AND cardinality(pg_blocking_pids(pid))>0)`, statement+"%").Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker did not block at %s", statement)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f approvalDemo) staleWhilePreparing(t *testing.T, id string, replaceQuote bool) {
	t.Helper()
	f.fresh(t)
	ctx := t.Context()
	var clock atomic.Int64
	clock.Store(time.Now().UnixMilli())
	op := store.RiskResumer{Accounts: f.accounts, Owner: f.binding.OwnerID, RuntimeDir: f.runtime, Now: func() time.Time { return time.UnixMilli(clock.Load()) }}
	w := research.ApprovalWorkflow{Archive: f.archive, Operator: op}
	gate := f.blockHandoff(t)
	done := make(chan error, 1)
	go func() { _, err := w.Prepare(ctx, id, "60"); done <- err }()
	f.waitHandoffWrite(t, "INSERT INTO research_approval_handoffs")
	want := store.ResumeIssue("ACCOUNT_NOT_FRESH")
	if replaceQuote {
		q := f.data.Account.Quotes[0]
		if q.Symbol != "BTCUSDT" {
			t.Fatal(q)
		}
		now := time.Now().UnixMilli()
		q.Bid, q.Ask = "60099", "60101"
		q.SourceTime, q.ReceivedAt = now, now
		if err := f.archive.SaveQuotes(ctx, []evidence.Quote{q}, now); err != nil {
			t.Fatal(err)
		}
		clock.Store(now)
		want = store.ResumeIssue("ACCOUNT_PREDATES_QUOTE")
	} else {
		clock.Add(evidence.FreshMillis + 1)
	}
	if err := gate.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, want) {
		t.Fatalf("publishing stale terms returned %v, want %v", err, want)
	}
	f.counts(t, [7]int{})
}

func TestResearchApprovalFixedRecovery(t *testing.T) {
	ctx := t.Context()
	f := newApprovalDemo(t)
	const id = "reject-research"
	dir := computeRuntime(t)
	service := launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	f.eligible(t, id, filepath.Join(dir, "executor.sock"), "SELL")
	service.stop(t, false)
	prepare := []string{"prepare-research-approval", id, "60", f.runtime}
	t.Run("age", func(t *testing.T) { f.staleWhilePreparing(t, id, false) })
	t.Run("replacement-quote", func(t *testing.T) { f.staleWhilePreparing(t, id, true) })
	f.fresh(t)
	f.killAtHandoff(t, "INSERT INTO research_approval_handoffs", prepare...)
	f.counts(t, [7]int{})
	client, stop := f.console(t)
	defer stop()
	f.fresh(t)
	prepareURL := "/api/operator/research-runs/" + id + "/proposal"
	var h store.ResearchHandoff
	client.check(t, "POST", prepareURL, map[string]string{"quote_amount_usdt": "60"}, 200, &h)
	if h.Current.Version != 1 || h.Stage != "WAITING" {
		t.Fatal(h)
	}
	client.check(t, "POST", prepareURL, map[string]string{"quote_amount_usdt": "60", "side": "BUY"}, 400, nil)
	client.check(t, "GET", prepareURL, nil, 200, nil)
	url := "/api/proposals/" + h.Initial.ProposalID
	var card store.ProposalCard
	client.check(t, "GET", url, nil, 200, &card)
	if card.Payload.Side != "SELL" || card.Payload.LimitPrice != businessBid || card.Payload.Quantity != "0.00075" {
		t.Fatal(card.Payload)
	}
	action := store.ConsoleAction{Key: "reject", Number: 1, Hash: h.Initial.PayloadHash}
	if _, err := f.archive.Pool.Exec(ctx, `UPDATE calculation_jobs SET cleanup_status='QUARANTINED' WHERE job_id LIKE 'reject-research-%'`); err != nil {
		t.Fatal(err)
	}
	f.fresh(t)
	var issue map[string]string
	client.check(t, "POST", url+"/approve", action, 409, &issue)
	if issue["error"] != store.ErrResearchIneligible.Error() {
		t.Fatal(issue)
	}
	client.check(t, "POST", url+"/revisions", store.ConsoleAction{Key: "rev", Number: 1, Hash: h.Initial.PayloadHash, Amount: "100"}, 409, &issue)
	if issue["error"] != store.ErrResearchIneligible.Error() {
		t.Fatal(issue)
	}
	client.check(t, "POST", url+"/reject", action, 200, nil)
	client.check(t, "POST", url+"/research-resume", map[string]int{"version": 1}, 409, &issue)
	if issue["error"] != store.ErrResearchIneligible.Error() {
		t.Fatal(issue)
	}
	client.check(t, "GET", url+"/research", nil, 200, &h)
	if h.State != "REJECTED" || h.ResumedAt != nil {
		t.Fatal(h)
	}
	if _, err := f.archive.Pool.Exec(ctx, `UPDATE calculation_jobs SET cleanup_status='CLEAN' WHERE job_id LIKE 'reject-research-%'`); err != nil {
		t.Fatal(err)
	}
	pid := h.Initial.ProposalID
	resume := []string{"resume-research-approval", pid, "1", f.runtime}
	// A changed checkpoint cannot authorize any operation; the existing business decision remains readable.
	var key string
	var raw []byte
	err := f.archive.Pool.QueryRow(ctx, `SELECT c.checkpoint_id,c.payload FROM research_checkpoints c JOIN research_approval_handoffs x USING(workflow_version,checkpoint_id) WHERE x.run_id=$1`, id).Scan(&key, &raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.archive.Pool.Exec(ctx, "UPDATE research_checkpoints SET payload=$2 WHERE checkpoint_id=$1", key, []byte("corrupt checkpoint")); err != nil {
		t.Fatal(err)
	}
	f.cli(t, "RESEARCH_CHECKPOINT_INVALID", resume...)
	if _, err = f.archive.Pool.Exec(ctx, "UPDATE research_checkpoints SET payload=$2 WHERE checkpoint_id=$1", key, raw); err != nil {
		t.Fatal(err)
	}
	if _, err = f.archive.Pool.Exec(ctx, `INSERT INTO research_checkpoints SELECT 'unknown-workflow/v1',checkpoint_id,payload FROM research_checkpoints WHERE checkpoint_id=$1`, key); err != nil {
		t.Fatal(err)
	}
	if _, err = f.archive.Pool.Exec(ctx, `UPDATE research_approval_handoffs SET workflow_version='unknown-workflow/v1' WHERE run_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	f.cli(t, "RESEARCH_CHECKPOINT_INVALID", resume...)
	if _, err = f.archive.Pool.Exec(ctx, `UPDATE research_approval_handoffs SET workflow_version='research-approval/v1' WHERE run_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	f.killAtHandoff(t, "UPDATE research_approval_handoffs SET resumed_at", resume...)
	state := f.cli(t, "", "research-approval", id)
	if state.State != "REJECTED" || state.Stage != "WAITING" || state.Intent != nil {
		t.Fatal(state)
	}
	client.check(t, "POST", url+"/research-resume", map[string]any{"version": 1, "interrupt_id": key}, 400, nil)
	client.check(t, "POST", url+"/research-resume", map[string]int{"version": 1}, 200, &state)
	if state.Resolution != "REJECTED" || state.Stage != "RESUMED" || state.Resolved == nil || *state.Resolved != h.Initial {
		t.Fatal(state)
	}
	if again := f.cli(t, "", resume...); !reflect.DeepEqual(again, state) {
		t.Fatal(again, state)
	}
	f.counts(t, [7]int{1, 1, 1, 0, 0, 0, 0})
	stats, err := f.book.Counts(ctx)
	if err != nil || stats.SubmitReceipts != 0 || stats.ExternalOrders != 0 {
		t.Fatal(stats, err)
	}
	t.Log("side=SELL current_bid=60049 quantity=0.00075 stale_at_publish_rollback=true changed_quote_at_publish_rollback=true kill_after_checkpoint_rollback=true kill_after_ADK_resume_rollback=true retry_resolution=REJECTED quarantined_evidence_blocks_approval=true corrupted_checkpoint_rejected=true prepares=1 approvals=0 intents=0 holds=0 external_orders=0")
}

func TestResearchApprovalFixedExpiry(t *testing.T) {
	ctx := t.Context()
	f := newApprovalDemo(t)
	dir := computeRuntime(t)
	service := launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	const id = "expiring-study"
	f.eligible(t, id, filepath.Join(dir, "executor.sock"), "SELL")
	service.stop(t, false)
	f.fresh(t)
	var link store.ResearchHandoff
	create := f.cmd(ctx, "prepare-research-approval", id, "60", f.runtime)
	create.Env = append(create.Env, "TZ=Pacific/Auckland")
	cliJSON(t, create, &link, "")
	at := link.Expires - 1
	op := store.RiskResumer{Accounts: f.accounts, Owner: f.binding.OwnerID, RuntimeDir: f.runtime, Now: func() time.Time { return time.UnixMilli(at) }}
	w := research.ApprovalWorkflow{Archive: f.archive, Operator: op}
	view, err := w.Resume(ctx, link.Initial.ProposalID, 1)
	if err != nil || view.Stage != "WAITING" {
		t.Fatal(view, err)
	}
	at++
	view, err = w.Resume(ctx, link.Initial.ProposalID, 1)
	if err != nil || view.Stage != "RESUMED" || view.Resolution != "EXPIRED" || view.State != "PENDING_APPROVAL" || view.Intent != nil {
		t.Fatal(view, err)
	}
	rules, err := proposal.ReplayRules("BTCUSDT")
	if err != nil {
		t.Fatal(err)
	}
	book := store.Proposals{Pool: f.archive.Pool, Now: op.Now, ResearchCheck: record.ProposalResearchCheck(f.archive)}
	if _, err = book.ConfirmReplayCapacity(ctx, f.binding, link.Current, rules); !errors.Is(err, proposal.ErrExpired) {
		t.Fatal(err)
	}
	other := config.Config{Mode: config.Replay, AccountID: f.binding.AccountID, OwnerID: "other-owner", Listen: "127.0.0.1:8080", SnapshotDir: f.archive.Dir}
	foreign := evidenceFile(t, other)
	cliJSON(t, recoveryCommand(ctx, f.dsn, foreign, "resume-research-approval", link.Initial.ProposalID, "1", f.runtime), nil, "SNAPSHOT_MISSING")
	f.counts(t, [7]int{1, 1, 1, 0, 0, 0, 0})
	t.Log("worker_timezones_independent=true expiry_minus_one_ms=WAITING at_expiry=RESUMED resolution=EXPIRED business_approval_denied=true foreign_owner_denied=true approvals=0 intents=0 holds=0")
}

func TestResearchApprovalSessionAndLegacy(t *testing.T) {
	f := newApprovalDemo(t)
	ctx := t.Context()
	c, stop := f.console(t)
	defer stop()
	url := "/api/operator/research-runs/missing/proposal"
	empty := consoleClient{origin: c.origin}
	empty.check(t, "POST", url, map[string]string{"quote_amount_usdt": "25"}, 401, nil)
	noCSRF := c
	noCSRF.csrf = ""
	noCSRF.check(t, "POST", url, map[string]string{"quote_amount_usdt": "25"}, 403, nil)
	c.check(t, "POST", url, map[string]string{"quote_amount_usdt": "25", "account_id": f.accounts.AccountID}, 400, nil)
	c.check(t, "POST", url, map[string]string{"quote_amount_usdt": "25"}, 404, nil)
	c.check(t, "POST", "/api/proposals/absent/research-resume", map[string]int{"version": 1}, 404, nil)
	if err := os.WriteFile(filepath.Join(f.runtime, "RECOVERY_REQUIRED"), []byte("recovery"), 0600); err != nil {
		t.Fatal(err)
	}
	f.cli(t, store.ErrRecoveryRequired.Error(), "prepare-research-approval", "missing", "25", f.runtime)
	f.counts(t, [7]int{})

	pool := isolatedPool(t)
	schemaThrough(t, pool, "024_dual_research.sql")
	a := historicalAccount(t, store.Accounts{Pool: pool, Mode: config.Replay, AccountID: "pre-hitl"})
	prev := a.create(t, "v024-manual", atPar("SELL", "0.5"))
	intent, err := prev.confirm(ctx, a.book)
	if err != nil {
		t.Fatal(err)
	}
	pending := a.create(t, "unlinked", atPar("BUY", "0.1"))
	for range 2 {
		if err = store.Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	repeat, err := prev.confirm(ctx, a.book)
	if err != nil || repeat != intent {
		t.Fatal(repeat, err)
	}
	p, err := a.book.Current(ctx, a.b, pending.v.Payload.ProposalID)
	if err != nil || p.ResearchRunID != "" || p.Version.Reference() != pending.v.Reference() {
		t.Fatal(p, err)
	}
	var maps int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM research_approval_handoffs").Scan(&maps); err != nil || maps != 0 {
		t.Fatal(maps, err)
	}
	t.Log("migrated_from=024 applied_twice=true original_manual_approval=true original_pending_version=true fabricated_mappings=0")
}

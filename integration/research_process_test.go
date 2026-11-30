//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/research"
)

type researchProcess struct {
	cmd            *exec.Cmd
	done           chan struct{}
	stdout, stderr bytes.Buffer
	err            error
}

func startResearch(t *testing.T, f researchFixture, args []string) *researchProcess {
	t.Helper()
	p := &researchProcess{cmd: recoveryCommand(t.Context(), f.dsn, f.cfg, args...), done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = &p.stdout, &p.stderr
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}
func pendingModel(t *testing.T, f researchFixture, id string, want int) research.Run {
	t.Helper()
	j := research.Journal{Pool: f.archive.Pool, Account: f.accounts.AccountID}
	until := time.Now().Add(10 * time.Second)
	for time.Now().Before(until) {
		r, err := j.Read(t.Context(), id)
		if err == nil && r.Status == "RUNNING" && len(r.Calls) == want && r.Calls[want-1].Kind == "model" && r.Calls[want-1].Status == "RESERVED" {
			return r
		}
		if err != nil && err.Error() != "RESEARCH_NOT_FOUND" {
			t.Fatal(err)
		}
		if err == nil && r.Status != "RUNNING" {
			t.Fatalf("early terminal status %s %s", r.Status, r.Reason)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s model reservation %d", id, want)
	return research.Run{}
}
func awaitResearch(t *testing.T, p *researchProcess) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(12 * time.Second):
		t.Fatal("worker did not exit")
	}
	if p.err == nil {
		t.Fatal("unexpected successful process exit")
	}
}
func TestSingleAgentWorkerLifecycle(t *testing.T) {
	f := researchDemo(t)
	p := loopBudget(t)
	socket := filepath.Join(t.TempDir(), "compute.sock")
	delay := decisionTurn(t, researchDecision("NO_ACTION"))
	delay.DelayMS = 30000
	script := loopScript(functionsTurn(t, quoteCall(t, "observed")), delay)
	a := researchArgs(t, f, "cancelled-worker", p, script, socket)
	b := researchArgs(t, f, "killed-worker", p, loopScript(delay), socket)
	first := startResearch(t, f, a)
	before := pendingModel(t, f, "cancelled-worker", 3)
	second := startResearch(t, f, b)
	other := pendingModel(t, f, "killed-worker", 1)
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, a...), nil, "RESEARCH_ALREADY_ACTIVE")
	third := researchArgs(t, f, "third", p, loopScript(decisionTurn(t, researchDecision("NO_ACTION"))), socket)
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, third...), nil, "RESEARCH_CONCURRENCY_LIMIT")
	cliJSON(t, recoveryCommand(t.Context(), f.dsn, f.cfg, "research-run", "third"), nil, "RESEARCH_NOT_FOUND")
	cancelled := runArgs(t, f, []string{"cancel-research", "cancelled-worker"}, "")
	if !cancelled.CancelRequested {
		t.Fatal(cancelled.Status)
	}
	awaitResearch(t, first)
	var terminal research.Run
	if !strings.Contains(first.stderr.String(), "RESEARCH_CANCELLED") || json.Unmarshal(first.stdout.Bytes(), &terminal) != nil || terminal.Status != "CANCELLED" || terminal.Result != nil ||
		terminal.Calls[2].ID != before.Calls[2].ID || terminal.Calls[2].UsageBasis != "ESTIMATED" || terminal.Calls[0].UsageBasis != "PROVIDER" || terminal.Calls[1].Status != "OK" || terminal.Totals != before.Totals {
		t.Fatal(terminal.Status, terminal.Totals, before.Totals, first.stderr.String())
	}
	retry := runArgs(t, f, a, "RESEARCH_CANCELLED")
	if retry.Totals != terminal.Totals || retry.Calls[2].ID != terminal.Calls[2].ID {
		t.Fatal(retry.Totals)
	}
	if err := second.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	awaitResearch(t, second)
	if !strings.Contains(second.err.Error(), "killed") {
		t.Fatal(second.err)
	}
	// Status alone must reclaim the reservation of the dead process. A
	// separate retry of the exact frozen inputs must show the same call IDs.
	orphan := readResearch(t, f, "killed-worker")
	if orphan.Status != "INTERRUPTED" || orphan.Result != nil || len(orphan.Calls) != 1 || orphan.Calls[0].ID != other.Calls[0].ID || orphan.Calls[0].Status != "UNKNOWN" || orphan.Calls[0].UsageBasis != "ESTIMATED" || orphan.Totals != other.Totals {
		t.Fatalf("after SIGKILL: %+v %+v", orphan.Totals, orphan.Calls)
	}
	retry = runArgs(t, f, b, "RESEARCH_INTERRUPTED")
	if retry.Calls[0].ID != orphan.Calls[0].ID || retry.Totals != orphan.Totals {
		t.Fatal(retry.Totals)
	}
	r := runArgs(t, f, third, "")
	if r.Status != "COMPLETED" || r.Totals.Models != 1 {
		t.Fatal(r)
	}
	t.Logf("two_slots_active=true third_denied=true cancelled_confirmed_tokens=60 cancelled_estimated_tokens=%d killed_calls=%d replay_additional_calls=0 slots_recovered=true", terminal.Totals.Tokens-60, len(orphan.Calls))
	noResearchOrders(t, t.Context(), f)
}
func TestSingleAgentLostOwnerSession(t *testing.T) {
	f := researchDemo(t)
	delay := decisionTurn(t, researchDecision("BUY"))
	delay.DelayMS = 30000
	args := researchArgs(t, f, "lost-owner", loopBudget(t), loopScript(delay), "/unused/compute.sock")
	p := startResearch(t, f, args)
	pending := pendingModel(t, f, "lost-owner", 1)
	// Terminate only the dedicated slot-holding session. The actual worker
	// process and its pool are still running and able to write a receipt.
	var killed bool
	err := f.archive.Pool.QueryRow(t.Context(), `SELECT pg_terminate_backend(l.pid,3000)
		FROM pg_locks l JOIN research_runs r ON l.objid=(500+r.slot)::oid
		WHERE r.run_id='lost-owner' AND l.locktype='advisory' AND l.classid=781350106::oid AND l.objsubid=2 AND l.granted`).Scan(&killed)
	if err != nil || !killed {
		t.Fatal(killed, err)
	}
	awaitResearch(t, p)
	var stopped research.Run
	if !strings.Contains(p.stderr.String(), "RESEARCH_INTERRUPTED") || json.Unmarshal(p.stdout.Bytes(), &stopped) != nil || stopped.Status != "INTERRUPTED" || stopped.Result != nil || stopped.Totals != pending.Totals || stopped.Calls[0].ID != pending.Calls[0].ID {
		t.Fatal(stopped.Status, stopped.Totals, p.stderr.String())
	}
	r := runArgs(t, f, args, "RESEARCH_INTERRUPTED")
	if r.Totals.Models != 1 || r.Calls[0].UsageBasis != "ESTIMATED" {
		t.Fatal(r.Totals, r.Calls)
	}
	t.Log("worker_process_alive_during_db_session_loss=true terminal=INTERRUPTED extra_dispatches=0")
}

func TestSingleAgentDeadline(t *testing.T) {
	f := researchDemo(t)
	p := loopBudget(t)
	p.DeadlineMS = 600
	delay := decisionTurn(t, researchDecision("NO_ACTION"))
	delay.DelayMS = 20000
	r := runArgs(t, f, researchArgs(t, f, "deadline", p, loopScript(delay), "/unused/compute.sock"), "RESEARCH_TIMED_OUT")
	if r.Status != "TIMED_OUT" || r.Result != nil || r.Totals.Models != 1 || r.Totals.Unreported != 1 || r.Calls[0].Status != "ERROR" || r.Calls[0].UsageBasis != "ESTIMATED" || r.Finished == nil || r.Finished.Before(r.Deadline) || r.Finished.Sub(r.Started) > 8*time.Second {
		t.Fatal(r.Status, r.Totals, r.Calls)
	}
	t.Logf("deadline_ms=600 delayed_provider_ms=20000 elapsed_ms=%d charged_input_estimate_plus_output_cap=%d", r.Finished.Sub(r.Started).Milliseconds(), r.Totals.Tokens)
}

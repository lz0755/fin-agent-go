//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type confirmationRequest struct {
	Binding   proposal.Binding
	Selection proposal.Reference
	Rules     proposal.RuleSnapshot
	Risk      store.ReviewedRisk
	Now       int64
}

func approvalWorker(t *testing.T, role string) {
	t.Helper()
	var r confirmationRequest
	if err := json.NewDecoder(os.Stdin).Decode(&r); err != nil {
		t.Fatal(err)
	}
	pool, err := store.Open(t.Context(), os.Getenv("FIN_TEST_DATABASE_URL"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	book := store.Proposals{Pool: pool, Now: replayClock(r.Now)}
	var review store.FinalRiskReview
	if role == "commit" {
		review = fixedReview(r.Risk)
	}
	i, err := book.Confirm(t.Context(), r.Binding, r.Selection, r.Rules, review)
	if err != nil {
		t.Fatal(err)
	}
	if role == "commit" {
		// Keep the reply behind a gate. The parent independently observes COMMIT and kills this worker.
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
	}
	reply := os.NewFile(3, "client-reply")
	defer reply.Close()
	if err := json.NewEncoder(reply).Encode(i); err != nil {
		t.Fatal(err)
	}
}

func confirmationProcess(t *testing.T, a approvalCase, role string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestApprovalCrashBeforeReply$", "-test.count=1")
	cmd.Env = []string{"FIN_APPROVAL_TEST_ROLE=" + role, "FIN_TEST_DATABASE_URL=" + os.Getenv("FIN_TEST_DATABASE_URL"),
		"PGOPTIONS=-c search_path=" + a.book.Pool.Config().ConnConfig.RuntimeParams["search_path"]}
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	reply, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Close()
	defer write.Close()
	cmd.ExtraFiles = []*os.File{write}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	_ = write.Close()
	r := confirmationRequest{a.b, a.v.Reference(), a.rules, a.risk, a.v.Payload.IssuedAt}
	if role == "retry" {
		r.Now = a.v.Payload.ExpiresAt + 1
		r.Risk = store.ReviewedRisk{}
		r.Rules = proposal.RuleSnapshot{}
	}
	if err := json.NewEncoder(stdin).Encode(r); err != nil {
		t.Fatal(err)
	}
	if role == "commit" {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			var committed bool
			err := a.book.Pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM audit_events WHERE proposal_id=$1 AND action='APPROVED')", a.v.Payload.ProposalID).Scan(&committed)
			if err != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatal("could not observe committed audit", err, log.String())
			}
			if committed {
				break
			}
			select {
			case <-ctx.Done():
			case <-tick.C:
			}
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
	} else {
		_ = stdin.Close()
	}
	err = cmd.Wait()
	if role == "commit" {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatal("unexpected crash boundary", err, log.String())
		}
	} else if err != nil {
		t.Fatal(err, log.String())
	}
	body, err := io.ReadAll(reply)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestApprovalCrashBeforeReply(t *testing.T) {
	if role := os.Getenv("FIN_APPROVAL_TEST_ROLE"); role != "" {
		approvalWorker(t, role)
		return
	}
	a := newApprovalCase(t, "BUY")
	body := confirmationProcess(t, a, "commit")
	if len(body) != 0 {
		t.Fatal("client received an approval reply before simulated crash", string(body))
	}
	expectRows(t, a, approvedV1)
	var committed store.Intent
	err := a.book.Pool.QueryRow(t.Context(), "SELECT intent_id,client_order_id,state FROM order_intents").Scan(&committed.ID, &committed.ClientOrderID, &committed.State)
	if err != nil {
		t.Fatal(err)
	}
	var retry store.Intent
	if err := json.Unmarshal(confirmationProcess(t, a, "retry"), &retry); err != nil || retry != committed || retry.State != "READY" {
		t.Fatal("retry after process loss", retry, committed, err)
	}
	expectRows(t, a, approvedV1)
	t.Logf("worker_exit=SIGKILL reply_bytes=0 retry_same_intent=true state=%s approvals=1 intents=1 reservations=1 outbox=1 approval_audits=1", retry.State)
}

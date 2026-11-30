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

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

type senderProcessRequest struct {
	Scope              broker.Scope
	Socket, RuntimeDir string
	Event              int64
	Rules              proposal.RuleSnapshot
}

type senderSignal struct {
	Point, State string
	Calls        int64
}

type pauseOnReceipt struct {
	*countedVenue
	pause func()
}

func (v pauseOnReceipt) Submit(ctx context.Context, r broker.LimitOrder) (broker.ExternalOrder, error) {
	o, err := v.countedVenue.Submit(ctx, r)
	if err == nil {
		v.pause()
	}
	return o, err
}

func senderChild(t *testing.T, role string) {
	var req senderProcessRequest
	if err := json.NewDecoder(os.Stdin).Decode(&req); err != nil {
		t.Fatal(err)
	}
	pool, err := store.Open(t.Context(), os.Getenv("FIN_TEST_DATABASE_URL"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	client, err := fakebroker.Dial(req.Socket, req.Scope)
	if err != nil {
		t.Fatal(err)
	}
	counter := &countedVenue{ReplayOrderClient: client}
	var venue store.ReplayOrderClient = counter
	notice := os.NewFile(3, "boundary")
	defer notice.Close()
	report := func(point, state string) {
		if err := json.NewEncoder(notice).Encode(senderSignal{point, state, counter.submits.Load()}); err != nil {
			t.Fatal(err)
		}
	}
	pause := func() {
		report(role, "DISPATCHING")
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		t.Fatal("parent released crash boundary without terminating process")
	}
	cfg := store.ReplaySenderConfig{Accounts: store.Accounts{Pool: pool, AccountID: req.Scope.AccountID, Mode: config.Replay},
		RuntimeDir: req.RuntimeDir, Now: replayClock(capacityAt + 1), Rules: replayRules(req.Rules)}
	if role == "recover" {
		cfg.Now = replayClock(capacityAt + 1001)
	}
	if role == "after_claim" {
		cfg.Now = func() time.Time {
			var committed bool
			if err := pool.QueryRow(t.Context(), "SELECT EXISTS(SELECT 1 FROM replay_dispatch_events WHERE to_state='DISPATCHING')").Scan(&committed); err != nil {
				t.Fatal(err)
			}
			if committed {
				pause()
			}
			return time.UnixMilli(capacityAt + 1)
		}
	}
	if role == "after_ack" {
		venue = pauseOnReceipt{counter, pause}
	}
	s, err := store.OpenReplaySender(t.Context(), cfg, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	i, err := s.Wake(t.Context(), req.Event)
	if role != "recover" || err != nil || i.State != "SUBMISSION_UNKNOWN" {
		t.Fatal(role, i, err)
	}
	i, err = s.LookupUnknown(t.Context(), req.Event)
	if err != nil && !errors.Is(err, broker.ErrOrderNotFound) {
		t.Fatal(i, err)
	}
	report(role, i.State)
}

func senderProcess(t *testing.T, f senderFixture, role string) senderSignal {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestReplaySenderCrashAndRestart$", "-test.count=1")
	cmd.Env = []string{"FIN_SENDER_TEST_ROLE=" + role, "FIN_TEST_DATABASE_URL=" + os.Getenv("FIN_TEST_DATABASE_URL"),
		"PGOPTIONS=-c search_path=" + f.a.book.Pool.Config().ConnConfig.RuntimeParams["search_path"]}
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	defer write.Close()
	cmd.ExtraFiles = []*os.File{write}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	_ = write.Close()
	req := senderProcessRequest{f.venue.Scope(), f.socket, f.cfg.RuntimeDir, f.event, f.a.rules}
	if err = json.NewEncoder(in).Encode(req); err != nil {
		t.Fatal(err)
	}
	var got senderSignal
	if err = json.NewDecoder(read).Decode(&got); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("worker did not reach boundary", role, err, log.String())
	}
	if got.Point != role {
		t.Fatal(got)
	}
	if role == "recover" {
		_ = in.Close()
		if err = cmd.Wait(); err != nil {
			t.Fatal(err, log.String())
		}
		return got
	}
	// The child still owns the single-host lock, including while paused after an actual venue acceptance.
	if other, err := store.OpenReplaySender(t.Context(), f.cfg, f.venue); !errors.Is(err, store.ErrSenderOwned) || other != nil {
		t.Fatal("simultaneous worker", other, err)
	}
	if f.rows(t).state != "DISPATCHING" {
		t.Fatal("claim not durable at crash boundary")
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal(err, log.String())
	}
	return got
}

func TestReplaySenderCrashAndRestart(t *testing.T) {
	if role := os.Getenv("FIN_SENDER_TEST_ROLE"); role != "" {
		senderChild(t, role)
		return
	}
	for _, role := range []string{"after_claim", "after_ack"} {
		t.Run(role, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			crash := senderProcess(t, f, role)
			wantCalls := 0
			wantState := "SUBMISSION_UNKNOWN"
			wantMaps := 0
			if role == "after_ack" {
				wantCalls, wantMaps = 1, 1
				wantState = "ACKNOWLEDGED"
				// The original process is dead. This filled order would no longer protect its client ID against reuse.
				if _, err := f.exchange.Fill(t.Context(), broker.OrderRef{Symbol: "BTCUSDT", OrderID: 1}, "0.6", "100"); err != nil {
					t.Fatal(err)
				}
			}
			recovered := senderProcess(t, f, "recover")
			stats, err := f.exchange.Counts(t.Context())
			rows := f.rows(t)
			if err != nil || crash.Calls != int64(wantCalls) || recovered.Calls != 0 || recovered.State != wantState ||
				stats.LookupReceipts != 1 || stats.SubmitReceipts != wantCalls || stats.ExternalOrders != wantCalls || stats.Fills != int64(wantCalls) ||
				rows != (senderRows{wantState, 1, 1, 1, wantMaps, "60.06"}) {
				t.Fatal(crash, recovered, stats, rows, err)
			}
			if role == "after_ack" {
				var status, done string
				if err = f.a.book.Pool.QueryRow(t.Context(), "SELECT facts->>'status',facts->>'executed_qty' FROM replay_dispatch_events WHERE reason='LOOKUP_CONFIRMED'").Scan(&status, &done); err != nil || status != "FILLED" || done != "0.6" {
					t.Fatal(status, done, err)
				}
			}
			t.Logf("crash=%s exit=SIGKILL original_submits=%d restarted_submits=%d receipts=%d external_orders=%d fills=%d lookups=1 state=%s intents=1 holds=1 reserved=60.06", role, crash.Calls, recovered.Calls, stats.SubmitReceipts, stats.ExternalOrders, stats.Fills, rows.state)
		})
	}
}

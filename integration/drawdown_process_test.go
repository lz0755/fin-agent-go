//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type drawdownProcessRequest struct {
	Binding   proposal.Binding
	Reference proposal.Reference
	Rules     proposal.RuleSnapshot
}

func TestReplayDrawdownAcrossProcesses(t *testing.T) {
	if role := os.Getenv("FIN_DRAWDOWN_TEST_ROLE"); role != "" {
		var r drawdownProcessRequest
		if err := json.NewDecoder(os.Stdin).Decode(&r); err != nil {
			t.Fatal(err)
		}
		pool, err := store.Open(t.Context(), os.Getenv("FIN_TEST_DATABASE_URL"), true)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		accounts := store.Accounts{Pool: pool, Mode: config.Replay, AccountID: r.Binding.AccountID}
		state, err := accounts.Current(t.Context())
		if err != nil || state.Epoch != r.Binding.Epoch {
			t.Fatal(state, err)
		}
		switch role {
		case "trip":
			breach := drawdownSnapshot(state.Snapshot, capacityAt+1, "90")
			if err := accounts.Record(t.Context(), breach, breach.ObservedAt, false); err != nil {
				t.Fatal(err)
			}
		case "review":
			if state.Drawdown.HaltNAV != "950" || state.Valuation.NAV != "1005" || state.Baseline.NAV != "1000" {
				t.Fatal(state)
			}
			book := store.Proposals{Pool: pool, Now: replayClock(state.Snapshot.ObservedAt)}
			i, err := book.ConfirmReplayCapacity(t.Context(), r.Binding, r.Reference, r.Rules)
			if !errors.Is(err, risk.DrawdownHalt) || i != (store.Intent{}) {
				t.Fatal(i, err)
			}
		default:
			t.Fatal("unexpected child role")
		}
		return
	}
	a := newCapacityAccount(t, capacityBalances("500", "5"), capacityAt)
	p := a.create(t, "restart-buy", etherBuy())
	request, err := json.Marshal(drawdownProcessRequest{a.b, p.v.Reference(), p.rules})
	if err != nil {
		t.Fatal(err)
	}
	run := func(role string) int {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestReplayDrawdownAcrossProcesses$", "-test.count=1")
		cmd.Env = []string{"FIN_DRAWDOWN_TEST_ROLE=" + role, "FIN_TEST_DATABASE_URL=" + os.Getenv("FIN_TEST_DATABASE_URL"),
			"PGOPTIONS=-c search_path=" + a.book.Pool.Config().ConnConfig.RuntimeParams["search_path"]}
		cmd.Stdin = bytes.NewReader(request)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", role, err, out)
		}
		return cmd.Process.Pid
	}
	first := run("trip")
	a.mark(t, capacityAt+2, "101", false)
	second := run("review")
	d, _, id := decisionFor(t, a, p)
	if id != nil || d.Reason != risk.DrawdownHalt || d.Drawdown.HaltAt != capacityAt+1 || first == second {
		t.Fatal(first, second, d, id)
	}
	checkCapacityRows(t, a, 0, 1)
	t.Logf("trip_process=%d review_process=%d baseline=1000 trip=950 rebound=1005 restarted_buy=%s intents=0 reservations=0", first, second, d.Reason)
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/lz0755/fin-agent-go/internal/api"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

const usage = "fin-agent [-config FILE] run-research BINDINGS BUDGET MODEL_FIXTURE SOCKET | run-dual-research BINDINGS BUDGET ROLE_FIXTURE SOCKET | research-run RUN_ID | research-report RUN_ID | cancel-research RUN_ID | prepare-research-approval RUN_ID USDT RUNTIME_DIR | research-approval RUN_ID | resume-research-approval PROPOSAL_ID VERSION RUNTIME_DIR"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	path := flag.String("config", "deploy/replay.json", "server-owned replay configuration")
	session := flag.String("operator-session", "", "server-owned operator binding for a research handoff")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		return errors.New(usage)
	}
	c, err := config.Load(*path)
	if err != nil {
		return err
	}
	if c.Mode != config.Replay {
		return evidence.ErrScope
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	init, cancel := context.WithTimeout(root, 5*time.Second)
	defer cancel()
	pool, err := store.Open(init, os.Getenv("FIN_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer pool.Close()
	archive := store.Archive{Pool: pool, Dir: c.SnapshotDir, Mode: c.Mode}
	accounts := store.Accounts{Pool: pool, Mode: c.Mode, AccountID: c.AccountID}
	switch args[0] {
	case "prepare-research-approval", "research-approval", "resume-research-approval":
		ctx, cancel := context.WithTimeout(root, 15*time.Second)
		defer cancel()
		op := store.RiskResumer{Accounts: accounts, Owner: c.OwnerID}
		if *session != "" {
			var b proposal.Binding
			if err = config.Decode([]byte(*session), &b); err != nil {
				return err
			}
			var result store.ResearchHandoff
			op, err = op.ForSession(b)
			if err == nil {
				result, err = approvalCommand(ctx, archive, op, args)
			}
			return json.NewEncoder(os.Stdout).Encode(api.ResearchReply(result, err))
		}
		link, err := approvalCommand(ctx, archive, op, args)
		if link.RunID != "" {
			if e := json.NewEncoder(os.Stdout).Encode(link); e != nil {
				return e
			}
		}
		return err
	}
	return researchCommand(root, archive, accounts, args)
}

func researchInput[T any](path string, read func(io.Reader) (T, error)) (T, error) {
	f, err := os.Open(path)
	if err != nil {
		var zero T
		return zero, err
	}
	value, err := read(f)
	return value, errors.Join(err, f.Close())
}
func approvalCommand(ctx context.Context, a store.Archive, op store.RiskResumer, args []string) (store.ResearchHandoff, error) {
	var link store.ResearchHandoff
	var err error
	if len(args) == 4 {
		op.RuntimeDir = args[3]
	}
	w := research.ApprovalWorkflow{Archive: a, Operator: op}
	switch {
	case len(args) == 4 && args[0] == "prepare-research-approval":
		link, err = w.Prepare(ctx, args[1], args[2])
	case len(args) == 4 && args[0] == "resume-research-approval":
		version, e := strconv.ParseInt(args[2], 10, 64)
		if e != nil || version < 1 {
			return link, evidence.ErrInvalid
		}
		link, err = w.Resume(ctx, args[1], version)
	case len(args) == 2 && args[0] == "research-approval":
		b, e := op.ConsoleBinding(ctx)
		if e != nil {
			return link, e
		}
		link, err = op.ResearchHandoff(ctx, b, args[1], true)
	default:
		return link, errors.New(usage)
	}
	return link, err
}

func researchCommand(ctx context.Context, a store.Archive, accounts store.Accounts, args []string) error {
	j := research.Journal{Pool: a.Pool, Account: accounts.AccountID}
	if len(args) == 2 {
		read, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var r research.Run
		var err error
		switch args[0] {
		case "research-report":
			r, err := j.Read(read, args[1])
			if err != nil {
				return err
			}
			report, err := record.BuildReport(read, a, accounts, r)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(report)
		case "research-run":
			r, err = j.Read(read, args[1])
		case "cancel-research":
			r, err = j.Cancel(read, args[1])
		default:
			return errors.New(usage)
		}
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(r)
	}
	if (args[0] != "run-research" && args[0] != "run-dual-research") || len(args) != 5 {
		return errors.New(usage)
	}
	scope, err := researchInput(args[1], tools.ReadScope)
	if err != nil {
		return err
	}
	policy, err := researchInput(args[2], research.ReadPolicy)
	if err != nil {
		return err
	}
	fixture, err := researchInput(args[3], research.ReadModelFixture)
	if err != nil {
		return err
	}
	if fixture.Dual() != (args[0] == "run-dual-research") {
		return errors.New("MODEL_FIXTURE_WORKFLOW_MISMATCH")
	}
	r, err := research.RunFixture(ctx, a, accounts, scope, policy, fixture, args[4])
	if r.ID != "" {
		if outErr := json.NewEncoder(os.Stdout).Encode(r); outErr != nil {
			return outErr
		}
	}
	return err
}

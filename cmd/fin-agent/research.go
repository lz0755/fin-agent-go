package main

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func researchInput[T any](path string, read func(io.Reader) (T, error)) (T, error) {
	f, err := os.Open(path)
	if err != nil {
		var zero T
		return zero, err
	}
	value, err := read(f)
	return value, errors.Join(err, f.Close())
}
func researchCommand(ctx context.Context, a store.Archive, accounts store.Accounts, args []string) error {
	j := research.Journal{Pool: a.Pool, Account: accounts.AccountID}
	if len(args) == 2 {
		read, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var r research.Run
		var err error
		switch args[0] {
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
		return output(r)
	}
	if args[0] != "run-research" || len(args) != 5 {
		return errors.New(usage)
	}
	scope, err := researchScopeFile(args[1])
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
	r, err := research.RunFixture(ctx, a, accounts, scope, policy, fixture, args[4])
	if r.ID != "" {
		if outErr := output(r); outErr != nil {
			return outErr
		}
	}
	return err
}

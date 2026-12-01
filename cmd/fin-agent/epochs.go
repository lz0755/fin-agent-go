package main

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/replayclient"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func riskOperator(a store.Accounts, owner, socket, dir string) store.RiskResumer {
	return store.RiskResumer{Accounts: a, Owner: owner, RuntimeDir: dir, Reader: func(scope broker.Scope) (store.ReplayInventoryReader, error) {
		return replayclient.Dial(socket, scope)
	}}
}

func epochCommand(ctx context.Context, a store.Accounts, owner string, args []string) error {
	if a.Mode != config.Replay || !config.ValidIdentifier(owner) {
		return evidence.ErrScope
	}
	dial := func(socket string, epoch int64) (*replayclient.Client, error) {
		return replayclient.Dial(socket, broker.Scope{Venue: a.Mode.Venue(), AccountID: a.AccountID, Epoch: epoch})
	}
	var out any
	var err error
	switch {
	case args[0] == "import-replay-quotes" && len(args) == 2:
		var quotes []evidence.Quote
		if err := loadJSON(args[1], &quotes); err != nil {
			return err
		}
		if err := (store.Archive{Pool: a.Pool, Mode: a.Mode}).SaveQuotes(ctx, quotes, time.Now().UnixMilli()); err != nil {
			return err
		}
		return output(map[string]int{"observations": len(quotes)})
	case args[0] == "observe-replay" && len(args) == 2:
		current, err := a.Current(ctx)
		if err != nil {
			return err
		}
		reader, err := dial(args[1], current.Epoch)
		if err != nil {
			return err
		}
		state, err := a.ObserveReplay(ctx, reader)
		if err != nil {
			return err
		}
		return output(state)
	case args[0] == "begin-epoch-reset" && len(args) == 3:
		out, err = a.BeginEpochReset(ctx, args[1], owner, args[2])
	case args[0] == "epoch-status" && len(args) == 2:
		out, err = a.EpochStatus(ctx, owner, args[1])
	case args[0] == "epoch-audit" && (len(args) == 3 || len(args) == 4):
		epoch, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || epoch < 1 {
			return evidence.ErrInvalid
		}
		var after int64
		if len(args) == 4 {
			after, err = strconv.ParseInt(args[3], 10, 64)
			if err != nil || after < 0 {
				return evidence.ErrInvalid
			}
		}
		page, err := a.EpochAudit(ctx, owner, epoch, args[2], after)
		if err != nil {
			return err
		}
		return output(page)
	case args[0] == "review-epoch-reset" && len(args) == 5 || args[0] == "confirm-epoch-reset" && len(args) == 6:
		r, err := a.EpochStatus(ctx, owner, args[2])
		if err != nil {
			return err
		}
		var old store.ReplayReadClient
		if args[3] != "-" {
			old, err = dial(args[3], r.Previous)
			if err != nil {
				return err
			}
		}
		next, err := dial(args[4], r.Next)
		if err != nil {
			return err
		}
		if len(args) == 6 {
			r, err = a.ConfirmEpochReset(ctx, args[1], owner, args[2], args[5], old, next)
		} else {
			r, err = a.ReviewEpochReset(ctx, args[1], owner, args[2], old, next)
		}
		if err != nil {
			return err
		}
		return output(r)
	default:
		return errors.New(usage)
	}
	if err != nil {
		return err
	}
	return output(out)
}

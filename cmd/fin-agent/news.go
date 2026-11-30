package main

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"os"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func researchScopeFile(path string) (tools.Scope, error) {
	f, err := os.Open(path)
	if err != nil {
		return tools.Scope{}, err
	}
	scope, err := tools.ReadScope(f)
	return scope, errors.Join(err, f.Close())
}

func citationInput(path string, out any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	const limit = 32 << 10
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return err
	}
	if len(b) > limit || !jsontext.Value(b).IsValid() || jsonv2.Unmarshal(b, out, jsonv2.RejectUnknownMembers(true)) != nil {
		return evidence.ErrInvalid
	}
	return nil
}

func newsCommand(ctx context.Context, a store.Archive, accounts store.Accounts, args []string) error {
	switch {
	case args[0] == "import-news-recording" && len(args) == 3:
		origin, err := config.Load(args[1])
		if err != nil {
			return err
		}
		if origin.Mode != config.Testnet {
			return evidence.ErrScope
		}
		sourceDSN := os.Getenv("FIN_NEWS_SOURCE_DATABASE_URL")
		if sourceDSN == "" {
			return errors.New("FIN_NEWS_SOURCE_DATABASE_URL required")
		}
		pool, err := store.Open(ctx, sourceDSN, true)
		if err != nil {
			return err
		}
		defer pool.Close()
		meta, err := a.ImportNewsRecording(ctx, store.Archive{Pool: pool, Dir: origin.SnapshotDir, Mode: origin.Mode}, args[2])
		if err != nil {
			return err
		}
		return output(meta)
	case args[0] == "verify-news-citations" && len(args) == 4:
		scope, err := researchScopeFile(args[1])
		if err != nil {
			return err
		}
		var receipts []tools.NewsReceipt
		var refs []tools.NewsCitation
		if err = citationInput(args[2], &receipts); err != nil {
			return err
		}
		if err = citationInput(args[3], &refs); err != nil {
			return err
		}
		result, err := tools.VerifyNewsCitations(ctx, a, accounts, scope, receipts, refs)
		if err != nil {
			return err
		}
		return output(result)
	default:
		return errors.New(usage)
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/lz0755/fin-agent-go/internal/api"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/replayclient"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

const usage = "fin-agent [-config FILE] migrate | import-fixture FILE | account | serve | reconciliation | fills | orders | request-cancel INTENT_ID KEY | run-replay-sender SOCKET RUNTIME_DIR | reconcile-replay SOCKET RUNTIME_DIR [--process-cancels] | retain-replay POLICY [--apply NEW_BUNDLE] | backup-replay BUNDLE | restore-replay BUNDLE RUNTIME_DIR | review-restored-replay SOCKET RUNTIME_DIR | recovery-status RUNTIME_DIR | begin-epoch-reset DIR KEY | epoch-status KEY | review-epoch-reset DIR KEY OLD_SOCKET NEW_SOCKET | confirm-epoch-reset DIR KEY OLD_SOCKET NEW_SOCKET HASH | epoch-audit EPOCH KIND [AFTER] | serve-operator SOCKET RUNTIME_DIR | reconcile-risk-baseline SOCKET RUNTIME_DIR | review-risk-resume SOCKET RUNTIME_DIR | resume-risk SOCKET RUNTIME_DIR KEY HASH | risk-resume-status KEY | observe-replay SOCKET | import-replay-quotes FILE | run-research BINDINGS BUDGET MODEL_FIXTURE SOCKET | run-dual-research BINDINGS BUDGET ROLE_FIXTURE SOCKET | research-run RUN_ID | research-report RUN_ID | cancel-research RUN_ID | prepare-research-approval RUN_ID USDT RUNTIME_DIR | research-approval RUN_ID | resume-research-approval PROPOSAL_ID VERSION RUNTIME_DIR | serve-research-mcp BINDINGS SOCKET | import-news-recording SOURCE_CONFIG SNAPSHOT_ID | verify-news-citations BINDINGS RECEIPTS REFERENCES | compute-indicators SOCKET JOB_ID DATASET_ID | capture-market | capture-account [--reconciled] | capture-news QUERY"

func output(value any) error { return json.NewEncoder(os.Stdout).Encode(value) }

func serve(ctx context.Context, c config.Config, h http.Handler, writeTimeout time.Duration) error {
	server := &http.Server{Addr: c.Listen, Handler: h, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: writeTimeout, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		grace, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(grace)
	}
}
func loadJSON(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, evidence.MaxBytes+1))
	if err != nil {
		return err
	}
	if len(b) > evidence.MaxBytes {
		return evidence.ErrInvalid
	}
	return config.Decode(b, value)
}

func capture(ctx context.Context, c config.Config, a store.Archive, accounts store.Accounts, args []string) error {
	if c.Mode != config.Testnet {
		return errors.New("external capture requires integration_testnet mode")
	}
	switch {
	case len(args) == 1 && args[0] == "capture-market":
		client := broker.New("", "")
		markets, err := client.Markets(ctx)
		if err != nil {
			return err
		}
		ids := map[string]string{}
		asOf := time.Now().UnixMilli()
		for _, market := range markets {
			d, err := client.ClosedBars(ctx, market.Symbol, asOf, 48)
			if err != nil {
				return err
			}
			m, err := a.SaveDataset(ctx, d)
			if err != nil {
				return err
			}
			ids[market.Symbol] = m.ID
		}
		quotes, err := client.Quotes(ctx)
		if err != nil {
			return err
		}
		if err = a.SaveQuotes(ctx, quotes, time.Now().UnixMilli()); err != nil {
			return err
		}
		return output(ids)
	case args[0] == "capture-account" && (len(args) == 1 || len(args) == 2 && args[1] == "--reconciled"):
		client := broker.New(os.Getenv("FIN_TESTNET_API_KEY"), os.Getenv("FIN_TESTNET_API_SECRET"))
		s, err := client.Account(ctx, c.AccountID)
		if err != nil {
			return err
		}
		if err = accounts.Record(ctx, s, time.Now().UnixMilli(), len(args) == 2); err != nil {
			return err
		}
		return output(map[string]any{"account_id": c.AccountID, "observed_at": s.ObservedAt})
	case len(args) == 2 && args[0] == "capture-news":
		n, err := evidence.CaptureNews(ctx, os.Getenv("FIN_TAVILY_KEY"), args[1])
		if err != nil {
			return err
		}
		m, err := a.SaveNews(ctx, n)
		if err != nil {
			return err
		}
		return output(m)
	default:
		return errors.New(usage)
	}
}

func run() error {
	path := flag.String("config", "deploy/replay.json", "server-owned configuration")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		return errors.New(usage)
	}
	// Keep Eino's runtime and its diagnostics in the research worker. Exec
	// preserves the CLI process ID and forwards signals without a proxy.
	switch args[0] {
	case "run-research", "run-dual-research", "research-run", "research-report", "cancel-research", "prepare-research-approval", "research-approval", "resume-research-approval":
		self, err := os.Executable()
		if err != nil {
			return err
		}
		worker := filepath.Join(filepath.Dir(self), "fin-research-worker")
		return syscall.Exec(worker, append([]string{worker, "-config", *path}, args...), os.Environ())
	}
	c, err := config.Load(*path)
	if err != nil {
		return err
	}
	switch args[0] {
	case "serve-research-mcp", "import-news-recording", "verify-news-citations", "compute-indicators", "serve-operator", "reconcile-risk-baseline", "review-risk-resume", "resume-risk", "risk-resume-status", "begin-epoch-reset", "review-epoch-reset", "confirm-epoch-reset", "epoch-status", "epoch-audit", "observe-replay", "import-replay-quotes", "run-replay-sender", "reconcile-replay", "reconciliation", "fills", "orders", "request-cancel", "retain-replay", "backup-replay", "restore-replay", "review-restored-replay", "recovery-status":
		if c.Mode != config.Replay {
			return evidence.ErrScope
		}
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(root, 30*time.Second)
	defer cancel()
	pool, err := store.Open(ctx, os.Getenv("FIN_DATABASE_URL"), c.Mode == config.Replay)
	if err != nil {
		return err
	}
	defer pool.Close()
	a := store.Archive{Pool: pool, Dir: c.SnapshotDir, Mode: c.Mode}
	accounts := store.Accounts{Pool: pool, Mode: c.Mode, AccountID: c.AccountID}
	switch args[0] {
	case "import-news-recording", "verify-news-citations":
		return newsCommand(ctx, a, accounts, args)
	case "begin-epoch-reset", "review-epoch-reset", "confirm-epoch-reset", "epoch-status", "epoch-audit", "observe-replay", "import-replay-quotes":
		return epochCommand(ctx, accounts, c.OwnerID, args)
	}
	switch {
	case len(args) == 3 && args[0] == "serve-research-mcp":
		scope, err := researchScopeFile(args[1])
		if err != nil {
			return err
		}
		server, err := tools.NewServer(a, accounts, scope, args[2])
		if err != nil {
			return err
		}
		h, err := api.ResearchMCPHandler(server, os.Getenv("FIN_MCP_TOKEN"))
		if err != nil {
			return err
		}
		return serve(root, c, h, tools.ComputeTimeout+10*time.Second)
	case len(args) == 4 && args[0] == "compute-indicators":
		r, err := computeclient.Calculate(root, args[1], a, args[2], args[3])
		if err != nil {
			return err
		}
		return output(r)
	case args[0] == "retain-replay" && (len(args) == 2 || len(args) == 4 && args[2] == "--apply" && args[3] != ""):
		var policy store.RetentionPolicy
		if err := loadJSON(args[1], &policy); err != nil {
			return err
		}
		dest := ""
		if len(args) == 4 {
			dest = args[3]
		}
		report, err := a.RetainReplay(root, c.AccountID, policy, dest)
		if err != nil {
			return err
		}
		return output(report)
	case len(args) == 2 && args[0] == "backup-replay":
		m, err := a.BackupReplay(root, c.AccountID, args[1])
		if err != nil {
			return err
		}
		return output(m)
	case len(args) == 3 && args[0] == "restore-replay":
		r, err := a.RestoreReplay(root, c.AccountID, args[1], args[2])
		if r.Required {
			if e := output(r); e != nil {
				return e
			}
		}
		return err
	case len(args) == 2 && args[0] == "recovery-status":
		state, err := accounts.RecoveryStatus(ctx, args[1])
		if err != nil {
			return err
		}
		return output(state)
	case len(args) == 3 && args[0] == "review-restored-replay":
		state, err := accounts.RestoreStatus(ctx)
		if err != nil {
			return err
		}
		if state == nil || state.Phase != "ISOLATED" {
			return store.ErrRestoreIncomplete
		}
		reader, err := replayclient.Dial(args[1], broker.Scope{Venue: c.Mode.Venue(), AccountID: c.AccountID, Epoch: state.Epoch})
		if err != nil {
			return err
		}
		r, err := store.ReviewRestoredReplay(ctx, accounts, args[2], reader)
		if err != nil {
			return err
		}
		if err = output(r); err != nil {
			return err
		}
		switch r.Check.Result {
		case "CONSISTENT", "FILLS_RECONCILED", "ORDERS_RECONCILED":
			return nil
		}
		return store.ErrRestoreIncomplete
	case len(args) == 1 && args[0] == "migrate":
		return store.Migrate(ctx, pool)
	case len(args) == 3 && args[0] == "reconcile-risk-baseline":
		v, err := riskOperator(accounts, c.OwnerID, args[1], args[2]).ReconcileBaseline(ctx)
		if err != nil {
			return err
		}
		return output(v)
	case len(args) == 3 && args[0] == "review-risk-resume":
		v, err := riskOperator(accounts, c.OwnerID, args[1], args[2]).Review(ctx)
		if err != nil {
			return err
		}
		return output(v)
	case len(args) == 5 && args[0] == "resume-risk":
		v, err := riskOperator(accounts, c.OwnerID, args[1], args[2]).Confirm(ctx, args[3], args[4])
		if err != nil {
			return err
		}
		return output(v)
	case len(args) == 2 && args[0] == "risk-resume-status":
		v, err := (store.RiskResumer{Accounts: accounts, Owner: c.OwnerID}).Status(ctx, args[1])
		if err != nil {
			return err
		}
		return output(v)
	case len(args) == 1 && args[0] == "serve" || len(args) == 3 && args[0] == "serve-operator":
		srv := api.Server{Archive: a, Accounts: accounts, Logger: slog.New(slog.NewJSONHandler(os.Stderr, nil))}
		var h http.Handler
		if args[0] == "serve-operator" {
			srv.ResearchAction = researchOperator(*path, args[2])
			h, err = srv.OperatorHandler(os.Getenv("FIN_API_TOKEN"), os.Getenv("FIN_OPERATOR_TOKEN"), riskOperator(accounts, c.OwnerID, args[1], args[2]))
		} else {
			h, err = srv.Handler(os.Getenv("FIN_API_TOKEN"))
		}
		if err != nil {
			return err
		}
		return serve(root, c, h, 8*time.Second)
	case len(args) == 1 && args[0] == "orders":
		r, err := accounts.Orders(ctx)
		if err != nil {
			return err
		}
		return output(r)
	case len(args) == 3 && args[0] == "request-cancel":
		if !config.ValidIdentifier(c.OwnerID) {
			return errors.New("request-cancel requires server configuration owner_id")
		}
		id, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || id < 1 {
			return evidence.ErrInvalid
		}
		account, err := accounts.Current(ctx)
		if err != nil {
			return err
		}
		r, err := (store.Proposals{Pool: pool}).RequestReplayCancel(ctx, proposal.Binding{OwnerID: c.OwnerID, AccountID: c.AccountID, Environment: c.Mode, Epoch: account.Epoch}, id, args[2])
		if err != nil {
			return err
		}
		return output(r)
	case len(args) == 1 && args[0] == "fills":
		r, err := accounts.Fills(ctx)
		if err != nil {
			return err
		}
		return output(r)
	case len(args) == 1 && args[0] == "reconciliation":
		report, err := accounts.Reconciliation(ctx)
		if err != nil {
			return err
		}
		return output(report)
	case args[0] == "run-replay-sender" && len(args) == 3,
		args[0] == "reconcile-replay" && (len(args) == 3 || len(args) == 4 && args[3] == "--process-cancels"):
		account, err := accounts.Current(ctx)
		if err != nil {
			return err
		}
		reader, err := replayclient.Dial(args[1], broker.Scope{Venue: c.Mode.Venue(), AccountID: c.AccountID, Epoch: account.Epoch})
		if err != nil {
			return err
		}
		if args[0] == "run-replay-sender" {
			sender, err := store.OpenReplaySender(ctx, store.ReplaySenderConfig{Accounts: accounts, RuntimeDir: args[2], Rules: proposal.ReplayRules}, reader)
			if err != nil {
				return err
			}
			defer sender.Close()
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				if err = sender.ProcessReplay(root); err != nil {
					if errors.Is(err, context.Canceled) && root.Err() != nil {
						return nil
					}
					return err
				}
				select {
				case <-root.Done():
					return nil
				case <-ticker.C:
				}
			}
		}
		if len(args) == 4 {
			err = store.RunReplayCancels(root, accounts, args[2], reader)
		} else {
			err = store.RunReplayReads(root, accounts, args[2], reader)
		}
		if errors.Is(err, context.Canceled) && root.Err() != nil {
			return nil
		}
		return err
	case len(args) == 2 && args[0] == "import-fixture":
		if c.Mode != config.Replay {
			return evidence.ErrScope
		}
		var f store.Fixture
		if err = loadJSON(args[1], &f); err != nil {
			return err
		}
		r, err := a.Import(ctx, accounts, f)
		if err != nil {
			return err
		}
		return output(r)
	case len(args) == 1 && args[0] == "account":
		r, err := accounts.Current(ctx)
		if err != nil {
			return err
		}
		if c.Mode == config.Testnet {
			if _, err = r.Snapshot.Value(c.Mode, time.Now().UnixMilli()); err != nil {
				return err
			}
		}
		return output(r)
	case args[0] == "capture-market" || args[0] == "capture-account" || args[0] == "capture-news":
		return capture(ctx, c, a, accounts, args)
	default:
		return fmt.Errorf("unknown command or arguments; usage: %s", usage)
	}
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

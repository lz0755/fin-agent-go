// replay-demo runs a temporary demo or reopens only an existing fixture venue.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/replayclient"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

// Only this temporary replay launcher prints outbound calls for the demo ledger.
type demoOrderClient struct{ *replayclient.Client }

func (c demoOrderClient) Submit(ctx context.Context, order broker.LimitOrder) (broker.ExternalOrder, error) {
	fmt.Fprintf(os.Stderr, "replay_sender submit client_order_id=%s symbol=%s\n", order.ClientOrderID, order.Symbol)
	return c.Client.Submit(ctx, order)
}

func (c demoOrderClient) Cancel(ctx context.Context, ref broker.OrderRef) (broker.ExternalOrder, error) {
	fmt.Fprintf(os.Stderr, "replay_sender cancel order_id=%d symbol=%s\n", ref.OrderID, ref.Symbol)
	return c.Client.Cancel(ctx, ref)
}

func quotes(at int64) []evidence.Quote {
	var out []evidence.Quote
	for _, symbol := range []string{"BTCUSDT", "ETHUSDT"} {
		out = append(out, evidence.Quote{Symbol: symbol, Venue: config.Replay.Venue(), Bid: "99.9", Ask: "100.1", BidQty: "10", AskQty: "10", SourceTime: at, ReceivedAt: at})
	}
	return out
}

func run(ctx context.Context, args []string) error {
	venueOnly := len(args) == 3 && args[2] == "--serve-existing-venue"
	if (len(args) != 3 && (len(args) != 4 || args[3] != "--research")) || !filepath.IsAbs(args[1]) || (!venueOnly && !filepath.IsAbs(args[2])) {
		return errors.New("usage: replay-demo CONFIG ABSOLUTE_SOCKET (RUNTIME_DIR [--research] | --serve-existing-venue)")
	}
	c, err := config.Load(args[0])
	if err != nil {
		return err
	}
	if c.Mode != config.Replay {
		return evidence.ErrScope
	}
	db, err := store.Open(ctx, os.Getenv("FIN_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer db.Close()
	venueDB, err := store.Open(ctx, os.Getenv("FIN_FAKE_BROKER_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer venueDB.Close()
	var venueName, appName string
	if err = venueDB.QueryRow(ctx, "SELECT current_database()").Scan(&venueName); err != nil {
		return err
	}
	if err = db.QueryRow(ctx, "SELECT current_database()").Scan(&appName); err != nil {
		return err
	}
	if venueName != "fixture_exchange" || appName == venueName || appName == "postgres" || appName == "template1" {
		return errors.New("demo requires a separate application database and fixture_exchange")
	}
	accounts := store.Accounts{Pool: db, Mode: c.Mode, AccountID: c.AccountID}
	if venueOnly {
		state, err := accounts.Current(ctx)
		if err != nil {
			return err
		}
		book, err := fakebroker.Reopen(ctx, venueDB, broker.Scope{Venue: c.Mode.Venue(), AccountID: c.AccountID, Epoch: state.Epoch})
		if err != nil {
			return err
		}
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: args[1], Net: "unix"})
		if err != nil {
			return err
		}
		defer listener.Close()
		stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
		defer stop()
		return book.Serve(listener)
	}
	var empty bool
	if err = db.QueryRow(ctx, "SELECT NOT EXISTS(SELECT 1 FROM pg_class WHERE relnamespace='public'::regnamespace) AND NOT EXISTS(SELECT 1 FROM pg_type WHERE typnamespace='public'::regnamespace)").Scan(&empty); err != nil {
		return err
	}
	if !empty {
		return errors.New("start the demo with a new empty application database")
	}
	if err = store.Migrate(ctx, db); err != nil {
		return err
	}
	at := time.Now().UnixMilli()
	balances := []ledger.Balance{{Asset: "USDT", Free: "900", Locked: "0"}, {Asset: "BTC", Free: "1", Locked: "0"}}
	archive := store.Archive{Pool: db, Mode: c.Mode, Dir: c.SnapshotDir}
	prices := quotes(at)
	if len(args) == 4 {
		raw, err := os.ReadFile("evals/fixtures/replay-v1.json")
		if err != nil {
			return err
		}
		var historical store.Fixture
		if err = config.Decode(raw, &historical); err != nil {
			return err
		}
		if _, err = archive.Import(ctx, accounts, historical); err != nil {
			return err
		}
		// The independent venue starts with a fresh portfolio. Historical
		// positions and open orders belong solely to the research snapshot.
		balances = []ledger.Balance{{Asset: "USDT", Free: "50000", Locked: "0"}, {Asset: "BTC", Free: "0.1", Locked: "0"}}
		prices = historical.Account.Quotes
	}
	refreshAt := func(at int64) []evidence.Quote {
		for i := range prices {
			prices[i].SourceTime = at
			prices[i].ReceivedAt = at
		}
		return prices
	}
	initial := ledger.Snapshot{Schema: "account/v1", Venue: c.Mode.Venue(), ObservedAt: at, Balances: balances, OpenOrders: []ledger.Order{}, Quotes: refreshAt(at)}
	if err = accounts.Record(ctx, initial, at, false); err != nil {
		return err
	}
	state, err := accounts.Current(ctx)
	if err != nil {
		return err
	}
	scope := broker.Scope{Venue: c.Mode.Venue(), AccountID: c.AccountID, Epoch: state.Epoch}
	book, err := fakebroker.Open(ctx, venueDB, scope, fakebroker.Script{})
	if err != nil {
		return err
	}
	if err = book.SetOpeningBalances(ctx, balances); err != nil {
		return err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: args[1], Net: "unix"})
	if err != nil {
		return err
	}
	defer listener.Close()
	serveDone := make(chan error, 1)
	go func() { serveDone <- book.Serve(listener) }()
	client, err := replayclient.Dial(args[1], scope)
	if err != nil {
		return err
	}
	worker, err := store.OpenReplaySender(ctx, store.ReplaySenderConfig{Accounts: accounts, RuntimeDir: args[2], Rules: proposal.ReplayRules}, demoOrderClient{client})
	if err != nil {
		return err
	}
	defer worker.Close()
	if state.Baseline == nil {
		// Importing historical research can leave today's new demo account without
		// a baseline. Use the sender's persisted check against the independent
		// venue, bound to this exact opening observation, before recording one.
		report, err := accounts.Reconciliation(ctx)
		if err != nil {
			return err
		}
		check := report.Startup
		if report.Epoch != state.Epoch || check == nil || check.Result != "CONSISTENT" ||
			check.SnapshotAt != state.Snapshot.ObservedAt || check.PortfolioVersion != state.Version {
			return store.ErrStartupReconciliation
		}
		if err := accounts.RecordForEpoch(ctx, state.Epoch, state.Snapshot, time.Now().UnixMilli(), true); err != nil {
			return err
		}
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-serveDone:
			return err
		case <-ticker.C:
		}
		at = time.Now().UnixMilli()
		if err = archive.SaveQuotes(ctx, refreshAt(at), at); err != nil {
			return err
		}
		if _, err = accounts.ObserveReplay(ctx, client); err != nil {
			return err
		}
		if err = worker.ProcessReplay(ctx); err != nil {
			return err
		}
	}
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

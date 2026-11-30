package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func run() error {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "compute-indicators" {
		if len(args) != 3 {
			return fmt.Errorf("usage: capability compute-indicators CONFIG DATASET_ID")
		}
		root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		ctx, cancel := context.WithTimeout(root, 30*time.Second)
		defer cancel()
		return probeIndicators(ctx, args[1], args[2], os.Stdout)
	}
	if len(args) > 0 && args[0] == "preview-proposal" {
		if len(args) != 2 {
			return fmt.Errorf("usage: capability preview-proposal FIXTURE.json")
		}
		return previewProposal(args[1], os.Stdout)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := store.Open(ctx, os.Getenv("FIN_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer pool.Close()
	r, err := research.RunProbe(ctx, research.Checkpoints{Pool: pool}, args)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(r)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

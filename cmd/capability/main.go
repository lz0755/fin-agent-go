package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/store"
	"os"
	"time"
)

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := store.Open(ctx, os.Getenv("FIN_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer pool.Close()
	r, err := research.RunProbe(ctx, research.Checkpoints{Pool: pool}, os.Args[1:])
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

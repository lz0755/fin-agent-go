package main

import (
	"context"
	"encoding/json"
	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"io"
	"os"
)

func probeIndicators(ctx context.Context, configPath, id string, output io.Writer) error {
	if !evidence.DigestPattern.MatchString(id) {
		return evidence.ErrInvalid
	}
	c, err := config.Load(configPath)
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
	archive := store.Archive{Pool: db, Dir: c.SnapshotDir, Mode: c.Mode}
	engine, err := compute.InstalledEngine(ctx)
	if err != nil {
		return err
	}
	defer engine.Close()
	result, err := compute.NewService(archive, engine).ArchiveProbe(ctx, id)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

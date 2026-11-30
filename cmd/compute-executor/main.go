// Command compute-executor serves fixed archive calculations on a private local Unix socket.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func listen(dir string) (*net.UnixListener, error) {
	var err error
	path := filepath.Join(dir, "executor.sock")
	if info, statErr := os.Lstat(path); statErr == nil {
		if info.Mode()&os.ModeSocket == 0 {
			err = errors.New("occupied compute socket path")
			return nil, err
		}
		conn, dialErr := net.DialTimeout("unix", path, time.Second)
		if conn != nil {
			conn.Close()
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			err = errors.New("occupied compute socket")
			return nil, err
		}
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		err = statErr
		return nil, err
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

func run() error {
	cfg := flag.String("config", "deploy/replay.json", "server-owned replay configuration")
	dir := flag.String("runtime-dir", "./var/replay/compute", "private directory for the worker socket")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected compute-executor arguments")
	}
	c, err := config.Load(*cfg)
	if err != nil {
		return err
	}
	if c.Mode != config.Replay {
		return evidence.ErrScope
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := store.Open(setup, os.Getenv("FIN_DATABASE_URL"), true)
	if err != nil {
		return err
	}
	defer db.Close()
	engine, err := compute.InstalledEngine(setup)
	if err != nil {
		return err
	}
	defer engine.Close()
	archive := store.Archive{Pool: db, Mode: c.Mode, Dir: c.SnapshotDir}
	service, err := compute.OpenService(ctx, archive, engine, *dir)
	if err != nil {
		return err
	}
	defer service.Close()
	l, err := listen(*dir)
	if err != nil {
		return err
	}
	defer l.Close()
	server := &http.Server{Handler: service, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 75 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			l.Close()
		case <-done:
		}
	}()
	err = server.Serve(l)
	close(done)
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancelShutdown()
	shutdownErr := server.Shutdown(shutdown)
	if ctx.Err() == nil {
		return errors.Join(err, shutdownErr)
	}
	return shutdownErr
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

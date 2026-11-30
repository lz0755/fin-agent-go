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

func listen(dir string) (*net.UnixListener, func(), error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, nil, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.IsDir() || info.Mode().Perm()&0077 != 0 || st.Uid != uint32(os.Geteuid()) {
		return nil, nil, errors.New("compute runtime directory must be private and owned by this user")
	}
	lock, err := os.Open(dir)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			lock.Close()
		}
	}()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, nil, err
	}
	path := filepath.Join(dir, "executor.sock")
	if info, statErr := os.Lstat(path); statErr == nil {
		if info.Mode()&os.ModeSocket == 0 {
			err = errors.New("occupied compute socket path")
			return nil, nil, err
		}
		conn, dialErr := net.DialTimeout("unix", path, time.Second)
		if conn != nil {
			conn.Close()
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			err = errors.New("occupied compute socket")
			return nil, nil, err
		}
		if err = os.Remove(path); err != nil {
			return nil, nil, err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		err = statErr
		return nil, nil, err
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, nil, err
	}
	if err = os.Chmod(path, 0600); err != nil {
		l.Close()
		return nil, nil, err
	}
	return l, func() { l.Close(); lock.Close() }, nil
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
	l, closeListener, err := listen(*dir)
	if err != nil {
		return err
	}
	defer closeListener()
	archive := store.Archive{Pool: db, Mode: c.Mode, Dir: c.SnapshotDir}
	server := &http.Server{Handler: compute.NewService(archive, engine), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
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

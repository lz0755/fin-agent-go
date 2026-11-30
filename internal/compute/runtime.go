package compute

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type running struct {
	run    string
	cancel context.CancelCauseFunc
}

type Service struct {
	archive   store.Archive
	engine    *Engine
	dir       string
	owner     string
	lock      *os.File
	slots     chan struct{}
	mu        sync.Mutex
	active    map[string]running
	closing   bool
	jobs      sync.WaitGroup
	closeOnce sync.Once
	blocked   atomic.Bool
	stop      context.CancelFunc
	done      chan struct{}
}

// OpenService holds the runtime directory lock through recovery, serving and shutdown.
// A stable canonical directory scopes rows and Docker labels to one local executor.
func OpenService(parent context.Context, a store.Archive, e *Engine, dir string) (*Service, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	st, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	owner, ok := st.Sys().(*syscall.Stat_t)
	if !ok || !st.IsDir() || st.Mode().Perm()&0077 != 0 || owner.Uid != uint32(os.Geteuid()) {
		return nil, errors.New("compute runtime directory must be private and owned by this user")
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	lock, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, err
	}
	inputs := filepath.Join(dir, "inputs")
	if err = os.MkdirAll(inputs, 0700); err != nil {
		lock.Close()
		return nil, err
	}
	st, err = os.Lstat(inputs)
	if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		lock.Close()
		return nil, errors.New("invalid compute inputs directory")
	}
	ctx, cancel := context.WithCancel(parent)
	s := &Service{archive: a, engine: e, dir: inputs, owner: evidence.Hash([]byte("fin-agent/compute/v1:" + dir)), lock: lock,
		active: make(map[string]running), slots: make(chan struct{}, ConcurrentJobs), stop: cancel, done: make(chan struct{})}
	// A missing migration is a startup error. Recoverable Docker failures keep the
	// status and quarantine endpoints available while new work waits for a clean sweep.
	var ready bool
	schema, stopSchema := context.WithTimeout(ctx, 5*time.Second)
	defer stopSchema()
	if err = a.Pool.QueryRow(schema, `SELECT EXISTS (SELECT FROM information_schema.columns WHERE table_schema='public' AND table_name='calculation_jobs' AND column_name='memory_sample_max_bytes')`).Scan(&ready); err != nil || !ready {
		cancel()
		lock.Close()
		return nil, errors.Join(errors.New("compute journal requires database migration"), err)
	}
	s.reap(ctx)
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.reap(ctx)
			}
		}
	}()
	return s, nil
}

// Retain the lease through cleanup even if HTTP shutdown exhausts its own deadline.
func (s *Service) Close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		for _, r := range s.active {
			r.cancel(ErrCancelled)
		}
		s.mu.Unlock()
		s.stop()
		<-s.done
		s.jobs.Wait()
		s.lock.Close()
	})
}

func (s *Service) register(job, run string, cancel context.CancelCauseFunc) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, ErrQuarantine
	}
	if _, ok := s.active[job]; ok {
		return nil, ErrDuplicate
	}
	s.active[job] = running{run, cancel}
	s.jobs.Add(1)
	return func() { s.mu.Lock(); delete(s.active, job); s.mu.Unlock(); s.jobs.Done() }, nil
}
func (s *Service) signal(job, run string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.active[job]; ok && r.run == run {
		r.cancel(ErrCancelled)
	}
}
func (s *Service) isLive(run string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.active {
		if r.run == run {
			return true
		}
	}
	return false
}
func (s *Service) reserve(ctx context.Context) (func(), error) {
	timer := time.NewTimer(QueueTimeout)
	defer timer.Stop()
	select {
	case s.slots <- struct{}{}:
		return func() { <-s.slots }, nil
	case <-timer.C:
		return nil, ErrQueue
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, ErrQueue
		}
		return nil, context.Cause(ctx)
	}
}
func (s *Service) reap(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	pass, stop := context.WithTimeout(ctx, 20*time.Second)
	err := s.recover(pass)
	stop()
	if ctx.Err() != nil {
		return
	}
	previous := s.blocked.Swap(err != nil)
	if !previous && err != nil {
		slog.Warn("compute recovery pending", "code", ErrQuarantine.Error())
	}
}

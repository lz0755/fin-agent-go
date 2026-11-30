package compute

import (
	"context"
	"crypto/rand"
	jsonv2 "encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type Result struct {
	JobID      string              `json:"job_id"`
	Indicators analysis.Indicators `json:"indicators"`
}

type Service struct {
	archive store.Archive
	engine  *Engine
	slots   chan struct{}
	mu      sync.Mutex
	active  map[string]bool
}

func NewService(archive store.Archive, engine *Engine) *Service {
	return &Service{archive: archive, engine: engine, slots: make(chan struct{}, ConcurrentJobs), active: make(map[string]bool)}
}

func (s *Service) reserve(ctx context.Context, id string) (func(), error) {
	s.mu.Lock()
	if s.active[id] {
		s.mu.Unlock()
		return nil, ErrDuplicate
	}
	s.active[id] = true
	s.mu.Unlock()
	forget := func() { s.mu.Lock(); delete(s.active, id); s.mu.Unlock() }
	timer := time.NewTimer(QueueTimeout)
	defer timer.Stop()
	select {
	case s.slots <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.slots
			forget()
			return nil, err
		}
		return func() { <-s.slots; forget() }, nil
	case <-timer.C:
		forget()
		return nil, ErrQueue
	case <-ctx.Done():
		forget()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, ErrQueue
		}
		return nil, ctx.Err()
	}
}

type snapshot struct {
	id      string
	raw     []byte
	dataset evidence.Dataset
}

func readSnapshot(ctx context.Context, a store.Archive, id string) (snapshot, error) {
	_, raw, err := a.Read(ctx, "dataset", id)
	if err != nil {
		return snapshot{}, err
	}
	var d evidence.Dataset
	if err = jsonv2.Unmarshal(raw, &d, jsonv2.RejectUnknownMembers(true)); err != nil {
		return snapshot{}, evidence.ErrCorrupt
	}
	return snapshot{id, raw, d}, nil
}

// ArchiveProbe preserves the A16 developer probe's raw JSON byte/hash contract.
// Verify the archive before looking for an image or even requiring the Docker CLI.
func ArchiveProbe(parent context.Context, a store.Archive, id string) (analysis.Indicators, error) {
	ctx, cancel := context.WithTimeout(parent, RunTimeout)
	defer cancel()
	data, err := readSnapshot(ctx, a, id)
	if err != nil {
		return analysis.Indicators{}, err
	}
	engine, err := InstalledEngine(ctx)
	if err != nil {
		return analysis.Indicators{}, err
	}
	defer engine.Close()
	return engine.calculate(ctx, "probe-"+strings.ToLower(rand.Text()), data, false)
}

func (s *Service) Run(parent context.Context, r Request) (result Result, err error) {
	if err = r.validate(); err != nil {
		return Result{}, err
	}
	if !r.Deadline.After(time.Now()) {
		return Result{}, ErrDeadline
	}
	deadline, stop := context.WithDeadline(parent, r.Deadline)
	defer stop()
	release, err := s.reserve(deadline, r.JobID)
	if err != nil {
		return Result{}, err
	}
	defer release()
	ctx, cancel := context.WithTimeout(deadline, RunTimeout)
	defer cancel()
	defer func() {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = errors.Join(ErrDeadline, err)
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			err = errors.Join(context.Canceled, err)
		}
		if err != nil {
			result = Result{}
		}
	}()
	data, err := readSnapshot(ctx, s.archive, r.DatasetID)
	if err != nil {
		return Result{}, err
	}
	indicators, err := s.engine.calculate(ctx, r.JobID, data, true)
	if err != nil {
		return Result{}, err
	}
	return Result{r.JobID, indicators}, nil
}

func (e *Engine) calculate(ctx context.Context, job string, data snapshot, formal bool) (result analysis.Indicators, err error) {
	dir, err := os.MkdirTemp("/tmp", "fin-compute-input-")
	if err != nil {
		return analysis.Indicators{}, err
	}
	defer func() {
		// Preserve the bind source when container removal could not be confirmed.
		if !errors.Is(err, ErrCleanup) {
			if cleanupErr := os.RemoveAll(dir); cleanupErr != nil {
				err = errors.Join(ErrCleanup, err, cleanupErr)
			}
		}
		if err != nil {
			result = analysis.Indicators{}
		}
	}()
	name := "bars.parquet"
	if !formal {
		name = "bars.json"
	}
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return analysis.Indicators{}, err
	}
	inputHash := data.id
	args := []string{data.id, data.dataset.Venue}
	if formal {
		inputHash, err = writeParquet(ctx, f, data.id, data.dataset)
		args = append(args, inputHash)
	} else {
		_, err = f.Write(data.raw)
	}
	if err == nil {
		err = f.Chmod(0444)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return analysis.Indicators{}, err
	}
	out, err := e.run(ctx, job, inputFile{path, "/input/" + name, args}, formal)
	if err != nil {
		return analysis.Indicators{}, err
	}
	return analysis.DecodeMountedIndicators(out, data.id, inputHash, data.dataset)
}

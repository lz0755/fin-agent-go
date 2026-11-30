package compute

import (
	"context"
	"crypto/rand"
	"encoding/json"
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

func (s *Service) Run(ctx context.Context, r Request) (Result, error) {
	if err := r.validate(); err != nil {
		return Result{}, err
	}
	return s.execute(ctx, r, true)
}

// ArchiveProbe preserves the A16 developer probe's raw JSON byte/hash contract.
// Only Run is registered on the private worker socket.
func (s *Service) ArchiveProbe(ctx context.Context, id string) (analysis.Indicators, error) {
	if !evidence.DigestPattern.MatchString(id) {
		return analysis.Indicators{}, evidence.ErrInvalid
	}
	r := Request{JobID: "probe-" + strings.ToLower(rand.Text()), DatasetID: id, ToolID: ToolID, Parameters: map[string]json.RawMessage{}, Deadline: time.Now().Add(RunTimeout)}
	result, err := s.execute(ctx, r, false)
	return result.Indicators, err
}

func (s *Service) execute(parent context.Context, r Request, formal bool) (result Result, err error) {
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
	meta, raw, err := s.archive.Read(ctx, "dataset", r.DatasetID)
	if err != nil {
		return Result{}, err
	}
	var d evidence.Dataset
	if err = jsonv2.Unmarshal(raw, &d, jsonv2.RejectUnknownMembers(true)); err != nil {
		return Result{}, evidence.ErrCorrupt
	}

	dir, err := os.MkdirTemp("/tmp", "fin-compute-input-")
	if err != nil {
		return Result{}, err
	}
	defer func() {
		// Retain a failed-to-remove container's data for the lifecycle reaper.
		if !errors.Is(err, ErrCleanup) {
			err = errors.Join(err, os.RemoveAll(dir))
		}
	}()
	name := "bars.parquet"
	if !formal {
		name = "bars.json"
	}
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return Result{}, err
	}
	inputHash := r.DatasetID
	args := []string{r.DatasetID, meta.Venue}
	if formal {
		inputHash, err = writeParquet(ctx, f, r.DatasetID, d)
		args = append(args, inputHash)
	} else {
		_, err = f.Write(raw)
	}
	if err == nil {
		err = f.Chmod(0444)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return Result{}, err
	}
	out, err := s.engine.run(ctx, r.JobID, inputFile{path, "/input/" + name, args}, formal)
	if err != nil {
		return Result{}, err
	}
	indicators, err := analysis.DecodeMountedIndicators(out, r.DatasetID, inputHash, d)
	if err != nil {
		return Result{}, err
	}
	return Result{r.JobID, indicators}, nil
}

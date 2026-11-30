package compute

import (
	"context"
	"crypto/rand"
	jsonv2 "encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type Result struct {
	JobID      string              `json:"job_id"`
	Indicators analysis.Indicators `json:"indicators"`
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
	return engine.calculate(ctx, "probe-"+strings.ToLower(rand.Text()), data, nil)
}

func (s *Service) Run(parent context.Context, r Request) (Result, error) {
	result, _, err := s.submit(parent, r)
	return result, err
}

// Return an attempt ID only after its queue record has committed.
func (s *Service) submit(parent context.Context, r Request) (Result, string, error) {
	if err := r.validate(); err != nil {
		return Result{}, "", err
	}
	if !r.Deadline.After(time.Now()) {
		return Result{}, "", ErrDeadline
	}
	deadline, stop := context.WithDeadline(parent, r.Deadline)
	defer stop()
	ctx, cancel := context.WithCancelCause(deadline)
	defer cancel(nil)
	a := &attempt{service: s, job: r.JobID, run: newRunID()}
	remove, err := s.register(a.job, a.run, cancel)
	if err != nil {
		return Result{}, "", err
	}
	defer remove()
	if err = a.enqueue(ctx, r); err != nil {
		return Result{}, "", err
	}
	// Hold the slot until the container and input have both been accounted for.
	release, err := s.reserve(ctx)
	if release != nil {
		defer release()
	}
	var result analysis.Indicators
	if err == nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = ErrQueue
		} else {
			result, err = s.execute(ctx, a, r)
		}
	}
	if errors.Is(context.Cause(ctx), ErrCancelled) || errors.Is(ctx.Err(), context.Canceled) {
		err = ErrCancelled
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(err, ErrQueue) {
		err = ErrDeadline
	}
	state, code := "SUCCEEDED", ""
	var value *analysis.Indicators
	if err == nil {
		value = &result
	} else {
		_, code = jobError(err)
		switch {
		case errors.Is(err, ErrDeadline), errors.Is(err, ErrQueue):
			state = "TIMED_OUT"
		case errors.Is(err, ErrCancelled):
			state = "CANCELLED"
		default:
			state = "FAILED"
		}
	}
	actual, finishErr := a.finish(state, code, value)
	if actual == "CANCELLED" {
		err = ErrCancelled
	}
	cleanupErr := s.clean(a)
	if finishErr != nil || cleanupErr != nil {
		s.blocked.Store(true)
	}
	if err = errors.Join(err, finishErr, cleanupErr); err != nil {
		return Result{}, a.run, err
	}
	return Result{r.JobID, result}, a.run, nil
}

func (s *Service) execute(parent context.Context, a *attempt, r Request) (out analysis.Indicators, err error) {
	ctx, cancel := context.WithTimeout(parent, RunTimeout)
	defer cancel()
	defer func() {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			out = analysis.Indicators{}
			err = ErrDeadline
		}
	}()
	if s.blocked.Load() {
		return analysis.Indicators{}, ErrQuarantine
	}
	pending, err := s.pending(ctx)
	if err != nil {
		return analysis.Indicators{}, err
	}
	for _, p := range pending {
		if p.quarantined || (p.planned && !s.isLive(p.run)) {
			return analysis.Indicators{}, ErrQuarantine
		}
	}
	if err = a.update(ctx, "state='PREPARING', preparing_at=clock_timestamp()"); err != nil {
		return analysis.Indicators{}, err
	}
	data, err := readSnapshot(ctx, s.archive, r.DatasetID)
	if err != nil {
		return analysis.Indicators{}, err
	}
	return s.engine.calculate(ctx, r.JobID, data, a)
}

func (e *Engine) calculate(ctx context.Context, job string, data snapshot, a *attempt) (result analysis.Indicators, err error) {
	var dir string
	formal := a != nil
	if formal {
		dir = filepath.Join(a.service.dir, a.run)
		err = os.Mkdir(dir, 0700)
	} else {
		dir, err = os.MkdirTemp("/tmp", "fin-compute-input-")
		if err == nil {
			defer func() {
				if !errors.Is(err, ErrCleanup) {
					err = errors.Join(err, os.RemoveAll(dir))
				}
				if err != nil {
					result = analysis.Indicators{}
				}
			}()
		}
	}
	if err != nil {
		return analysis.Indicators{}, err
	}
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
	if formal {
		info, err := os.Stat(path)
		if err != nil {
			return analysis.Indicators{}, err
		}
		if err = a.update(ctx, "input_sha256=$3,input_rows=$4,input_bytes=$5", inputHash, len(data.dataset.Bars), info.Size()); err != nil {
			return analysis.Indicators{}, err
		}
	}
	out, err := e.run(ctx, job, inputFile{path, "/input/" + name, args}, a)
	if err != nil {
		return analysis.Indicators{}, err
	}
	return analysis.DecodeMountedIndicators(out, data.id, inputHash, data.dataset)
}

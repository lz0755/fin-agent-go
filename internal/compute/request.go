// Package compute runs one installed analysis tool on a server-resolved archive.
package compute

import (
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"io"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const (
	ToolID          = analysis.FixedToolID
	MaxRequestBytes = 4096
	QueueTimeout    = 30 * time.Second
	RunTimeout      = 30 * time.Second
	ConcurrentJobs  = 2
)

var (
	ErrRequest     = errors.New("INVALID_JOB_REQUEST")
	ErrDeadline    = errors.New("JOB_TIMED_OUT")
	ErrQueue       = errors.New("JOB_QUEUE_TIMEOUT")
	ErrDuplicate   = errors.New("JOB_ALREADY_ACTIVE")
	ErrOutputLimit = errors.New("JOB_OUTPUT_LIMIT")
	ErrStream      = errors.New("INVALID_CONTAINER_STREAM")
	ErrExit        = errors.New("JOB_PROCESS_FAILED")
	ErrMemory      = errors.New("JOB_MEMORY_LIMIT")
	ErrCleanup     = errors.New("JOB_CLEANUP_FAILED")
)

type Request analysis.JobRequest

func (r Request) validate() error {
	if !config.ValidIdentifier(r.JobID) || !evidence.DigestPattern.MatchString(r.DatasetID) || r.ToolID != ToolID ||
		r.Deadline.IsZero() || !analysis.ValidParameters(r.Parameters) {
		return ErrRequest
	}
	return nil
}

func DecodeRequest(body io.Reader) (Request, error) {
	raw, err := io.ReadAll(io.LimitReader(body, MaxRequestBytes+1))
	if err != nil || len(raw) > MaxRequestBytes || !jsontext.Value(raw).IsValid() {
		return Request{}, ErrRequest
	}
	// Match exact names, including case. The legacy JSON struct decoder accepts case aliases.
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 5 {
		return Request{}, ErrRequest
	}
	for _, name := range []string{"job_id", "dataset_id", "tool_id", "parameters", "deadline"} {
		if _, ok := fields[name]; !ok {
			return Request{}, ErrRequest
		}
	}
	var r Request
	if json.Unmarshal(raw, &r) != nil || r.validate() != nil {
		return Request{}, ErrRequest
	}
	return r, nil
}

// Package compute runs one installed analysis tool on a server-resolved archive.
package compute

import (
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"io"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const (
	ToolID          = "fixed-indicators/v1"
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
	ErrCleanup     = errors.New("JOB_CLEANUP_FAILED")
)

type Request struct {
	JobID      string                     `json:"job_id"`
	DatasetID  string                     `json:"dataset_id"`
	ToolID     string                     `json:"tool_id"`
	Parameters map[string]json.RawMessage `json:"parameters"`
	Deadline   time.Time                  `json:"deadline"`
}

// Fixed v1 defaults may be restated, but cannot select a different calculation.
var fixedParameters = map[string]string{
	"rsi_period": "14", "bollinger_period": "20", "bollinger_multiplier": "2",
	"bollinger_ddof": "0", "volatility_period": "20", "volatility_ddof": "1", "annualized": "false",
}

func (r Request) validate() error {
	if !config.ValidIdentifier(r.JobID) || !evidence.DigestPattern.MatchString(r.DatasetID) || r.ToolID != ToolID ||
		r.Deadline.IsZero() || r.Parameters == nil {
		return ErrRequest
	}
	for key, raw := range r.Parameters {
		want, ok := fixedParameters[key]
		if !ok || string(raw) != want {
			return ErrRequest
		}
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

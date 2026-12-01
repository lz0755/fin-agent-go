// Package computeclient submits a fixed indicator calculation over a private Unix socket.
package computeclient

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"regexp"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type Result struct {
	JobID      string              `json:"job_id"`
	RunID      string              `json:"run_id"`
	Indicators analysis.Indicators `json:"indicators"`
}

var runPattern = regexp.MustCompile("^[0-9a-f]{32}$")

type Failure struct {
	Code       string
	RunID      string
	HTTPStatus int
}

func (f *Failure) Error() string {
	if f.RunID == "" {
		return f.Code
	}
	return f.Code + " run_id=" + f.RunID
}

type success struct {
	JobID      string         `json:"job_id"`
	Indicators jsontext.Value `json:"indicators"`
}

type receipt struct {
	success
	RunID     string `json:"run_id"`
	DatasetID string `json:"dataset_id"`
	ToolID    string `json:"tool_id"`
	InputHash string `json:"input_sha256"`
	InputRows int    `json:"input_rows"`
	State     string `json:"state"`
	Cleanup   string `json:"cleanup_status"`
	Absent    bool   `json:"container_absent"`
}

func readReply(ctx context.Context, client *http.Client, method, path string, body io.Reader) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://compute"+path, body)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	run := resp.Header.Get("X-Compute-Run-ID")
	if run != "" && !runPattern.MatchString(run) {
		return nil, "", &Failure{Code: "INVALID_COMPUTE_RECEIPT"}
	}
	limit := int64(analysis.MaxResultBytes + 8192)
	if resp.StatusCode != http.StatusOK {
		limit = 4096
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || int64(len(raw)) > limit || !jsontext.Value(raw).IsValid() {
		return nil, run, &Failure{Code: "INVALID_COMPUTE_RECEIPT", RunID: run}
	}
	if resp.StatusCode != http.StatusOK {
		var f struct {
			Code string `json:"error"`
		}
		if jsonv2.Unmarshal(raw, &f, jsonv2.RejectUnknownMembers(true)) == nil {
			switch f.Code {
			case "INVALID_JOB_REQUEST", "JOB_ALREADY_ACTIVE", "JOB_QUEUE_TIMEOUT", "JOB_TIMED_OUT", "JOB_CANCELLED", "JOB_NOT_FOUND",
				"SNAPSHOT_MISSING", "SNAPSHOT_CORRUPT", "SCOPE_MISMATCH", "INVALID_DATA", "JOB_PROCESS_FAILED", "JOB_OUTPUT_LIMIT",
				"JOB_MEMORY_LIMIT", "INVALID_CONTAINER_STREAM", "INVALID_INDICATOR_RESULT", "JOB_ISOLATION_UNAVAILABLE",
				"JOB_CLEANUP_FAILED", "JOB_RECOVERY_PENDING", "COMPUTE_UNAVAILABLE":
				return nil, run, &Failure{Code: f.Code, RunID: run, HTTPStatus: resp.StatusCode}
			}
		}
		return nil, run, &Failure{Code: "INVALID_COMPUTE_RECEIPT", RunID: run}
	}
	return raw, run, nil
}

// Calculate verifies a successful POST against its exact clean attempt and the
// caller's independently resolved archive. Reuse of a job name cannot redirect the read.
func Calculate(parent context.Context, socket string, archive store.Archive, job, dataset string) (Result, error) {
	return CalculateWithParameters(parent, socket, archive, job, dataset, map[string]json.RawMessage{})
}

func CalculateWithParameters(parent context.Context, socket string, archive store.Archive, job, dataset string, parameters map[string]json.RawMessage) (Result, error) {
	if !analysis.ValidParameters(parameters) {
		return Result{}, evidence.ErrInvalid
	}
	if archive.Mode != config.Replay || !filepath.IsAbs(socket) || !config.ValidIdentifier(job) || !evidence.DigestPattern.MatchString(dataset) {
		return Result{}, evidence.ErrScope
	}
	ctx, cancel := context.WithTimeout(parent, 75*time.Second)
	defer cancel()
	deadline := time.Now().Add(time.Minute).UTC()
	if end, ok := parent.Deadline(); ok && end.Before(deadline) {
		deadline = end.UTC()
	}
	body, err := json.Marshal(analysis.JobRequest{JobID: job, DatasetID: dataset, ToolID: analysis.FixedToolID,
		Parameters: parameters, Deadline: deadline})
	if err != nil {
		return Result{}, err
	}
	var dialer net.Dialer
	transport := &http.Transport{DisableCompression: true, DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	raw, run, err := readReply(ctx, client, http.MethodPost, "/v1/jobs", bytes.NewReader(body))
	if err != nil {
		return Result{}, err
	}
	invalid := &Failure{Code: "INVALID_COMPUTE_RECEIPT", RunID: run}
	var post success
	if run == "" || jsonv2.Unmarshal(raw, &post, jsonv2.RejectUnknownMembers(true)) != nil || post.JobID != job {
		return Result{}, invalid
	}
	raw, _, err = readReply(ctx, client, http.MethodGet, "/v1/jobs/"+job+"/attempts/"+run, nil)
	if err != nil {
		return Result{}, errors.Join(invalid, err)
	}
	var audit receipt
	if jsonv2.Unmarshal(raw, &audit) != nil || audit.JobID != job || audit.RunID != run || audit.DatasetID != dataset ||
		audit.ToolID != analysis.FixedToolID || audit.State != "SUCCEEDED" || audit.Cleanup != "CLEAN" || !audit.Absent ||
		!evidence.DigestPattern.MatchString(audit.InputHash) {
		return Result{}, invalid
	}
	// PostgreSQL JSONB can reorder keys and normalize numeric spelling.
	if post.Indicators.Canonicalize() != nil || audit.Indicators.Canonicalize() != nil || !bytes.Equal(post.Indicators, audit.Indicators) {
		return Result{}, invalid
	}
	_, snapshot, err := archive.Read(ctx, "dataset", dataset)
	if err != nil {
		return Result{}, errors.Join(err, &Failure{Code: "COMPUTE_ARCHIVE_UNAVAILABLE", RunID: run})
	}
	var d evidence.Dataset
	if jsonv2.Unmarshal(snapshot, &d, jsonv2.RejectUnknownMembers(true)) != nil || len(d.Bars) != audit.InputRows {
		return Result{}, invalid
	}
	out, err := analysis.DecodeMountedIndicators(post.Indicators, dataset, audit.InputHash, d)
	if err != nil {
		return Result{}, errors.Join(invalid, err)
	}
	return Result{job, run, out}, nil
}

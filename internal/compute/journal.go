package compute

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lz0755/fin-agent-go/internal/analysis"
)

var (
	ErrCancelled   = errors.New("JOB_CANCELLED")
	ErrJobMissing  = errors.New("JOB_NOT_FOUND")
	ErrInterrupted = errors.New("JOB_EXECUTOR_INTERRUPTED")
	ErrQuarantine  = errors.New("JOB_RECOVERY_PENDING")
	runPattern     = regexp.MustCompile("^[a-f0-9]{32}$")
)

type JobStatus struct {
	RunID                string               `json:"run_id"`
	JobID                string               `json:"job_id,omitempty"`
	DatasetID            string               `json:"dataset_id,omitempty"`
	ToolID               string               `json:"tool_id,omitempty"`
	ImageDigest          string               `json:"image_digest,omitempty"`
	Deadline             *time.Time           `json:"deadline,omitempty"`
	CreatedAt            time.Time            `json:"created_at"`
	StartedAt            *time.Time           `json:"started_at,omitempty"`
	FinishedAt           *time.Time           `json:"finished_at,omitempty"`
	PreparingAt          *time.Time           `json:"preparing_at,omitempty"`
	InputHash            string               `json:"input_sha256,omitempty"`
	InputRows            *int                 `json:"input_rows,omitempty"`
	InputBytes           *int64               `json:"input_bytes,omitempty"`
	StdoutBytes          *int64               `json:"stdout_bytes,omitempty"`
	StderrBytes          *int64               `json:"stderr_bytes,omitempty"`
	OutputLimitStream    string               `json:"output_limit_stream,omitempty"`
	ExitCode             *int64               `json:"exit_code,omitempty"`
	OOMKilled            *bool                `json:"oom_killed,omitempty"`
	MemoryPeakBytes      *int64               `json:"memory_peak_bytes,omitempty"`
	MemorySampleMaxBytes *int64               `json:"memory_sample_max_bytes,omitempty"`
	State                string               `json:"state"`
	Error                string               `json:"error,omitempty"`
	CancelRequested      bool                 `json:"cancel_requested"`
	CleanupStatus        string               `json:"cleanup_status"`
	CleanupAttempts      int                  `json:"cleanup_attempts"`
	CleanupFailures      int                  `json:"cleanup_failures"`
	LastCleanupError     string               `json:"last_cleanup_error,omitempty"`
	CleanupAt            *time.Time           `json:"cleanup_at,omitempty"`
	KillSent             bool                 `json:"kill_sent"`
	ExitObserved         bool                 `json:"exit_observed"`
	ContainerAbsent      bool                 `json:"container_absent"`
	Indicators           *analysis.Indicators `json:"indicators,omitempty"`
}

const statusFields = `run_id, coalesce(job_id,''), coalesce(dataset_id,''), coalesce(tool_id,''), coalesce(image_digest,''),
    deadline,created_at,started_at,finished_at,state,error_code,cancel_requested,cleanup_status,cleanup_attempts,cleanup_failures,
    last_cleanup_error,cleanup_at,kill_sent,exit_observed,container_absent,CASE WHEN cleanup_status='CLEAN' THEN result END,
    preparing_at,coalesce(input_sha256,''),input_rows,input_bytes,stdout_bytes,stderr_bytes,coalesce(output_limit_stream,''),
    exit_code,oom_killed,memory_peak_bytes,memory_sample_max_bytes`

func scanStatus(row pgx.Row) (JobStatus, error) {
	var j JobStatus
	err := row.Scan(&j.RunID, &j.JobID, &j.DatasetID, &j.ToolID, &j.ImageDigest, &j.Deadline, &j.CreatedAt, &j.StartedAt,
		&j.FinishedAt, &j.State, &j.Error, &j.CancelRequested, &j.CleanupStatus, &j.CleanupAttempts, &j.CleanupFailures,
		&j.LastCleanupError, &j.CleanupAt, &j.KillSent, &j.ExitObserved, &j.ContainerAbsent, &j.Indicators, &j.PreparingAt, &j.InputHash, &j.InputRows, &j.InputBytes,
		&j.StdoutBytes, &j.StderrBytes, &j.OutputLimitStream, &j.ExitCode, &j.OOMKilled, &j.MemoryPeakBytes, &j.MemorySampleMaxBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrJobMissing
	}
	return j, err
}
func (s *Service) status(ctx context.Context, job, run string) (JobStatus, error) {
	return scanStatus(s.archive.Pool.QueryRow(ctx, `SELECT `+statusFields+` FROM calculation_jobs WHERE worker_id=$1 AND job_id=$2
        AND ($3='' OR run_id=$3) ORDER BY created_at DESC,run_id DESC LIMIT 1`, s.owner, job, run))
}
func (s *Service) quarantine(ctx context.Context) ([]JobStatus, error) {
	rows, err := s.archive.Pool.Query(ctx, `SELECT `+statusFields+` FROM calculation_jobs WHERE worker_id=$1
        AND cleanup_status='QUARANTINED' ORDER BY created_at,run_id LIMIT 100`, s.owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []JobStatus{}
	for rows.Next() {
		j, err := scanStatus(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

type attempt struct {
	service     *Service
	run         string
	job         string
	containerID string
	planned     bool
	output      *outputCounts
	memory      memoryObservation
	exitCode    *int64
	oomKilled   *bool
}

func newRunID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

func (a *attempt) enqueue(ctx context.Context, r Request) error {
	s := a.service
	_, err := s.archive.Pool.Exec(ctx, `INSERT INTO calculation_jobs(worker_id,run_id,job_id,dataset_id,tool_id,image_digest,deadline,state)
        VALUES($1,$2,$3,$4,$5,$6,$7,'QUEUED')`, s.owner, a.run, r.JobID, r.DatasetID, r.ToolID, s.engine.image, r.Deadline)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "calculation_jobs_active" {
		return ErrDuplicate
	}
	return err
}
func (a *attempt) update(ctx context.Context, set string, args ...any) error {
	s := a.service
	args = append([]any{s.owner, a.run}, args...)
	tag, err := s.archive.Pool.Exec(ctx, `UPDATE calculation_jobs SET `+set+` WHERE worker_id=$1 AND run_id=$2 AND finished_at IS NULL AND NOT cancel_requested`, args...)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrCancelled
	}
	return err
}

// Finishing and accepting a cancel contend on the same row. A cancel accepted first
// wins even if Python already returned its output. A later cancel observes the terminal row.
func (a *attempt) finish(state, code string, value *analysis.Indicators) (string, error) {
	var result []byte
	var err error
	if value != nil {
		result, err = json.Marshal(value)
		if err != nil {
			return "", err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var stdout, stderr *int64
	var limit string
	if a.output != nil {
		stdout, stderr, limit = &a.output.stdout, &a.output.stderr, a.output.limitStream
	}
	var actual string
	err = a.service.archive.Pool.QueryRow(ctx, `UPDATE calculation_jobs SET
        state=CASE WHEN cancel_requested THEN 'CANCELLED' ELSE $3 END,
        error_code=CASE WHEN cancel_requested THEN 'JOB_CANCELLED' ELSE $4 END,
        result=CASE WHEN cancel_requested THEN NULL ELSE $5::jsonb END,finished_at=clock_timestamp(),
        stdout_bytes=$6,stderr_bytes=$7,output_limit_stream=nullif($8,''),memory_peak_bytes=$9,memory_sample_max_bytes=$10,
        exit_code=$11,oom_killed=$12
        WHERE worker_id=$1 AND run_id=$2 AND finished_at IS NULL RETURNING state`,
		a.service.owner, a.run, state, code, result, stdout, stderr, limit, a.memory.peak, a.memory.sampleMax, a.exitCode, a.oomKilled).Scan(&actual)
	return actual, err
}

func (s *Service) cancelJob(ctx context.Context, job, run string) (JobStatus, error) {
	tag, err := s.archive.Pool.Exec(ctx, `UPDATE calculation_jobs SET cancel_requested=true WHERE worker_id=$1 AND job_id=$2 AND run_id=$3 AND finished_at IS NULL`, s.owner, job, run)
	if err != nil {
		return JobStatus{}, err
	}
	if tag.RowsAffected() != 0 {
		s.signal(job, run)
	}
	return s.status(ctx, job, run)
}

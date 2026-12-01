package compute

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/containerd/errdefs"
	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

const cleanupTimeout = 8 * time.Second

type cleanupReport struct {
	verifiedID           string
	kill, exited, absent bool
	failure              string
	exitCode             *int64
	oomKilled            *bool
}

// stopContainer only acts on an inspected instance. When the daemon returns an
// uncertain response, the subsequent inspection/absence check is authoritative.
func (e *Engine) stopContainer(ctx context.Context, id, owner, run string) (r cleanupReport) {
	opts := client.ContainerInspectOptions{}
	info, err := e.docker.ContainerInspect(ctx, id, opts)
	// A stale recorded ID is insufficient proof that the pre-registered name is free.
	if errdefs.IsNotFound(err) && owner != "" && id != "fin-compute-"+run {
		info, err = e.docker.ContainerInspect(ctx, "fin-compute-"+run, opts)
	}
	if errdefs.IsNotFound(err) {
		r.absent = true
		return
	}
	if err != nil || info.Container.State == nil || info.Container.Config == nil {
		r.failure = "CONTAINER_INSPECT_FAILED"
		return
	}
	c := info.Container
	if owner != "" && (c.Config.Labels["fin-agent.compute"] != "v1" || c.Config.Labels["fin-agent.worker"] != owner ||
		c.Config.Labels["fin-agent.run"] != run || c.Name != "/fin-compute-"+run) {
		r.failure = "CONTAINER_OWNER_MISMATCH"
		return
	}
	// Use the full immutable ID after resolving the durable name.
	id = c.ID
	r.verifiedID = id
	if c.State.Running {
		_, err = e.docker.ContainerKill(ctx, id, client.ContainerKillOptions{Signal: "KILL"})
		if err == nil {
			r.kill = true
		} else {
			current, inspectErr := e.docker.ContainerInspect(ctx, id, opts)
			if errdefs.IsNotFound(inspectErr) {
				r.absent = true
				return
			}
			if inspectErr != nil || current.Container.State == nil || current.Container.State.Running {
				r.failure = "CONTAINER_KILL_FAILED"
				return
			}
		}
	}
	if c.State.Status != container.StateCreated {
		waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		var code int64
		code, err = e.wait(waitCtx, id)
		cancel()
		if errdefs.IsNotFound(err) {
			r.absent = true
			return
		}
		if err != nil {
			r.failure = "CONTAINER_WAIT_FAILED"
			return
		}
		r.exited = true
		r.exitCode = &code
		final, inspectErr := e.docker.ContainerInspect(ctx, id, opts)
		if inspectErr == nil && final.Container.State != nil && !final.Container.State.Running {
			r.oomKilled = &final.Container.State.OOMKilled
		}
	}
	_, _ = e.docker.ContainerRemove(ctx, id, client.ContainerRemoveOptions{RemoveVolumes: true})
	_, err = e.docker.ContainerInspect(ctx, id, opts)
	if !errdefs.IsNotFound(err) {
		r.failure = "CONTAINER_REMOVAL_UNCONFIRMED"
		return
	}
	r.absent = true
	return
}

func removeInput(dir string) string {
	st, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil || !st.IsDir() {
		return "INPUT_DIRECTORY_UNCONFIRMED"
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "INPUT_DIRECTORY_UNCONFIRMED"
	}
	for _, e := range entries {
		if e.Name() != "bars.parquet" || !e.Type().IsRegular() {
			return "UNEXPECTED_INPUT_ENTRY"
		}
	}
	if len(entries) > 0 {
		if err = os.Remove(filepath.Join(dir, "bars.parquet")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "INPUT_FILE_REMOVE_FAILED"
		}
	}
	if err = os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "INPUT_DIRECTORY_REMOVE_FAILED"
	}
	return ""
}

func (s *Service) clean(a *attempt) error {
	r := cleanupReport{absent: !a.planned}
	if a.planned {
		ref := a.containerID
		if ref == "" {
			ref = "fin-compute-" + a.run
		}
		// Independent of expired request, upstream disconnect and process shutdown.
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		r = s.engine.stopContainer(ctx, ref, s.owner, a.run)
		cancel()
	}
	if r.absent {
		r.failure = removeInput(filepath.Join(s.dir, a.run))
	}
	status := "CLEAN"
	if r.failure != "" {
		status = "QUARANTINED"
	}
	persist, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tag, err := s.archive.Pool.Exec(persist, `UPDATE calculation_jobs SET cleanup_status=$3,cleanup_at=clock_timestamp(),
        cleanup_attempts=cleanup_attempts+1,cleanup_failures=cleanup_failures+CASE WHEN $4='' THEN 0 ELSE 1 END,
        last_cleanup_error=CASE WHEN $4='' THEN last_cleanup_error ELSE $4 END,
        kill_sent=kill_sent OR $5,exit_observed=exit_observed OR $6,container_absent=$7,
        container_id=CASE WHEN $8='' THEN container_id ELSE $8 END,
        exit_code=coalesce($9,exit_code),oom_killed=coalesce($10,oom_killed) WHERE worker_id=$1 AND run_id=$2`,
		s.owner, a.run, status, r.failure, r.kill, r.exited, r.absent, r.verifiedID, r.exitCode, r.oomKilled)
	if err != nil || tag.RowsAffected() != 1 || r.failure != "" {
		return errors.Join(ErrCleanup, err)
	}
	return nil
}

type unfinished struct {
	attempt
	terminal, quarantined bool
}

// A handler registers before inserting its journal row and never reuses a run
// ID. An ID observed in the journal and then found inactive cannot acquire a
// new handler. Read its current journal state after that ownership check: the
// old snapshot may have preceded a successful cleanup and deregistration.
func (s *Service) pending(ctx context.Context) ([]unfinished, error) {
	rows, err := s.archive.Pool.Query(ctx, `SELECT run_id FROM calculation_jobs
		WHERE worker_id=$1 AND (cleanup_status<>'CLEAN' OR finished_at IS NULL)`, s.owner)
	if err != nil {
		return nil, err
	}
	runs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	inactive := make([]string, 0, len(runs))
	for _, run := range runs {
		if !s.isLive(run) {
			inactive = append(inactive, run)
		}
	}
	// Quarantine blocks new work even during the failing handler's last steps.
	rows, err = s.archive.Pool.Query(ctx, `SELECT run_id,coalesce(job_id,''),container_id,docker_planned,finished_at IS NOT NULL,
        cleanup_status='QUARANTINED' FROM calculation_jobs WHERE worker_id=$1 AND (cleanup_status<>'CLEAN' OR finished_at IS NULL)
        AND (cleanup_status='QUARANTINED' OR run_id=ANY($2::text[])) ORDER BY created_at,run_id`, s.owner, inactive)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []unfinished
	for rows.Next() {
		var x unfinished
		x.service = s
		if err = rows.Scan(&x.run, &x.job, &x.containerID, &x.planned, &x.terminal, &x.quarantined); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// Inventory the worker's own resources even when a database restore or a lost
// create response left no corresponding row. Unknown resources have no invented dataset.
func (s *Service) discover(ctx context.Context) error {
	ioCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	containers, dockerErr := s.engine.docker.ContainerList(ioCtx, client.ContainerListOptions{All: true, Filters: make(client.Filters).Add("label", "fin-agent.worker="+s.owner)})
	candidates := make(map[string]string)
	for _, c := range containers.Items {
		run := c.Labels["fin-agent.run"]
		if runPattern.MatchString(run) && c.Labels["fin-agent.compute"] == "v1" && c.Labels["fin-agent.worker"] == s.owner {
			candidates[run] = c.ID
		}
	}
	files, fileErr := os.ReadDir(s.dir)
	for _, f := range files {
		if runPattern.MatchString(f.Name()) {
			if _, ok := candidates[f.Name()]; !ok {
				candidates[f.Name()] = ""
			}
		}
	}
	for run, id := range candidates {
		if s.isLive(run) {
			continue
		}
		// Ignore an inventory entry that disappeared while its active handler finished.
		if id != "" {
			_, e := s.engine.docker.ContainerInspect(ioCtx, id, client.ContainerInspectOptions{})
			if errdefs.IsNotFound(e) {
				id = ""
			}
		}
		if id == "" {
			if _, e := os.Lstat(filepath.Join(s.dir, run)); errors.Is(e, os.ErrNotExist) {
				continue
			}
		}
		_, err := s.archive.Pool.Exec(ctx, `INSERT INTO calculation_jobs(worker_id,run_id,state,error_code,finished_at,container_id,docker_planned)
            VALUES($1,$2,'FAILED','JOB_ORPHANED_RESOURCE',clock_timestamp(),$3,true)
            ON CONFLICT(worker_id,run_id) DO UPDATE SET
            cleanup_status=CASE WHEN calculation_jobs.cleanup_status='CLEAN' THEN 'PENDING' ELSE calculation_jobs.cleanup_status END,
            container_id=CASE WHEN calculation_jobs.container_id='' THEN excluded.container_id ELSE calculation_jobs.container_id END,
            docker_planned=calculation_jobs.docker_planned OR excluded.docker_planned`, s.owner, run, id)
		if err != nil {
			return err
		}
	}
	return errors.Join(dockerErr, fileErr)
}

func (s *Service) recover(ctx context.Context) error {
	inventoryErr := s.discover(ctx)
	pending, err := s.pending(ctx)
	if err != nil {
		return errors.Join(inventoryErr, err)
	}
	var recoveryErr error
	for _, p := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if s.isLive(p.run) {
			continue
		}
		if !p.terminal {
			// An interrupted run is never submitted again. A cancel accepted before
			// the interruption takes precedence in the finish transaction.
			if _, err = p.finish("FAILED", ErrInterrupted.Error(), nil); err != nil {
				recoveryErr = err
			}
		}
		if err = s.clean(&p.attempt); err != nil {
			recoveryErr = err
		}
	}
	return errors.Join(inventoryErr, recoveryErr)
}

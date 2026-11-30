//go:build integration

package integration

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type pendingReadKey struct{}
type pendingResultKey struct{}
type pendingReadBarrier struct {
	armed        atomic.Bool
	read, resume chan struct{}
}

func (b *pendingReadBarrier) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if ctx.Value(pendingReadKey{}) == b && strings.HasPrefix(strings.TrimSpace(q.SQL), "SELECT run_id") &&
		strings.Contains(q.SQL, "FROM calculation_jobs") && b.armed.CompareAndSwap(true, false) {
		return context.WithValue(ctx, pendingResultKey{}, b)
	}
	return ctx
}

func (b *pendingReadBarrier) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if ctx.Value(pendingResultKey{}) != b {
		return
	}
	close(b.read)
	select {
	case <-b.resume:
	case <-ctx.Done():
	}
}

// Hold the admission read exactly after its PostgreSQL snapshot. A separate
// connection commits cleanup before admission examines the old pending record.
func TestPerformancePendingCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	db, _ := recoveryDatabase(t)
	a, _, _ := setupOn(t, db)
	b := &pendingReadBarrier{read: make(chan struct{}), resume: make(chan struct{})}
	cfg := db.Config()
	cfg.ConnConfig.Tracer = b
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	a.Pool = pool
	dir := computeRuntime(t)
	service, err := compute.OpenService(ctx, a, computeEngine(t, "fixed-indicators"), dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(service.Close)
	owner := evidence.Hash([]byte("fin-agent/compute/v1:" + dir))
	run := strings.Repeat("a", 32)
	_, err = db.Exec(ctx, `INSERT INTO calculation_jobs(worker_id,run_id,state,error_code,finished_at,docker_planned)
		VALUES ($1,$2,'FAILED','TEST_FINISHED',clock_timestamp(),true)`, owner, run)
	if err != nil {
		t.Fatal(err)
	}
	missing := strings.Repeat("f", 64)
	if _, err := service.Run(ctx, computeRequest(missing)); !errors.Is(err, compute.ErrQuarantine) {
		t.Fatal("a genuinely unclean inactive attempt must block", err)
	}
	b.armed.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := service.Run(context.WithValue(ctx, pendingReadKey{}, b), computeRequest(missing))
		done <- err
	}()
	select {
	case <-b.read:
	case <-ctx.Done():
		t.Fatal("did not reach admission snapshot", ctx.Err())
	}
	tag, err := db.Exec(ctx, `UPDATE calculation_jobs SET cleanup_status='CLEAN',cleanup_at=clock_timestamp(),
		cleanup_attempts=cleanup_attempts+1,container_absent=true WHERE worker_id=$1 AND run_id=$2`, owner, run)
	close(b.resume)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal(tag, err)
	}
	if err := <-done; !errors.Is(err, evidence.ErrMissing) {
		t.Fatal("cleaned attempt blocked the independent dataset read", err)
	}
	t.Logf("pending_before_cleanup=%s committed_cleanup_before_admission=true after_cleanup=%s", compute.ErrQuarantine, evidence.ErrMissing)
}

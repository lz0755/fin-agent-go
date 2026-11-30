package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

var (
	ErrSenderOwned      = errors.New("SENDER_ALREADY_ACTIVE")
	ErrSenderStopped    = errors.New("SENDER_OWNERSHIP_LOST")
	ErrRecoveryRequired = errors.New("RECOVERY_REQUIRED")
)

// ReplayOrderClient exposes only the two venue capabilities needed by this worker.
type ReplayOrderClient interface {
	Scope() broker.Scope
	Submit(context.Context, broker.LimitOrder) (broker.ExternalOrder, error)
	Lookup(context.Context, broker.OrderRef) (broker.ExternalOrder, error)
}

type ReplaySenderConfig struct {
	Accounts Accounts
	// RuntimeDir is the stable, service-owned directory for this single-host deployment.
	RuntimeDir string
	// Rules reads the server's current in-memory replay market rules without external I/O.
	Rules func(symbol string) (proposal.RuleSnapshot, error)
	Now   func() time.Time
}

// ReplaySender serializes delivery, read-only recovery and shutdown on a pinned database connection.
type ReplaySender struct {
	mu      sync.Mutex
	conn    *pgx.Conn
	dir     *os.File
	venue   ReplayOrderClient
	scope   broker.Scope
	binding proposal.Binding
	rules   func(string) (proposal.RuleSnapshot, error)
	now     func() time.Time
}

func OpenReplaySender(ctx context.Context, cfg ReplaySenderConfig, venue ReplayOrderClient) (*ReplaySender, error) {
	a := cfg.Accounts
	if venue == nil || a.Mode != config.Replay || a.Pool == nil || !config.ValidIdentifier(a.AccountID) || cfg.Rules == nil || !filepath.IsAbs(cfg.RuntimeDir) {
		return nil, evidence.ErrScope
	}
	if err := requireLocalDatabase(a.Pool.Config().ConnConfig); err != nil {
		return nil, err
	}
	scope := venue.Scope()
	if scope.Venue != a.Mode.Venue() || scope.AccountID != a.AccountID || scope.Epoch < 1 {
		return nil, evidence.ErrScope
	}
	dir, err := os.Open(cfg.RuntimeDir)
	if err != nil {
		return nil, err
	}
	s := &ReplaySender{dir: dir, venue: venue, scope: scope, binding: proposal.Binding{AccountID: a.AccountID, Epoch: scope.Epoch, Environment: a.Mode}, rules: cfg.Rules, now: cfg.Now}
	if s.now == nil {
		s.now = time.Now
	}
	// Closing the directory descriptor releases flock. Never unlink its inode during operation.
	defer func() {
		if err != nil {
			s.Close()
		}
	}()
	if err = s.checkRuntime(); err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = ErrSenderOwned
		}
		return nil, err
	}
	c, err := a.Pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	// Never return a connection holding a session advisory lock to the pool.
	s.conn = c.Hijack()
	var held bool
	err = s.conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(781350106, 4)").Scan(&held)
	if err != nil {
		return nil, err
	}
	if !held {
		err = ErrSenderOwned
		return nil, err
	}
	if err = s.withRecoveredAccount(ctx, nil); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *ReplaySender) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.conn.Close(ctx)
		cancel()
		s.conn = nil
	}
	if s.dir != nil {
		_ = s.dir.Close()
		s.dir = nil
	}
}

func (s *ReplaySender) checkRuntime() error {
	if s.dir == nil {
		return ErrSenderStopped
	}
	open, err := s.dir.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat(s.dir.Name())
	if err != nil || !open.IsDir() || !os.SameFile(open, current) {
		return ErrSenderStopped
	}
	_, err = os.Lstat(filepath.Join(s.dir.Name(), "RECOVERY_REQUIRED"))
	if err == nil {
		return ErrRecoveryRequired
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if s.venue.Scope() != s.scope {
		return evidence.ErrScope
	}
	return nil
}

func (s *ReplaySender) owner(ctx context.Context) error {
	if err := s.checkRuntime(); err != nil {
		return err
	}
	if s.conn == nil || s.conn.IsClosed() {
		return ErrSenderStopped
	}
	var held bool
	err := s.conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory'
		AND pid=pg_backend_pid() AND classid=781350106 AND objid=4 AND objsubid=2 AND granted)`).Scan(&held)
	if err != nil {
		return err
	}
	if !held {
		return ErrSenderStopped
	}
	return nil
}

func (s *ReplaySender) withAccount(ctx context.Context, work func(context.Context, pgx.Tx, int64) error) error {
	if err := s.owner(ctx); err != nil {
		return err
	}
	return pgx.BeginTxFunc(ctx, s.conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		version, err := lockPortfolio(ctx, tx, s.binding)
		if err != nil {
			return err
		}
		return work(ctx, tx, version)
	})
}

// No Submit can be in flight at the beginning of a serialized delivery. Recover all
// previous claims, including a different intent whose outcome transaction failed.
func (s *ReplaySender) withRecoveredAccount(ctx context.Context, work func(context.Context, pgx.Tx, int64) error) error {
	return s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		version, err := s.recoverAbandoned(ctx, tx, version)
		if err != nil || work == nil {
			return err
		}
		return work(ctx, tx, version)
	})
}

func (s *ReplaySender) recoverAbandoned(ctx context.Context, tx pgx.Tx, version int64) (int64, error) {
	at := s.now().UnixMilli()
	if !evidence.ValidTime(at) {
		return 0, proposal.ErrTime
	}
	tag, err := tx.Exec(ctx, `WITH recovered AS (
		UPDATE order_intents i SET state='SUBMISSION_UNKNOWN' FROM approvals a JOIN proposal_heads h USING(proposal_id)
		WHERE i.approval_id=a.approval_id AND h.mode=$1 AND h.account_id=$2 AND h.epoch=$3 AND i.state='DISPATCHING'
		RETURNING i.intent_id)
		INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version)
		SELECT intent_id,'DISPATCHING','SUBMISSION_UNKNOWN','ABANDONED_DISPATCH',$4,$5 FROM recovered`,
		s.binding.Environment, s.scope.AccountID, s.scope.Epoch, at, version)
	if err != nil || tag.RowsAffected() == 0 {
		return version, err
	}
	_, err = tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", s.scope.Epoch)
	return version + 1, err
}

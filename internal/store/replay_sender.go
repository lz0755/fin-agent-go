package store

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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

// ReplayInventoryReader can only observe the independent venue's ledger.
type ReplayInventoryReader interface {
	Scope() broker.Scope
	Inventory(context.Context) (broker.ReplayInventory, error)
}

// ReplayReadClient exposes only fixture observations for a server-bound account and epoch.
type ReplayReadClient interface {
	ReplayInventoryReader
	Lookup(context.Context, broker.OrderRef) (broker.ExternalOrder, error)
	Events(context.Context, int64, int) ([]broker.Delivery, error)
}

type ReplayCancelClient interface {
	ReplayReadClient
	Cancel(context.Context, broker.OrderRef) (broker.ExternalOrder, error)
}

type ReplayOrderClient interface {
	ReplayReadClient
	Submit(context.Context, broker.LimitOrder) (broker.ExternalOrder, error)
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
	mu             sync.Mutex
	conn           *pgx.Conn
	pool           *pgxpool.Pool
	streamInstance string
	dir            *os.File
	venue          ReplayReadClient
	submit         func(context.Context, broker.LimitOrder) (broker.ExternalOrder, error)
	canceler       ReplayCancelClient
	scope          broker.Scope
	binding        proposal.Binding
	rules          func(string) (proposal.RuleSnapshot, error)
	now            func() time.Time
	startup        StartupCheck
	recoveryBundle string
	running        bool
}

func OpenReplaySender(ctx context.Context, cfg ReplaySenderConfig, venue ReplayOrderClient) (*ReplaySender, error) {
	if venue == nil || cfg.Rules == nil {
		return nil, evidence.ErrScope
	}
	s, err := openReplayWorker(ctx, cfg, venue, venue.Submit, "")
	if err == nil {
		s.canceler, _ = venue.(ReplayCancelClient)
	}
	return s, err
}

// RunReplayReads operates the same single-host owner as the dispatcher with only read capabilities.
func RunReplayReads(ctx context.Context, accounts Accounts, dir string, client ReplayReadClient) error {
	s, err := openReplayWorker(ctx, ReplaySenderConfig{Accounts: accounts, RuntimeDir: dir}, client, nil, "")
	if err != nil {
		return err
	}
	defer s.Close()
	return s.RunReconciliation(ctx)
}

// RunReplayCancels also drains durable cancellation requests. This owner has no submission path.
func RunReplayCancels(ctx context.Context, accounts Accounts, dir string, client ReplayCancelClient) error {
	s, err := openReplayWorker(ctx, ReplaySenderConfig{Accounts: accounts, RuntimeDir: dir}, client, nil, "")
	if err != nil {
		return err
	}
	defer s.Close()
	s.canceler = client
	return s.RunReconciliation(ctx)
}

func openReplayWorker(ctx context.Context, cfg ReplaySenderConfig, venue ReplayReadClient, submit func(context.Context, broker.LimitOrder) (broker.ExternalOrder, error), recoveryBundle string) (*ReplaySender, error) {
	a := cfg.Accounts
	if venue == nil || a.Mode != config.Replay || a.Pool == nil || !config.ValidIdentifier(a.AccountID) || !filepath.IsAbs(cfg.RuntimeDir) {
		return nil, evidence.ErrScope
	}
	if err := requireLocalDatabase(a.Pool.Config().ConnConfig); err != nil {
		return nil, err
	}
	scope := venue.Scope()
	if scope.Venue != a.Mode.Venue() || scope.AccountID != a.AccountID || scope.Epoch < 1 {
		return nil, evidence.ErrScope
	}
	dir, err := lockRuntime(cfg.RuntimeDir)
	if err != nil {
		return nil, err
	}
	s := &ReplaySender{pool: a.Pool, streamInstance: rand.Text(), dir: dir, venue: venue, submit: submit, recoveryBundle: recoveryBundle, scope: scope, binding: proposal.Binding{AccountID: a.AccountID, Epoch: scope.Epoch, Environment: a.Mode}, rules: cfg.Rules, now: cfg.Now}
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
	c, err := a.Pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	// Never return a connection holding a session advisory lock to the pool.
	s.conn = c.Hijack()
	// The durable restore fence is authoritative even while a killed restore's backend is still releasing its lock.
	if recoveryBundle == "" {
		if err = requireOrdinaryDatabase(ctx, s.conn); err != nil {
			return nil, err
		}
	}
	var held bool
	err = s.conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(781350106, 4)").Scan(&held)
	if err != nil {
		return nil, err
	}
	if !held {
		err = ErrSenderOwned
		return nil, err
	}
	if recoveryBundle == "" {
		if _, err = s.ReconcileStartup(ctx); err != nil {
			return nil, err
		}
	} else if err = s.owner(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *ReplaySender) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		// A client-side close can return before PostgreSQL processes the disconnect.
		// Confirm unlock on this dedicated session while the host directory is still locked.
		if !s.conn.IsClosed() {
			_, _ = s.conn.Exec(ctx, "SELECT pg_advisory_unlock_all()")
		}
		_ = s.conn.Close(ctx)
		cancel()
		s.conn = nil
	}
	if s.dir != nil {
		_ = s.dir.Close()
		s.dir = nil
	}
}

func checkRuntimeDir(dir *os.File, recoveryBundle string) error {
	if dir == nil {
		return ErrSenderStopped
	}
	open, err := dir.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat(dir.Name())
	if err != nil || !open.IsDir() || !os.SameFile(open, current) {
		return ErrSenderStopped
	}
	if recoveryBundle != "" {
		if err = requireMarker(dir.Name(), recoveryBundle); err != nil {
			return err
		}
	} else {
		_, err = os.Lstat(filepath.Join(dir.Name(), markerName))
		if err == nil {
			return ErrRecoveryRequired
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (s *ReplaySender) checkRuntime() error {
	if err := checkRuntimeDir(s.dir, s.recoveryBundle); err != nil {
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
	var held, fenced bool
	err := s.conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory'
		AND pid=pg_backend_pid() AND classid=781350106 AND objid=4 AND objsubid=2 AND granted),to_regclass('finagent_restore.control') IS NOT NULL`).Scan(&held, &fenced)
	if err != nil {
		return err
	}
	if !held {
		return ErrSenderStopped
	}
	if fenced != (s.recoveryBundle != "") {
		return ErrRecoveryRequired
	}
	if fenced {
		var same bool
		err = s.conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM finagent_restore.control WHERE singleton AND bundle=$1
            AND account_id=$2 AND epoch=$3 AND phase='ISOLATED')`, s.recoveryBundle, s.scope.AccountID, s.scope.Epoch).Scan(&same)
		if err != nil {
			return err
		}
		if !same {
			return ErrRecoveryRequired
		}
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
	_, err := tx.Exec(ctx, `UPDATE replay_cancel_requests SET state='UNKNOWN',reason='ABANDONED_CANCEL',updated_at=greatest(updated_at,$2)
		WHERE epoch=$1 AND state='REQUESTED' AND claimed_at IS NOT NULL`, s.scope.Epoch, at)
	if err != nil {
		return version, err
	}
	tag, err := tx.Exec(ctx, `WITH recovered AS (
		UPDATE order_intents i SET state='SUBMISSION_UNKNOWN' FROM approvals a JOIN proposal_heads h USING(proposal_id)
		WHERE i.approval_id=a.approval_id AND h.mode=$1 AND h.account_id=$2 AND h.epoch=$3 AND i.state='DISPATCHING'
		RETURNING i.intent_id)
		INSERT INTO replay_dispatch_events(intent_id,from_state,to_state,reason,recorded_at,portfolio_version)
		SELECT intent_id,'DISPATCHING','SUBMISSION_UNKNOWN','ABANDONED_DISPATCH',$4,$5 FROM recovered`,
		s.binding.Environment, s.scope.AccountID, s.scope.Epoch, at, version)
	if err != nil {
		return version, err
	}
	if tag.RowsAffected() > 0 {
		if _, err = tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", s.scope.Epoch); err != nil {
			return version, err
		}
		version++
	}
	_, err = tx.Exec(ctx, `UPDATE replay_unknown_schedule SET escalated_at=$2
	    WHERE epoch=$1 AND resolved_at IS NULL AND escalated_at IS NULL AND unknown_since<$2::bigint-60000`, s.scope.Epoch, at)
	return version, err
}

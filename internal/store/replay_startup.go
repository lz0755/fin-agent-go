package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/shopspring/decimal"
)

var ErrStartupReconciliation = errors.New("STARTUP_RECONCILIATION_REQUIRED")

type StartupCheck struct {
	CheckedAt        int64  `json:"checked_at"`
	SnapshotAt       int64  `json:"snapshot_at"`
	PortfolioVersion int64  `json:"portfolio_version"`
	Result           string `json:"result"`
}

func (r StartupCheck) allows(side string, accountAsOf int64) bool {
	return r.Result == "CONSISTENT" || (side == "SELL" && r.Result == "TRADES_AWAITING_LEDGER" && r.SnapshotAt == accountAsOf)
}

// ReconcileStartup compares two independent ledgers before enabling new sends.
// Unknown intents can always be queried, including when this comparison reports differences.
func (s *ReplaySender) ReconcileStartup(ctx context.Context) (StartupCheck, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reconcileStartup(ctx)
}

// The caller owns the worker mutex throughout the read and both short transactions.
func (s *ReplaySender) reconcileStartup(ctx context.Context) (StartupCheck, error) {
	s.startup = StartupCheck{}
	var report StartupCheck
	var checkID int64
	err := s.withRecoveredAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		report.PortfolioVersion = version
		report.CheckedAt = s.now().UnixMilli()
		if !evidence.ValidTime(report.CheckedAt) {
			return proposal.ErrTime
		}
		return tx.QueryRow(ctx, `INSERT INTO replay_startup_checks(epoch,checked_at,portfolio_version,snapshot_at,result)
		    SELECT $1,$2,$3,max(observed_at),'CHECKING' FROM account_snapshots WHERE epoch=$1
		    RETURNING check_id,snapshot_at`, s.scope.Epoch, report.CheckedAt, version).Scan(&checkID, &report.SnapshotAt)
	})
	if err != nil {
		return report, err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	external, readErr := s.venue.Inventory(readCtx)
	cancel()
	err = s.withAccount(ctx, func(ctx context.Context, tx pgx.Tx, version int64) error {
		report.CheckedAt = s.now().UnixMilli()
		if !evidence.ValidTime(report.CheckedAt) {
			return proposal.ErrTime
		}
		var raw, observed []byte
		var at int64
		var hash string
		err := tx.QueryRow(ctx, `SELECT observed_at,state_hash,payload FROM account_snapshots
           WHERE epoch=$1 ORDER BY observed_at DESC LIMIT 1`, s.scope.Epoch).Scan(&at, &hash, &raw)
		if err != nil {
			return err
		}
		switch {
		case errors.Is(readErr, evidence.ErrScope):
			report.Result = "INVENTORY_SCOPE_MISMATCH"
		case readErr != nil:
			report.Result = "INVENTORY_UNAVAILABLE"
		case external.Scope != s.scope:
			report.Result = "INVENTORY_SCOPE_MISMATCH"
		case at != report.SnapshotAt || version != report.PortfolioVersion:
			report.Result = "LOCAL_OBSERVATION_CHANGED"
		default:
			var local ledger.Snapshot
			if err = config.Decode(raw, &local); err != nil || local.ObservedAt != at || local.BusinessHash() != hash {
				return evidence.ErrCorrupt
			}
			if _, err = local.Value(config.Replay, local.ObservedAt); err != nil {
				return evidence.ErrCorrupt
			}
			report.Result, err = s.compareInventory(ctx, tx, local, external, report.CheckedAt)
			if err != nil {
				return err
			}
			observed, err = json.Marshal(external)
			if err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `UPDATE replay_startup_checks SET checked_at=$2,result=$3,inventory=$4::jsonb WHERE check_id=$1 AND result='CHECKING'`,
			checkID, report.CheckedAt, report.Result, observed)
		if err == nil && tag.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
		return err
	})
	if err == nil {
		s.startup = report
	}
	return report, err
}

type inventoryOrderKey struct {
	symbol string
	id     int64
}

func (s *ReplaySender) compareInventory(ctx context.Context, tx pgx.Tx, local ledger.Snapshot, v broker.ReplayInventory, at int64) (string, error) {
	if v.OpenOrders == nil || v.Fills == nil || len(v.Balances) == 0 {
		return "INVALID_INVENTORY", nil
	}
	remote := local
	remote.Balances = v.Balances
	remote.OpenOrders = make([]ledger.Order, 0, len(v.OpenOrders))
	open := make(map[inventoryOrderKey]broker.ExternalOrder, len(v.OpenOrders))
	for _, o := range v.OpenOrders {
		if o.Scope != s.scope {
			return "INVENTORY_SCOPE_MISMATCH", nil
		}
		var eventID int64
		err := tx.QueryRow(ctx, `SELECT x.event_id FROM intent_order_mappings m JOIN outbox x USING(intent_id)
            WHERE m.mode=$1 AND m.account_id=$2 AND m.epoch=$3 AND m.symbol=$4 AND m.external_order_id=$5`,
			s.binding.Environment, s.scope.AccountID, s.scope.Epoch, o.Symbol, o.ID).Scan(&eventID)
		if errors.Is(err, pgx.ErrNoRows) {
			return "UNMAPPED_OPEN_ORDER", nil
		}
		if err != nil {
			return "", err
		}
		c, err := s.selection(ctx, tx, eventID)
		if err != nil {
			return "", err
		}
		if c.intent.State != "ACKNOWLEDGED" || !matchesDispatch(s.scope, c.order, o) {
			return "ORDER_EVIDENCE_CONFLICT", nil
		}
		open[inventoryOrderKey{o.Symbol, o.ID}] = o
		remote.OpenOrders = append(remote.OpenOrders, o.Order)
	}
	if _, err := remote.Value(config.Replay, local.ObservedAt); err != nil {
		return "INVALID_INVENTORY", nil
	}
	totals, problem := inventoryTradeTotals(s.scope, v.Fills, open)
	if problem != "" {
		return problem, nil
	}
	if problem, err := s.checkStoredOrders(ctx, tx, open, totals); err != nil || problem != "" {
		return problem, err
	}
	if remote.BusinessHash() != local.BusinessHash() {
		return "ACCOUNT_DIFFERENCE", nil
	}
	if _, err := local.Value(config.Replay, at); err != nil {
		return "ACCOUNT_NOT_FRESH", nil
	}
	// Matched balances and order quantities support a verified reduction. Increasing
	// exposure still needs per-trade settlement rather than a cumulative receipt.
	if len(v.Fills) > 0 {
		return "TRADES_AWAITING_LEDGER", nil
	}
	return "CONSISTENT", nil
}

func inventoryTradeTotals(scope broker.Scope, fills []broker.Fill, open map[inventoryOrderKey]broker.ExternalOrder) (map[inventoryOrderKey]decimal.Decimal, string) {
	totals := make(map[inventoryOrderKey]decimal.Decimal)
	seenTrades := make(map[inventoryOrderKey]bool)
	for _, f := range fills {
		_, ep := evidence.ParseAmount(f.Price, false)
		quantity, eq := evidence.ParseAmount(f.Quantity, false)
		_, ec := evidence.ParseAmount(f.Commission, true)
		key, trade := inventoryOrderKey{f.Symbol, f.OrderID}, inventoryOrderKey{f.Symbol, f.TradeID}
		if f.Scope != scope || !evidence.Symbol(f.Symbol) || f.OrderID < 1 || f.TradeID < 1 || f.CommissionAsset == "" || ep != nil || eq != nil || ec != nil || seenTrades[trade] {
			return nil, "INVALID_INVENTORY"
		}
		seenTrades[trade] = true
		totals[key] = totals[key].Add(quantity)
	}
	for key, o := range open {
		done, _ := evidence.ParseAmount(o.Executed, true) // validated by matchesDispatch
		if !done.Equal(totals[key]) {
			return nil, "MISSING_TRADE_EVIDENCE"
		}
	}
	return totals, ""
}

func (s *ReplaySender) checkStoredOrders(ctx context.Context, tx pgx.Tx, open map[inventoryOrderKey]broker.ExternalOrder, totals map[inventoryOrderKey]decimal.Decimal) (string, error) {
	rows, err := tx.Query(ctx, `SELECT m.symbol,m.external_order_id,e.facts FROM approvals a JOIN proposal_heads h USING(proposal_id)
        JOIN order_intents i USING(approval_id) LEFT JOIN intent_order_mappings m ON m.intent_id=i.intent_id
        AND (m.mode,m.account_id,m.epoch)=(h.mode,h.account_id,h.epoch)
        LEFT JOIN replay_dispatch_events e ON e.intent_id=i.intent_id AND e.to_state='ACKNOWLEDGED'
        WHERE h.epoch=$1 AND i.state='ACKNOWLEDGED'`, s.scope.Epoch)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	known := make(map[inventoryOrderKey]bool)
	for rows.Next() {
		var symbol *string
		var id *int64
		var raw []byte
		if err = rows.Scan(&symbol, &id, &raw); err != nil {
			return "", err
		}
		var previous broker.ExternalOrder
		if symbol == nil || id == nil || config.Decode(raw, &previous) != nil || previous.Scope != s.scope || previous.Symbol != *symbol || previous.ID != *id {
			return "LOCAL_ORDER_UNCONFIRMED", nil
		}
		key := inventoryOrderKey{*symbol, *id}
		known[key] = true
		done, err := evidence.ParseAmount(previous.Executed, true)
		if err != nil {
			return "", evidence.ErrCorrupt
		}
		if done.GreaterThan(totals[key]) {
			return "MISSING_TRADE_EVIDENCE", nil
		}
		_, live := open[key]
		switch previous.Status {
		case "FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH":
			if live || !done.Equal(totals[key]) {
				return "ORDER_EVIDENCE_CONFLICT", nil
			}
		default:
			if !live && totals[key].IsZero() {
				return "LOCAL_ORDER_UNCONFIRMED", nil
			}
		}
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	for key := range totals {
		if !known[key] {
			return "UNMAPPED_TRADE", nil
		}
	}
	return "", nil
}

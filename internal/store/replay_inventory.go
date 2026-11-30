package store

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

type mappedReplayOrder struct {
	broker.ExternalOrder
	intentID, approvedAt int64
	terminalSeenAt       int64
}

func finalOrder(status string) bool {
	switch status {
	case "FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH":
		return true
	}
	return false
}

func (s *ReplaySender) inventoryOrders(ctx context.Context, tx pgx.Tx, v broker.ReplayInventory) (map[inventoryOrderKey]mappedReplayOrder, string, error) {
	result := make(map[inventoryOrderKey]mappedReplayOrder, len(v.OpenOrders)+len(v.ClosedOrders))
	for list, orders := range [][]broker.ExternalOrder{v.OpenOrders, v.ClosedOrders} {
		for _, o := range orders {
			if o.Scope != s.scope {
				return nil, "INVENTORY_SCOPE_MISMATCH", nil
			}
			key := inventoryOrderKey{o.Symbol, o.ID}
			if _, duplicate := result[key]; duplicate || finalOrder(o.Status) != (list == 1) {
				return nil, "ORDER_EVIDENCE_CONFLICT", nil
			}
			var eventID int64
			err := tx.QueryRow(ctx, `SELECT x.event_id FROM intent_order_mappings m JOIN outbox x USING(intent_id)
                WHERE (m.mode,m.account_id,m.epoch,m.symbol,m.external_order_id)=($1,$2,$3,$4,$5)`,
				s.binding.Environment, s.scope.AccountID, s.scope.Epoch, o.Symbol, o.ID).Scan(&eventID)
			if errors.Is(err, pgx.ErrNoRows) {
				if list == 0 {
					return nil, "UNMAPPED_OPEN_ORDER", nil
				}
				// A proven, unfilled cancellation cannot leave an order lock or a trade.
				// Any trade referencing it still fails the separate trade ledger check.
				terms := broker.LimitOrder{Symbol: o.Symbol, ClientOrderID: o.ClientOrderID, Side: o.Side, Type: o.Type, TimeInForce: o.TimeInForce, Price: o.Price, Quantity: o.Quantity}
				done, parseErr := evidence.ParseAmount(o.Executed, true)
				if o.Status != "FILLED" && parseErr == nil && done.IsZero() && terms.Validate() == nil && matchesDispatch(s.scope, terms, o) {
					continue
				}
				return nil, "UNMAPPED_CLOSED_ORDER", nil
			}
			if err != nil {
				return nil, "", err
			}
			c, err := s.selection(ctx, tx, eventID)
			if err != nil {
				return nil, "", err
			}
			if c.intent.State != "ACKNOWLEDGED" || !matchesDispatch(s.scope, c.order, o) {
				return nil, "ORDER_EVIDENCE_CONFLICT", nil
			}
			result[key] = mappedReplayOrder{ExternalOrder: o, intentID: c.intent.ID, approvedAt: c.approvedAt}
		}
	}
	return result, "", nil
}

// Every local acknowledgement must still have a compatible venue order. A fill total alone cannot prove a terminal state.
func (s *ReplaySender) checkReceipts(ctx context.Context, tx pgx.Tx, orders map[inventoryOrderKey]mappedReplayOrder) (string, error) {
	rows, err := tx.Query(ctx, `SELECT m.symbol,m.external_order_id,e.facts FROM order_intents i JOIN approvals a USING(approval_id)
        JOIN proposal_heads h USING(proposal_id) LEFT JOIN intent_order_mappings m ON m.intent_id=i.intent_id AND m.epoch=h.epoch
        LEFT JOIN replay_dispatch_events e ON e.intent_id=i.intent_id AND e.to_state='ACKNOWLEDGED'
        WHERE h.epoch=$1 AND i.state='ACKNOWLEDGED'`, s.scope.Epoch)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	for rows.Next() {
		var symbol *string
		var id *int64
		var raw []byte
		if err = rows.Scan(&symbol, &id, &raw); err != nil {
			return "", err
		}
		var old broker.ExternalOrder
		if symbol == nil || id == nil || config.Decode(raw, &old) != nil || old.Scope != s.scope || old.Symbol != *symbol || old.ID != *id {
			return "LOCAL_ORDER_UNCONFIRMED", nil
		}
		o, ok := orders[inventoryOrderKey{*symbol, *id}]
		if !ok {
			return "LOCAL_ORDER_UNCONFIRMED", nil
		}
		oldDone, err := evidence.ParseAmount(old.Executed, true)
		if err != nil {
			return "", evidence.ErrCorrupt
		}
		done, _ := decimal.NewFromString(o.Executed)
		if oldDone.GreaterThan(done) || finalOrder(old.Status) && (o.Status != old.Status || !oldDone.Equal(done)) {
			return "ORDER_EVIDENCE_CONFLICT", nil
		}
	}
	return "", rows.Err()
}

func (s *ReplaySender) compareInventory(ctx context.Context, tx pgx.Tx, local ledger.Snapshot, v broker.ReplayInventory, at, checkID int64) (string, error) {
	if v.OpenOrders == nil || v.Fills == nil || len(v.Balances) == 0 {
		return "INVALID_INVENTORY", nil
	}
	orders, problem, err := s.inventoryOrders(ctx, tx, v)
	if problem != "" || err != nil {
		return problem, err
	}
	remote := local
	remote.Balances = v.Balances
	remote.OpenOrders = make([]ledger.Order, 0, len(v.OpenOrders))
	for _, o := range v.OpenOrders {
		remote.OpenOrders = append(remote.OpenOrders, o.Order)
	}
	if _, err := remote.Value(config.Replay, local.ObservedAt); err != nil {
		return "INVALID_INVENTORY", nil
	}
	fills, problem := validatedFills(s.scope, orders, v.Fills, at)
	if problem != "" {
		return problem, nil
	}
	if problem, err = s.checkReceipts(ctx, tx, orders); problem != "" || err != nil {
		return problem, err
	}
	if problem, err = s.checkTerminals(ctx, tx, orders); problem != "" || err != nil {
		return problem, err
	}
	changed, problem, err := s.bookFills(ctx, tx, fills, orders, at)
	if problem != "" || err != nil {
		return problem, err
	}

	latestClosure, err := recordReplayTerminals(ctx, tx, orders, at, checkID)
	if err != nil {
		return "", err
	}
	result := settlementIssue(local, remote, fills, orders, at)
	if result == "" && local.ObservedAt <= latestClosure {
		result = "ACCOUNT_PREDATES_TERMINAL"
	}
	if result == "" {
		result = "CONSISTENT"
		if latestClosure > 0 {
			result = "ORDERS_RECONCILED"
		}
		if len(fills) > 0 {
			result = "FILLS_RECONCILED"
		}
		for _, o := range orders {
			switch o.Status {
			case "NEW", "PENDING_NEW":
				continue
			case "PARTIALLY_FILLED", "FILLED":
				updated, err := settleReplayOrder(ctx, tx, o, checkID, local.ObservedAt)
				if err != nil {
					return "", err
				}
				changed = changed || updated
			case "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH":
				updated, err := releaseReplayTerminal(ctx, tx, o, checkID, local.ObservedAt)
				if err != nil {
					return "", err
				}
				changed = changed || updated
			default:
				result = "CANCEL_RECONCILIATION_REQUIRED"
			}
		}
	}
	if changed {
		_, err = tx.Exec(ctx, "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", s.scope.Epoch)
		if err != nil {
			return "", err
		}
	}
	return result, nil
}

// A fee in a managed asset needs a valid quote even when that fee consumed its entire balance.
func settlementIssue(local, remote ledger.Snapshot, fills map[inventoryOrderKey]broker.Fill, orders map[inventoryOrderKey]mappedReplayOrder, at int64) string {
	if local.BusinessHash() != remote.BusinessHash() {
		return "ACCOUNT_DIFFERENCE"
	}
	if !orderLocksCovered(remote) {
		return "LOCKED_BALANCE_DIFFERENCE"
	}
	if _, err := local.Value(config.Replay, at); err != nil {
		return "ACCOUNT_NOT_FRESH"
	}
	priced := map[string]bool{"USDT": true}
	for _, q := range local.Quotes {
		priced[strings.TrimSuffix(q.Symbol, "USDT")] = true
	}
	unpricedFee := false
	for _, f := range fills {
		earliest := f.TradeTime
		if earliest == 0 {
			earliest = orders[inventoryOrderKey{f.Symbol, f.OrderID}].approvedAt
		}
		if earliest > local.ObservedAt {
			return "ACCOUNT_PREDATES_TRADE"
		}
		if f.Commission != "0" && !priced[f.CommissionAsset] {
			unpricedFee = true
		}
	}
	if unpricedFee {
		return "FEE_RECONCILIATION_REQUIRED"
	}
	return ""
}

func orderLocksCovered(s ledger.Snapshot) bool {
	available := map[string]decimal.Decimal{}
	for _, b := range s.Balances {
		available[b.Asset], _ = decimal.NewFromString(b.Locked)
	}
	for _, o := range s.OpenOrders {
		qty, _ := decimal.NewFromString(o.Quantity)
		done, _ := decimal.NewFromString(o.Executed)
		needed := qty.Sub(done)
		asset := strings.TrimSuffix(o.Symbol, "USDT")
		if o.Side == "BUY" {
			price, _ := decimal.NewFromString(o.Price)
			asset, needed = "USDT", needed.Mul(price)
		}
		available[asset] = available[asset].Sub(needed)
		if available[asset].IsNegative() {
			return false
		}
	}
	return true
}

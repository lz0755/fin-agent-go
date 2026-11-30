package store

import (
	"context"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

// The keys share a symbol namespace, but trade IDs and order IDs are used in separate maps.
func validatedFills(scope broker.Scope, orders map[inventoryOrderKey]mappedReplayOrder, incoming []broker.Fill, at int64) (map[inventoryOrderKey]broker.Fill, string) {
	trades := make(map[inventoryOrderKey]broker.Fill, len(incoming))
	totals := make(map[inventoryOrderKey]decimal.Decimal)
	for _, f := range incoming {
		if f.Scope != scope {
			return nil, "INVENTORY_SCOPE_MISMATCH"
		}
		orderKey := inventoryOrderKey{f.Symbol, f.OrderID}
		order, ok := orders[orderKey]
		if !ok {
			return nil, "UNMAPPED_TRADE"
		}
		price, ep := evidence.ParseAmount(f.Price, false)
		quantity, eq := evidence.ParseAmount(f.Quantity, false)
		fee, ec := evidence.ParseAmount(f.Commission, true)
		if f.TradeID < 1 || !ledger.ValidAsset(f.CommissionAsset) || ep != nil || eq != nil || ec != nil ||
			(f.TradeTime != 0 && (!evidence.ValidTime(f.TradeTime) || f.TradeTime < order.approvedAt || f.TradeTime > at)) {
			return nil, "INVALID_TRADE_EVIDENCE"
		}
		limit, _ := decimal.NewFromString(order.Price)
		if order.Side == "BUY" && price.GreaterThan(limit) || order.Side == "SELL" && price.LessThan(limit) {
			return nil, "TRADE_PRICE_CONFLICT"
		}
		f.Price, f.Quantity, f.Commission = price.String(), quantity.String(), fee.String()
		tradeKey := inventoryOrderKey{f.Symbol, f.TradeID}
		if previous, found := trades[tradeKey]; found {
			if previous != f {
				return nil, "TRADE_ID_CONFLICT"
			}
			continue
		}
		trades[tradeKey] = f
		totals[orderKey] = totals[orderKey].Add(quantity)

	}
	for key, o := range orders {
		done, _ := decimal.NewFromString(o.Executed)
		if !done.Equal(totals[key]) {
			return nil, "MISSING_TRADE_EVIDENCE"
		}
	}
	return trades, ""
}

// The epoch row lock serializes readers/writers. Compare the entire prior history before adding a single new fact.
func (s *ReplaySender) unbookedFills(ctx context.Context, tx pgx.Tx, trades map[inventoryOrderKey]broker.Fill, orders map[inventoryOrderKey]mappedReplayOrder) ([]broker.Fill, string, error) {
	rows, err := tx.Query(ctx, `SELECT symbol,trade_id,external_order_id,price::text,quantity::text,commission::text,commission_asset,
        COALESCE(trade_time,0),intent_id,side FROM replay_fills WHERE epoch=$1`, s.scope.Epoch)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	known := make(map[inventoryOrderKey]bool)
	for rows.Next() {
		old := broker.Fill{Scope: s.scope}
		var intent int64
		var side string
		if err = rows.Scan(&old.Symbol, &old.TradeID, &old.OrderID, &old.Price, &old.Quantity, &old.Commission, &old.CommissionAsset, &old.TradeTime, &intent, &side); err != nil {
			return nil, "", err
		}
		key := inventoryOrderKey{old.Symbol, old.TradeID}
		f, ok := trades[key]
		if !ok {
			return nil, "MISSING_TRADE_EVIDENCE", nil
		}
		o := orders[inventoryOrderKey{f.Symbol, f.OrderID}]
		if old != f || intent != o.intentID || side != o.Side {
			return nil, "TRADE_ID_CONFLICT", nil
		}
		known[key] = true
	}
	if err = rows.Err(); err != nil {
		return nil, "", err
	}
	var fresh []broker.Fill
	for key, f := range trades {
		if !known[key] {
			fresh = append(fresh, f)
		}
	}
	sort.Slice(fresh, func(i, j int) bool {
		if fresh[i].Symbol == fresh[j].Symbol {
			return fresh[i].TradeID < fresh[j].TradeID
		}
		return fresh[i].Symbol < fresh[j].Symbol
	})
	return fresh, "", nil
}

func (s *ReplaySender) bookFills(ctx context.Context, tx pgx.Tx, trades map[inventoryOrderKey]broker.Fill, orders map[inventoryOrderKey]mappedReplayOrder, at int64) (bool, string, error) {
	fresh, issue, err := s.unbookedFills(ctx, tx, trades, orders)
	if issue != "" || err != nil {
		return false, issue, err
	}
	for _, f := range fresh {
		o := orders[inventoryOrderKey{f.Symbol, f.OrderID}]
		_, err = tx.Exec(ctx, `INSERT INTO replay_fills(epoch,symbol,trade_id,intent_id,external_order_id,side,price,quantity,commission,commission_asset,trade_time,booked_at)
            VALUES($1,$2,$3,$4,$5,$6,$7::text::numeric,$8::text::numeric,$9::text::numeric,$10,NULLIF($11::bigint,0),$12)`,
			s.scope.Epoch, f.Symbol, f.TradeID, o.intentID, f.OrderID, o.Side, f.Price, f.Quantity, f.Commission, f.CommissionAsset, f.TradeTime, at)
		if err != nil {
			return false, "", err
		}
	}
	return len(fresh) > 0, "", nil
}

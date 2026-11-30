package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type BookedFill struct {
	broker.Fill
	BookingID       int64  `json:"booking_id"`
	IntentID        int64  `json:"intent_id"`
	BookedAt        int64  `json:"booked_at"`
	Side            string `json:"side"`
	BookedQuantity  string `json:"order_booked_quantity"`
	SettledQuantity string `json:"order_settled_quantity"`
	ReservedAsset   string `json:"reserved_asset,omitempty"`
	ReservedAmount  string `json:"reserved_amount"`
}
type AssetChange struct {
	Asset string `json:"asset"`
	Delta string `json:"delta"`
}
type FillReport struct {
	Account  string        `json:"account_id"`
	Epoch    int64         `json:"account_epoch"`
	Total    int64         `json:"trade_count"`
	Events   int64         `json:"unique_order_events"`
	Cursor   int64         `json:"delivery_cursor"`
	Postings []AssetChange `json:"net_trade_changes"`
	Recent   []BookedFill  `json:"recent_trades"`
}

// Fills returns changes from booked trades, not a second copy of the account's balances.
func (a Accounts) Fills(ctx context.Context) (FillReport, error) {
	r := FillReport{Account: a.AccountID, Recent: []BookedFill{}, Postings: []AssetChange{}}
	if a.Mode != config.Replay {
		return r, evidence.ErrScope
	}
	err := pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT e.epoch,COALESCE(c.last_cursor,0),
            (SELECT count(*) FROM replay_order_events v WHERE v.epoch=e.epoch) FROM account_epochs e
            LEFT JOIN replay_event_cursors c USING(epoch) WHERE e.mode=$1 AND e.account_id=$2 AND e.active`, a.Mode, a.AccountID).Scan(&r.Epoch, &r.Cursor, &r.Events)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrMissing
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT asset,trim_scale(sum(delta))::text FROM replay_fill_postings WHERE epoch=$1 GROUP BY asset ORDER BY asset`, r.Epoch)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var change AssetChange
			if err = rows.Scan(&change.Asset, &change.Delta); err != nil {
				return err
			}
			r.Postings = append(r.Postings, change)
		}
		if err = rows.Err(); err != nil {
			return err
		}
		rows, err = tx.Query(ctx, `SELECT f.booking_id,f.intent_id,f.booked_at,f.side,f.symbol,f.external_order_id,f.trade_id,f.price::text,
            f.quantity::text,f.commission::text,f.commission_asset,COALESCE(f.trade_time,0),trim_scale(sum(f.quantity) OVER(PARTITION BY f.intent_id))::text,
            trim_scale(COALESCE(s.settled_quantity,0))::text,COALESCE(r.asset,''),trim_scale(COALESCE(r.amount,0))::text,count(*) OVER()
            FROM replay_fills f LEFT JOIN LATERAL
                (SELECT settled_quantity FROM replay_fill_settlements WHERE intent_id=f.intent_id ORDER BY settled_quantity DESC LIMIT 1) s ON true
            LEFT JOIN reservations r ON r.intent_id=f.intent_id
            WHERE f.epoch=$1 ORDER BY f.booking_id DESC LIMIT 100`, r.Epoch)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var f BookedFill
			if err = rows.Scan(&f.BookingID, &f.IntentID, &f.BookedAt, &f.Side, &f.Symbol, &f.OrderID, &f.TradeID, &f.Price, &f.Quantity,
				&f.Commission, &f.CommissionAsset, &f.TradeTime, &f.BookedQuantity, &f.SettledQuantity, &f.ReservedAsset, &f.ReservedAmount, &r.Total); err != nil {
				return err
			}
			f.Scope = broker.Scope{Venue: a.Mode.Venue(), AccountID: r.Account, Epoch: r.Epoch}
			r.Recent = append(r.Recent, f)
		}
		return rows.Err()
	})
	return r, err
}

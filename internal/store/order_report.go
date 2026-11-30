package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type ReplayOrder struct {
	IntentID        int64  `json:"intent_id"`
	IntentState     string `json:"intent_state"`
	Symbol          string `json:"symbol"`
	Side            string `json:"side"`
	ExternalOrderID int64  `json:"external_order_id,omitempty"`
	ExternalStatus  string `json:"last_known_order_status,omitempty"`
	LimitPrice      string `json:"limit_price"`
	Quantity        string `json:"quantity"`
	BookedQuantity  string `json:"booked_quantity"`
	RequestID       int64  `json:"cancel_request_id,omitempty"`
	CancelState     string `json:"cancel_state"`
	CancelReason    string `json:"cancel_reason,omitempty"`
	Origin          string `json:"cancel_origin,omitempty"`
	ReservedAsset   string `json:"reserved_asset,omitempty"`
	ReservedAmount  string `json:"reserved_amount"`
	ReleaseAsset    string `json:"release_asset,omitempty"`
	ReleasedAmount  string `json:"terminal_released_amount,omitempty"`
	ReleaseCheckID  int64  `json:"release_check_id,omitempty"`
}

type OrderReport struct {
	Account string        `json:"account_id"`
	Epoch   int64         `json:"account_epoch"`
	Total   int64         `json:"intent_count"`
	Recent  []ReplayOrder `json:"recent_orders"`
}

// Orders joins original intent, scoped venue evidence, cancellation and remaining economic exposure in one read snapshot.
func (a Accounts) Orders(ctx context.Context) (OrderReport, error) {
	return a.orders(ctx, "")
}

func (a Accounts) orders(ctx context.Context, owner string) (OrderReport, error) {
	out := OrderReport{Account: a.AccountID, Recent: []ReplayOrder{}}
	if a.Mode != config.Replay {
		return out, evidence.ErrScope
	}
	err := pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, "SELECT epoch FROM account_epochs WHERE mode=$1 AND account_id=$2 AND active", a.Mode, a.AccountID).Scan(&out.Epoch)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrMissing
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT i.intent_id,i.state,terms->>'symbol',terms->>'side',terms->>'limit_price',terms->>'quantity',
                COALESCE(m.external_order_id,0),COALESCE(t.status,q.reply->>'status',CASE WHEN f.qty>0 THEN 'PARTIALLY_FILLED' END,d.facts->>'status',''),
                trim_scale(COALESCE(f.qty,0))::text,COALESCE(q.request_id,0),COALESCE(q.state,'NONE'),COALESCE(q.reason,''),COALESCE(q.origin,''),
                COALESCE(r.asset,''),trim_scale(COALESCE(r.amount,0))::text,COALESCE(z.asset,''),COALESCE(trim_scale(z.amount)::text,''),COALESCE(z.check_id,0),count(*) OVER()
            FROM proposal_heads h JOIN approvals a USING(proposal_id) JOIN order_intents i USING(approval_id)
            JOIN proposal_versions v ON (v.proposal_id,v.version,v.payload_hash)=(a.proposal_id,a.version,a.payload_hash)
            CROSS JOIN LATERAL (SELECT convert_from(v.payload,'UTF8')::jsonb AS terms) payload
            LEFT JOIN intent_order_mappings m USING(intent_id) LEFT JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='ACKNOWLEDGED'
            LEFT JOIN replay_order_terminals t ON t.intent_id=i.intent_id
            LEFT JOIN LATERAL (SELECT sum(quantity) AS qty FROM replay_fills WHERE intent_id=i.intent_id) f ON true
            LEFT JOIN LATERAL (SELECT * FROM replay_cancel_requests WHERE intent_id=i.intent_id ORDER BY request_id DESC LIMIT 1) q ON true
            LEFT JOIN reservations r ON r.intent_id=i.intent_id LEFT JOIN replay_terminal_releases z ON z.intent_id=i.intent_id
            WHERE h.epoch=$1 AND ($2::text='' OR h.owner_id=$2) ORDER BY i.intent_id DESC LIMIT 100`, out.Epoch, owner)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var o ReplayOrder
			if err = rows.Scan(&o.IntentID, &o.IntentState, &o.Symbol, &o.Side, &o.LimitPrice, &o.Quantity, &o.ExternalOrderID, &o.ExternalStatus, &o.BookedQuantity, &o.RequestID, &o.CancelState, &o.CancelReason, &o.Origin, &o.ReservedAsset, &o.ReservedAmount, &o.ReleaseAsset, &o.ReleasedAmount, &o.ReleaseCheckID, &out.Total); err != nil {
				return err
			}
			out.Recent = append(out.Recent, o)
		}
		return rows.Err()
	})
	return out, err
}

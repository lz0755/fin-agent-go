package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type ReplayOrder struct {
	UnknownSince    int64  `json:"unknown_since,omitempty"`
	ManualReview    bool   `json:"manual_review_required,omitempty"`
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
	Account       string        `json:"account_id"`
	Epoch         int64         `json:"account_epoch"`
	Total         int64         `json:"intent_count"`
	Recent        []ReplayOrder `json:"recent_orders"`
	Active        []ReplayOrder `json:"active_orders"`
	Unknown       int           `json:"unknown_count"`
	OldestUnknown int64         `json:"oldest_unknown_since,omitempty"`
	Manual        int           `json:"manual_review_count"`
}

// Orders joins original intent, scoped venue evidence, cancellation and remaining economic exposure in one read snapshot.
func (a Accounts) Orders(ctx context.Context) (OrderReport, error) {
	return a.orders(ctx, "", time.Now().UnixMilli())
}

func (a Accounts) orders(ctx context.Context, owner string, at int64) (OrderReport, error) {
	out := OrderReport{Account: a.AccountID, Recent: []ReplayOrder{}, Active: []ReplayOrder{}}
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
		// Rank history before selecting the working set. Neither pending orders
		// nor reservations awaiting settlement may be limited by the history page.
		rows, err := tx.Query(ctx, `WITH scoped AS (
            SELECT i.intent_id, i.state, a.proposal_id, a.version, a.payload_hash,
                count(*) OVER () AS total, row_number() OVER (ORDER BY i.intent_id DESC) AS rank,
                (i.state IN ('READY','DISPATCHING','SUBMISSION_UNKNOWN')
                 OR EXISTS(SELECT FROM reservations r WHERE r.intent_id=i.intent_id)
                 OR EXISTS(SELECT FROM replay_cancel_requests q WHERE q.intent_id=i.intent_id AND q.state IN ('REQUESTED','UNKNOWN'))
                 OR (i.state='ACKNOWLEDGED'
                     AND NOT EXISTS(SELECT FROM replay_order_terminals t WHERE t.intent_id=i.intent_id)
                     AND NOT EXISTS(SELECT FROM replay_fill_settlements f WHERE f.intent_id=i.intent_id AND f.settled_quantity=f.original_quantity))
                ) AS active
            FROM proposal_heads h JOIN approvals a USING(proposal_id) JOIN order_intents i USING(approval_id)
            WHERE h.epoch=$1 AND ($2::text='' OR h.owner_id=$2) AND h.mode=$3 AND h.account_id=$4
        )
        SELECT i.intent_id,i.state,terms->>'symbol',terms->>'side',terms->>'limit_price',terms->>'quantity',
                COALESCE(m.external_order_id,0),COALESCE(t.status,q.reply->>'status',CASE WHEN f.qty>0 THEN 'PARTIALLY_FILLED' END,d.facts->>'status',''),
                trim_scale(COALESCE(f.qty,0))::text,COALESCE(q.request_id,0),COALESCE(q.state,'NONE'),COALESCE(q.reason,''),COALESCE(q.origin,''),
                COALESCE(r.asset,''),trim_scale(COALESCE(r.amount,0))::text,COALESCE(z.asset,''),COALESCE(trim_scale(z.amount)::text,''),COALESCE(z.check_id,0),i.total,i.active,i.rank<=100,
                COALESCE(j.unknown_since,0), j.escalated_at IS NOT NULL
            FROM scoped i
            JOIN proposal_versions v ON (v.proposal_id,v.version,v.payload_hash)=(i.proposal_id,i.version,i.payload_hash)
            LEFT JOIN replay_unknown_schedule j ON j.intent_id=i.intent_id AND j.resolved_at IS NULL
            CROSS JOIN LATERAL (SELECT convert_from(v.payload,'UTF8')::jsonb AS terms) payload
            LEFT JOIN intent_order_mappings m ON m.intent_id=i.intent_id LEFT JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='ACKNOWLEDGED'
            LEFT JOIN replay_order_terminals t ON t.intent_id=i.intent_id
            LEFT JOIN LATERAL (SELECT sum(quantity) AS qty FROM replay_fills WHERE intent_id=i.intent_id) f ON true
            LEFT JOIN LATERAL (SELECT * FROM replay_cancel_requests WHERE intent_id=i.intent_id ORDER BY request_id DESC LIMIT 1) q ON true
            LEFT JOIN reservations r ON r.intent_id=i.intent_id LEFT JOIN replay_terminal_releases z ON z.intent_id=i.intent_id
            WHERE i.active OR i.rank<=100 ORDER BY i.intent_id DESC`, out.Epoch, owner, a.Mode, a.AccountID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var o ReplayOrder
			var active, recent bool
			if err = rows.Scan(&o.IntentID, &o.IntentState, &o.Symbol, &o.Side, &o.LimitPrice, &o.Quantity, &o.ExternalOrderID, &o.ExternalStatus, &o.BookedQuantity, &o.RequestID, &o.CancelState, &o.CancelReason, &o.Origin, &o.ReservedAsset, &o.ReservedAmount, &o.ReleaseAsset, &o.ReleasedAmount, &o.ReleaseCheckID, &out.Total, &active, &recent, &o.UnknownSince, &o.ManualReview); err != nil {
				return err
			}
			if o.IntentState == "SUBMISSION_UNKNOWN" {
				out.Unknown++
				if o.UnknownSince > 0 && (out.OldestUnknown == 0 || o.UnknownSince < out.OldestUnknown) {
					out.OldestUnknown = o.UnknownSince
				}
				o.ManualReview = o.ManualReview || o.UnknownSince == 0 || at-o.UnknownSince > 60000
				if o.ManualReview {
					out.Manual++
				}
			}
			if active {
				out.Active = append(out.Active, o)
			}
			if recent {
				out.Recent = append(out.Recent, o)
			}
		}
		return rows.Err()
	})
	return out, err
}

package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type EpochAuditPage struct {
	Account   string            `json:"account_id"`
	Epoch     int64             `json:"account_epoch"`
	Active    bool              `json:"active"`
	Kind      string            `json:"kind"`
	Records   []json.RawMessage `json:"records"`
	NextAfter *int64            `json:"next_after,omitempty"`
}

// Each stream has a stable cursor. All SQL fragments are fixed in the application.
var epochAuditQueries = map[string]string{
	"proposals": `SELECT e.event_id AS id,jsonb_build_object('event_id',e.event_id,'action',e.action,'actor',e.actor,
		'recorded_at',e.recorded_at,'proposal_id',h.proposal_id,'version',v.version,'payload_hash',v.payload_hash,
		'terms',convert_from(v.payload,'UTF8')::jsonb,'head_state',h.state,'intent_id',e.intent_id) AS body
		FROM proposal_heads h JOIN audit_events e USING(proposal_id) JOIN proposal_versions v USING(proposal_id,version)
		WHERE h.epoch=$1 AND h.owner_id=$2`,
	"orders": `SELECT i.intent_id AS id,jsonb_build_object('intent_id',i.intent_id,'state',i.state,
		'proposal_id',a.proposal_id,'approved_version',a.version,'payload_hash',a.payload_hash,'client_order_id',i.client_order_id,
		'outbox_id',x.event_id,'symbol',m.symbol,'external_order_id',m.external_order_id,'held_asset',r.asset,'held_amount',r.amount::text,
		'lookup_state',u.last_result,'cancel_state',c.state) AS body FROM proposal_heads h JOIN approvals a USING(proposal_id)
		JOIN order_intents i USING(approval_id) JOIN outbox x USING(intent_id)
		LEFT JOIN reservations r USING(intent_id) LEFT JOIN intent_order_mappings m USING(intent_id) LEFT JOIN replay_unknown_schedule u USING(intent_id)
		LEFT JOIN LATERAL (SELECT state FROM replay_cancel_requests WHERE intent_id=i.intent_id ORDER BY request_id DESC LIMIT 1) c ON true
		WHERE h.epoch=$1 AND h.owner_id=$2`,
	"dispatch": `SELECT d.event_id AS id,jsonb_build_object('event_id',d.event_id,'intent_id',i.intent_id,'previous',d.from_state,
		'state',d.to_state,'reason',d.reason,'recorded_at',d.recorded_at,'released_asset',d.released_asset,
		'released_amount',d.released_amount::text) AS body FROM proposal_heads h JOIN approvals a USING(proposal_id)
		JOIN order_intents i USING(approval_id) JOIN replay_dispatch_events d USING(intent_id) WHERE h.epoch=$1 AND h.owner_id=$2`,
	"fills": `SELECT f.booking_id AS id,jsonb_build_object('booking_id',f.booking_id,'intent_id',f.intent_id,'symbol',f.symbol,
		'order_id',f.external_order_id,'trade_id',f.trade_id,'side',f.side,'price',f.price::text,'quantity',f.quantity::text,
		'commission',f.commission::text,'commission_asset',f.commission_asset,'trade_time',f.trade_time) AS body FROM replay_fills f
		JOIN order_intents i USING(intent_id) JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
		WHERE f.epoch=$1 AND h.epoch=f.epoch AND h.owner_id=$2`,
	"baselines": `SELECT b.start_at AS id,jsonb_build_object('utc_day',b.utc_day,'start_at',b.start_at,'nav',b.nav::text,
		'halt_at',h.triggered_at,'halt_nav',s.managed_nav::text,'late_review_hash',b.late_review_hash,'baseline_actor',v.actor) AS body FROM daily_baselines b
        LEFT JOIN replay_risk_reviews v ON v.review_hash=b.late_review_hash
		LEFT JOIN LATERAL (SELECT triggered_at FROM replay_drawdown_halts WHERE epoch=b.epoch AND utc_day=b.utc_day
			ORDER BY triggered_at LIMIT 1) h ON true
		LEFT JOIN account_snapshots s ON (s.epoch,s.observed_at)=(b.epoch,h.triggered_at)
		WHERE b.epoch=$1 AND $2::text<>''`,
	"halts": `SELECT h.triggered_at AS id,jsonb_build_object('halt_at',h.triggered_at,'utc_day',h.utc_day,'baseline_at',b.start_at,
		'baseline_nav',b.nav::text,'halt_nav',s.managed_nav::text,'resumed_at',r.checked_at,'resume_snapshot_at',r.observed_at,
		'request_key',r.request_key,'actor',r.actor,'review_hash',r.review_hash,'portfolio_version',r.portfolio_version,
		'reviewed_at',v.checked_at,'review_snapshot_at',v.observed_at,'facts',v.facts) AS body FROM replay_drawdown_halts h
		JOIN daily_baselines b USING(mode,account_id,epoch,utc_day) JOIN account_snapshots s ON (s.epoch,s.observed_at)=(h.epoch,h.triggered_at)
		LEFT JOIN replay_risk_resumes r ON (r.epoch,r.halt_at)=(h.epoch,h.triggered_at) LEFT JOIN replay_risk_reviews v USING(review_hash)
		WHERE h.epoch=$1 AND $2::text<>''`,
	"reviews": `SELECT v.review_id AS id,jsonb_build_object('review_id',v.review_id,'request_key',r.request_key,'review_hash',v.review_hash,
		'reviewed_at',v.reviewed_at,'evidence',v.evidence) AS body FROM replay_epoch_reviews v JOIN replay_epoch_resets r USING(old_epoch)
		WHERE r.old_epoch=$1 AND r.actor=$2`,
}

func (a Accounts) EpochAudit(ctx context.Context, owner string, epoch int64, kind string, after int64) (EpochAuditPage, error) {
	p := EpochAuditPage{Account: a.AccountID, Epoch: epoch, Kind: kind, Records: []json.RawMessage{}}
	q, ok := epochAuditQueries[kind]
	if !ok || after < 0 {
		return p, evidence.ErrInvalid
	}
	if a.Mode != config.Replay || epoch < 1 || !config.ValidIdentifier(owner) {
		return p, evidence.ErrScope
	}
	err := pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, "SELECT active FROM account_epochs WHERE mode=$1 AND account_id=$2 AND epoch=$3", a.Mode, a.AccountID, epoch).Scan(&p.Active)
		if errors.Is(err, pgx.ErrNoRows) {
			return evidence.ErrScope
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT id,body FROM ("+q+") entries WHERE id>$3 ORDER BY id LIMIT 101", epoch, owner, after)
		if err != nil {
			return err
		}
		defer rows.Close()
		var last int64
		for rows.Next() {
			if len(p.Records) == 100 {
				p.NextAfter = &last
				break
			}
			var raw json.RawMessage
			if err = rows.Scan(&last, &raw); err != nil {
				return err
			}
			p.Records = append(p.Records, raw)
		}
		return rows.Err()
	})
	return p, err
}

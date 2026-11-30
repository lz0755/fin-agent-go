package store

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
)

type RestoreGap struct {
	Reason   string `json:"reason"`
	IntentID int64  `json:"intent_id,omitempty"`
	Symbol   string `json:"symbol,omitempty"`
	ClientID string `json:"client_order_id,omitempty"`
	OrderID  int64  `json:"order_id,omitempty"`
	TradeID  int64  `json:"trade_id,omitempty"`
}
type RestoreReview struct {
	RestoreState
	Check StartupCheck `json:"account_check"`
}

// ReviewRestoredReplay has no submit or cancel capability. A successful review never clears either fence.
func ReviewRestoredReplay(ctx context.Context, a Accounts, dir string, venue ReplayReadClient) (RestoreReview, error) {
	var r RestoreReview
	fence, err := a.RestoreStatus(ctx)
	if err != nil {
		return r, err
	}
	if fence == nil || fence.Phase != "ISOLATED" {
		return r, ErrRestoreIncomplete
	}
	if venue == nil || venue.Scope().Epoch != fence.Epoch {
		return r, evidence.ErrScope
	}
	r.RestoreState = *fence
	s, err := openReplayWorker(ctx, ReplaySenderConfig{Accounts: a, RuntimeDir: dir}, venue, nil, fence.Bundle)
	if err != nil {
		return r, err
	}
	defer s.Close()
	r.Check, err = s.ReconcileStartup(ctx)
	return r, err
}

type restoreIntent struct {
	event, id     int64
	client, state string
	mapped        *int64
}

func (s *ReplaySender) restoredIntents(ctx context.Context, tx pgx.Tx) ([]restoreIntent, error) {
	rows, err := tx.Query(ctx, `SELECT x.event_id,i.intent_id,i.client_order_id,i.state,m.external_order_id FROM order_intents i
        JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id) JOIN outbox x USING(intent_id)
        LEFT JOIN intent_order_mappings m USING(intent_id) WHERE h.epoch=$1 ORDER BY i.intent_id`, s.scope.Epoch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var all []restoreIntent
	for rows.Next() {
		var i restoreIntent
		if err := rows.Scan(&i.event, &i.id, &i.client, &i.state, &i.mapped); err != nil {
			return nil, err
		}
		all = append(all, i)
	}
	return all, rows.Err()
}

// A lookup by client ID alone can select the most recent of multiple real orders.
// Inspect the complete venue inventory before attaching any post-backup order to a local intent.
func (s *ReplaySender) restoreMappings(ctx context.Context, tx pgx.Tx, v broker.ReplayInventory, at int64) ([]RestoreGap, error) {
	gaps := []RestoreGap{}
	if v.OpenOrders == nil || v.Fills == nil || len(v.Balances) == 0 {
		return []RestoreGap{{Reason: "INVALID_INVENTORY"}}, nil
	}
	intents, err := s.restoredIntents(ctx, tx)
	if err != nil {
		return nil, err
	}
	local := make(map[string]restoreIntent, len(intents))
	for _, i := range intents {
		local[i.client] = i
	}
	orders := slices.Concat(v.OpenOrders, v.ClosedOrders)
	counts := map[string]int{}
	keys := map[inventoryOrderKey]int{}
	for _, o := range orders {
		counts[o.ClientOrderID]++
		keys[inventoryOrderKey{o.Symbol, o.ID}]++
	}
	type match struct {
		selection dispatchSelection
		order     broker.ExternalOrder
	}
	var attach []match
	evidenceOrders := map[inventoryOrderKey]mappedReplayOrder{}
	for index, o := range orders {
		key := inventoryOrderKey{o.Symbol, o.ID}
		i, found := local[o.ClientOrderID]
		gap := RestoreGap{IntentID: i.id, Symbol: o.Symbol, OrderID: o.ID, ClientID: o.ClientOrderID}
		closed := index >= len(v.OpenOrders)
		switch {
		case o.Scope != s.scope:
			gap.Reason = "INVENTORY_SCOPE_MISMATCH"
		case closed != finalOrder(o.Status) || keys[key] != 1:
			gap.Reason = "ORDER_EVIDENCE_CONFLICT"
		case counts[o.ClientOrderID] != 1:
			gap.Reason = "AMBIGUOUS_CLIENT_ORDER_ID"
		case !found:
			gap.Reason = "UNMAPPED_EXTERNAL_ORDER"
		default:
			c, err := s.selection(ctx, tx, i.event)
			if err != nil {
				return nil, err
			}
			switch {
			case !matchesDispatch(s.scope, c.order, o):
				gap.Reason = "APPROVED_TERMS_DIFFER"
			case i.state == "SUBMISSION_UNKNOWN" && i.mapped == nil:
				attach = append(attach, match{c, o})
			case i.state != "ACKNOWLEDGED" || i.mapped == nil || *i.mapped != o.ID:
				gap.Reason = "LOCAL_ORDER_CONFLICT"
			}
			if gap.Reason == "" {
				evidenceOrders[key] = mappedReplayOrder{ExternalOrder: o, intentID: i.id, approvedAt: c.approvedAt}
			}
		}
		if gap.Reason != "" {
			gaps = append(gaps, gap)
		}
	}
	for _, i := range intents {
		if (i.state == "SUBMISSION_UNKNOWN" || i.state == "ACKNOWLEDGED") && counts[i.client] == 0 {
			gaps = append(gaps, RestoreGap{Reason: "RESTORED_ORDER_NOT_FOUND", IntentID: i.id, ClientID: i.client})
		}
	}
	for _, f := range v.Fills {
		if _, ok := evidenceOrders[inventoryOrderKey{f.Symbol, f.OrderID}]; !ok || f.Scope != s.scope {
			gaps = append(gaps, RestoreGap{Reason: "UNMAPPED_TRADE", Symbol: f.Symbol, OrderID: f.OrderID, TradeID: f.TradeID})
		}
	}
	if len(gaps) > 0 {
		return gaps, nil
	}
	if _, issue := validatedFills(s.scope, evidenceOrders, v.Fills, at); issue != "" {
		return []RestoreGap{{Reason: issue}}, nil
	}
	for _, m := range attach {
		version, err := lockPortfolio(ctx, tx, s.binding)
		if err != nil {
			return nil, err
		}
		if err = s.mapOrder(ctx, tx, m.selection.intent.ID, m.order); err != nil {
			return nil, err
		}
		if err = s.move(ctx, tx, m.selection, "ACKNOWLEDGED", "RESTORE_INVENTORY_CONFIRMED", at, version, m.order); err != nil {
			return nil, err
		}
	}
	return gaps, nil
}

func (s *ReplaySender) compareRestored(ctx context.Context, tx pgx.Tx, local ledger.Snapshot, v broker.ReplayInventory, at, checkID int64) (string, []RestoreGap, error) {
	var result string
	var gaps []RestoreGap
	err := pgx.BeginFunc(ctx, tx, func(inner pgx.Tx) error {
		var err error
		if gaps, err = s.restoreMappings(ctx, inner, v, at); err != nil {
			return err
		}
		if len(gaps) > 0 {
			result = "RESTORE_EVIDENCE_GAP"
			return evidence.ErrConflict
		}
		result, err = s.compareInventory(ctx, inner, local, v, at, checkID)
		if err != nil {
			return err
		}
		switch result {
		case "CONSISTENT", "FILLS_RECONCILED", "ORDERS_RECONCILED", "ACCOUNT_DIFFERENCE", "ACCOUNT_NOT_FRESH", "ACCOUNT_PREDATES_TRADE", "ACCOUNT_PREDATES_TERMINAL", "LOCKED_BALANCE_DIFFERENCE", "FEE_RECONCILIATION_REQUIRED":
			return nil
		default:
			gaps = append(gaps, RestoreGap{Reason: result})
			return evidence.ErrConflict
		}
	})
	// Evidence failures are recorded by the outer transaction even when the speculative mapping was rolled back.
	if len(gaps) > 0 && errors.Is(err, evidence.ErrConflict) {
		err = nil
	}
	return result, gaps, err
}

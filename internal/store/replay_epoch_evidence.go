package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

// An independently initialized book with the same numeric epoch is not the venue that opened this ledger.
func epochOpeningID(ctx context.Context, db rowReader, scope broker.Scope) (string, error) {
	var expected string
	err := db.QueryRow(ctx, `SELECT COALESCE(to_jsonb(e)->>'opening_receipt','') FROM account_epochs e
		WHERE mode='replay' AND account_id=$1 AND epoch=$2`, scope.AccountID, scope.Epoch).Scan(&expected)
	return expected, err
}

func matchesEpochReceipt(ctx context.Context, db rowReader, scope broker.Scope, opening *broker.EpochReceipt) (bool, error) {
	expected, err := epochOpeningID(ctx, db, scope)
	if err != nil {
		return false, err
	}
	return receiptMatches(scope, expected, opening), nil
}

func receiptMatches(scope broker.Scope, expected string, opening *broker.EpochReceipt) bool {
	if opening == nil {
		return expected == ""
	}
	return expected != "" && opening.ID == expected && opening.Next == scope
}

func inventoryFor(ctx context.Context, reader ReplayInventoryReader, scope broker.Scope) (broker.ReplayInventory, error) {
	if reader == nil || reader.Scope() != scope {
		return broker.ReplayInventory{}, evidence.ErrScope
	}
	request, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := reader.Inventory(request)
	if err != nil {
		return v, err
	}
	if v.Scope != scope || reader.Scope() != scope {
		return v, evidence.ErrScope
	}
	if v.OpenOrders == nil || v.Fills == nil || len(v.Balances) == 0 {
		return v, ErrEpochReview
	}
	return v, nil
}

// The replay reader supplies balances and orders. Only local market observations received by
// the server before this read can value them. All amounts remain exact decimal strings.
func (a Accounts) inventorySnapshot(ctx context.Context, tx pgx.Tx, v broker.ReplayInventory, at int64) (ledger.Snapshot, ledger.View, error) {
	s := ledger.Snapshot{Schema: "account/v1", Venue: a.Mode.Venue(), ObservedAt: at, Balances: v.Balances, OpenOrders: []ledger.Order{}}
	for _, o := range v.OpenOrders {
		if o.Scope != v.Scope {
			return s, ledger.View{}, evidence.ErrScope
		}
		s.OpenOrders = append(s.OpenOrders, o.Order)
	}
	rows, err := tx.Query(ctx, `SELECT DISTINCT ON(symbol) symbol,payload FROM market_quotes
		WHERE venue=$1 AND received_at<=$2 AND source_time >= $2::bigint-$3::bigint ORDER BY symbol,received_at DESC`, s.Venue, at, evidence.FreshMillis)
	if err != nil {
		return s, ledger.View{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var symbol string
		var raw []byte
		var q evidence.Quote
		if err = rows.Scan(&symbol, &raw); err != nil {
			return s, ledger.View{}, err
		}
		if config.Decode(raw, &q) != nil || q.Symbol != symbol {
			return s, ledger.View{}, evidence.ErrCorrupt
		}
		s.Quotes = append(s.Quotes, q)
	}
	if err = rows.Err(); err != nil {
		return s, ledger.View{}, err
	}
	value, err := s.Value(a.Mode, at)
	return s, value, err
}

// ObserveReplay is an epoch-bound replacement for an unscoped fixture account import after rollover.
func (a Accounts) ObserveReplay(ctx context.Context, reader ReplayReadClient) (AccountState, error) {
	if a.Mode != config.Replay || reader == nil {
		return AccountState{}, evidence.ErrScope
	}
	scope := reader.Scope()
	if scope.AccountID != a.AccountID || scope.Venue != a.Mode.Venue() {
		return AccountState{}, evidence.ErrScope
	}
	v, err := inventoryFor(ctx, reader, scope)
	if err != nil {
		return AccountState{}, err
	}
	if v.RetiredBy != nil {
		return AccountState{}, ErrEpochPaused
	}
	at := time.Now().UnixMilli()
	err = pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error {
		if err := a.allowObservation(ctx, tx); err != nil {
			return err
		}
		b := proposal.Binding{Environment: a.Mode, AccountID: a.AccountID, Epoch: scope.Epoch}
		version, err := lockPortfolio(ctx, tx, b)
		if err != nil {
			return err
		}
		ok, err := matchesEpochReceipt(ctx, tx, scope, v.OpenedBy)
		if err != nil {
			return err
		}
		if !ok {
			return evidence.ErrScope
		}
		s, value, err := a.inventorySnapshot(ctx, tx, v, at)
		if err != nil {
			return err
		}
		if _, err = s.Value(a.Mode, time.Now().UnixMilli()); err != nil {
			return err
		}
		return a.recordLocked(ctx, tx, scope.Epoch, version, s, value, false)
	})
	if err != nil {
		return AccountState{}, err
	}
	state, err := a.Current(ctx)
	if err == nil && state.Epoch != scope.Epoch {
		return AccountState{}, evidence.ErrScope
	}
	return state, err
}

func (a Accounts) readEpochEvidence(ctx context.Context, tx pgx.Tx, r EpochReset, old, next ReplayReadClient) (EpochEvidence, ledger.Snapshot, ledger.View, error) {
	var f EpochEvidence
	var s ledger.Snapshot
	var value ledger.View
	prev := broker.Scope{AccountID: a.AccountID, Venue: a.Mode.Venue(), Epoch: r.Previous}
	candidate := prev
	candidate.Epoch = r.Next
	var err error
	f.Opening, err = inventoryFor(ctx, next, candidate)
	if err != nil {
		return f, s, value, err
	}
	at := time.Now().UnixMilli()
	open := f.Opening.OpenedBy
	expected, err := epochOpeningID(ctx, tx, prev)
	if err != nil {
		return f, s, value, err
	}
	if open == nil || open.Previous != prev || open.Next != candidate || open.PreviousOpeningID != expected || !config.ValidIdentifier(open.ID) ||
		!evidence.ValidTime(open.At) || open.At > at || at < r.PausedAt || f.Opening.RetiredBy != nil ||
		len(f.Opening.OpenOrders)+len(f.Opening.ClosedOrders)+len(f.Opening.Fills) != 0 {
		return f, s, value, ErrEpochReview
	}
	switch open.History {
	case "RETAINED":
		v, err := inventoryFor(ctx, old, prev)
		if err != nil {
			return f, s, value, err
		}
		if v.RetiredBy == nil || *v.RetiredBy != *open {
			return f, s, value, ErrEpochReview
		}
		if ok, err := matchesEpochReceipt(ctx, tx, prev, v.OpenedBy); err != nil || !ok {
			if err != nil {
				return f, s, value, err
			}
			return f, s, value, evidence.ErrScope
		}
		if err = checkRetiredInventory(v, at); err != nil {
			return f, s, value, err
		}
		f.Archived = &v
	case "PURGED":
		// Only the venue's positive reset record can explain an absent history. Never infer a purge from a failed query.
	default:
		return f, s, value, ErrEpochReview
	}
	for _, b := range f.Opening.Balances {
		d, err := evidence.ParseAmount(b.Locked, true)
		if err != nil || !d.IsZero() {
			return f, s, value, ErrEpochReview
		}
	}
	s, value, err = a.inventorySnapshot(ctx, tx, f.Opening, at)
	if err != nil {
		return f, s, value, err
	}
	if value.NAV == "0" {
		return f, s, value, ErrEpochReview
	}
	f.NAV = value.NAV
	f.Findings, err = a.archiveFindings(ctx, tx, r, f)
	return f, s, value, err
}

func checkRetiredInventory(v broker.ReplayInventory, at int64) error {
	assets := map[string]bool{}
	for _, b := range v.Balances {
		_, e1 := evidence.ParseAmount(b.Free, true)
		_, e2 := evidence.ParseAmount(b.Locked, true)
		if !ledger.ValidAsset(b.Asset) || assets[b.Asset] || errors.Join(e1, e2) != nil {
			return ErrEpochReview
		}
		assets[b.Asset] = true
	}
	if !assets["USDT"] {
		return ErrEpochReview
	}
	balances := ledger.Snapshot{Balances: v.Balances}
	for _, o := range v.OpenOrders {
		balances.OpenOrders = append(balances.OpenOrders, o.Order)
	}
	if !orderLocksCovered(balances) {
		return ErrEpochReview
	}
	orders := make(map[inventoryOrderKey]mappedReplayOrder)
	for list, entries := range [][]broker.ExternalOrder{v.OpenOrders, v.ClosedOrders} {
		for _, o := range entries {
			key := inventoryOrderKey{o.Symbol, o.ID}
			terms := broker.LimitOrder{Symbol: o.Symbol, ClientOrderID: o.ClientOrderID, Side: o.Side, Type: o.Type, TimeInForce: o.TimeInForce, Price: o.Price, Quantity: o.Quantity}
			_, exists := orders[key]
			if exists || terms.Validate() != nil || !matchesDispatch(v.Scope, terms, o) || finalOrder(o.Status) != (list == 1) {
				return ErrEpochReview
			}
			orders[key] = mappedReplayOrder{ExternalOrder: o}
		}
	}
	if _, issue := validatedFills(v.Scope, orders, v.Fills, at); issue != "" {
		return ErrEpochReview
	}
	return nil
}

func (a Accounts) archiveFindings(ctx context.Context, tx pgx.Tx, r EpochReset, f EpochEvidence) ([]RestoreGap, error) {
	s := &ReplaySender{scope: f.Opening.OpenedBy.Previous, binding: proposal.Binding{Environment: a.Mode, AccountID: a.AccountID, Epoch: r.Previous}}
	intents, err := s.restoredIntents(ctx, tx)
	if err != nil {
		return nil, err
	}
	report := []RestoreGap{}
	var external []broker.ExternalOrder
	if f.Archived != nil {
		external = slices.Concat(f.Archived.OpenOrders, f.Archived.ClosedOrders)
	}
	byClient := map[string][]broker.ExternalOrder{}
	for _, o := range external {
		byClient[o.ClientOrderID] = append(byClient[o.ClientOrderID], o)
	}
	local := map[string]bool{}
	for _, i := range intents {
		local[i.client] = true
		matches := byClient[i.client]
		if i.state == "READY" && len(matches) != 0 {
			return nil, ErrEpochReview
		}
		if i.state != "SUBMISSION_UNKNOWN" && i.state != "DISPATCHING" && i.state != "ACKNOWLEDGED" {
			continue
		}
		gap := RestoreGap{IntentID: i.id, ClientID: i.client}
		switch {
		case f.Archived == nil:
			gap.Reason = "VENUE_HISTORY_PURGED"
		case len(matches) == 0:
			gap.Reason = "ARCHIVED_ORDER_NOT_FOUND"
		case len(matches) > 1:
			gap.Reason = "AMBIGUOUS_CLIENT_ORDER_ID"
		default:
			o := matches[0]
			gap.Symbol, gap.OrderID = o.Symbol, o.ID
			c, err := s.selection(ctx, tx, i.event)
			if err != nil {
				return nil, err
			}
			switch {
			case !matchesDispatch(s.scope, c.order, o):
				gap.Reason = "APPROVED_TERMS_DIFFER"
			case i.state != "ACKNOWLEDGED":
				gap.Reason = "ARCHIVED_UNRESOLVED_SUBMISSION"
			case i.mapped == nil || *i.mapped != o.ID:
				gap.Reason = "LOCAL_ORDER_CONFLICT"
			}
		}
		if gap.Reason != "" {
			report = append(report, gap)
		}
	}
	for _, o := range external {
		if !local[o.ClientOrderID] {
			report = append(report, RestoreGap{Reason: "UNMAPPED_EXTERNAL_ORDER", Symbol: o.Symbol, OrderID: o.ID, ClientID: o.ClientOrderID})
		}
	}
	if f.Archived == nil {
		return report, nil
	}
	trades, err := json.Marshal(f.Archived.Fills)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `WITH remote AS (
		SELECT DISTINCT * FROM jsonb_to_recordset($2::jsonb) AS f(symbol text,trade_id bigint,order_id bigint,price numeric,quantity numeric,commission numeric,commission_asset text,trade_time bigint)
	), booked AS (SELECT * FROM replay_fills WHERE epoch=$1)
	SELECT CASE WHEN b.booking_id IS NULL THEN 'UNBOOKED_ARCHIVED_TRADE' WHEN r.trade_id IS NULL THEN 'ARCHIVED_TRADE_NOT_FOUND' ELSE 'ARCHIVED_TRADE_MISMATCH' END,
		COALESCE(b.intent_id,0),COALESCE(r.symbol,b.symbol),COALESCE(r.order_id,b.external_order_id),COALESCE(r.trade_id,b.trade_id)
	FROM remote r FULL JOIN booked b USING(symbol,trade_id) WHERE b.booking_id IS NULL OR r.trade_id IS NULL OR
		(r.order_id,r.price,r.quantity,r.commission,r.commission_asset,COALESCE(r.trade_time,0)) IS DISTINCT FROM
		(b.external_order_id,b.price,b.quantity,b.commission,b.commission_asset,COALESCE(b.trade_time,0))
	ORDER BY 3,5`, r.Previous, trades)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var gap RestoreGap
		if err = rows.Scan(&gap.Reason, &gap.IntentID, &gap.Symbol, &gap.OrderID, &gap.TradeID); err != nil {
			return nil, err
		}
		report = append(report, gap)
	}
	return report, rows.Err()
}

func (a Accounts) activateEpoch(ctx context.Context, tx pgx.Tx, r EpochReset, f EpochEvidence, s ledger.Snapshot, value ledger.View) error {
	// Reuse dispatch's immutable consent and hold proof. A conflicting receipt for a
	// supposedly unsent intent must roll back the entire rollover, including prior releases.
	archived := &ReplaySender{scope: f.Opening.OpenedBy.Previous, binding: proposal.Binding{OwnerID: r.Actor, Environment: a.Mode, AccountID: a.AccountID, Epoch: r.Previous}}
	intents, err := archived.restoredIntents(ctx, tx)
	if err != nil {
		return err
	}
	version := r.Version
	var ended int64
	for _, i := range intents {
		if i.state != "READY" {
			continue
		}
		c, err := archived.selection(ctx, tx, i.event)
		if err != nil {
			return err
		}
		if _, err = c.verifiedHold(ctx, tx); err != nil {
			return err
		}
		if err = archived.move(ctx, tx, c, "ABORTED", "VENUE_EPOCH_RESET", s.ObservedAt, version, nil); err != nil {
			return err
		}
		version++
		ended++
	}
	if ended != r.Old.Ready {
		return evidence.ErrCorrupt
	}
	invalidated, err := tx.Exec(ctx, `WITH pending AS (
		UPDATE proposal_heads SET state='INVALIDATED_BY_RESET' WHERE epoch=$1 AND state='PENDING_APPROVAL'
		RETURNING proposal_id,current_version)
		INSERT INTO audit_events(proposal_id,version,action,actor,recorded_at)
		SELECT proposal_id,current_version,'RESET_INVALIDATED',$2,$3 FROM pending`, r.Previous, r.Actor, s.ObservedAt)
	if err != nil {
		return err
	}
	if invalidated.RowsAffected() != r.Old.Pending {
		return evidence.ErrConflict
	}
	if _, err = tx.Exec(ctx, "UPDATE account_epochs SET active=false,portfolio_version=portfolio_version+1 WHERE epoch=$1", r.Previous); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE account_epochs SET active=true,portfolio_version=$2,opening_receipt=$3
		WHERE epoch=$1 AND NOT active AND portfolio_version=0 AND opening_receipt IS NULL`, r.Next, version+1, f.Opening.OpenedBy.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return evidence.ErrConflict
	}
	if _, err = s.Value(a.Mode, time.Now().UnixMilli()); err != nil {
		return err
	}
	if err = a.recordLocked(ctx, tx, r.Next, version+1, s, value, true); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "UPDATE replay_epoch_resets SET confirmed_at=$2 WHERE old_epoch=$1", r.Previous, s.ObservedAt)
	return err
}

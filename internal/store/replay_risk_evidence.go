package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/shopspring/decimal"
)

func resumeSnapshot(raw []byte, observed int64) (ledger.Snapshot, error) {
	var local ledger.Snapshot
	if config.Decode(raw, &local) != nil || local.ObservedAt != observed {
		return local, evidence.ErrCorrupt
	}
	return local, nil
}

func checkResumePrices(ctx context.Context, tx pgx.Tx, local ledger.Snapshot, at int64) (ledger.View, error) {
	view, err := local.Value(config.Replay, at)
	if err != nil || evidence.UTCDay(local.ObservedAt) != evidence.UTCDay(at) {
		return view, ResumeIssue("ACCOUNT_NOT_FRESH")
	}
	for _, q := range local.Quotes {
		var different bool
		err = tx.QueryRow(ctx, `SELECT COALESCE((SELECT (payload->>'bid')::numeric<>$4::text::numeric OR (payload->>'ask')::numeric<>$5::text::numeric
            FROM market_quotes WHERE venue=$1 AND symbol=$2 AND received_at>$3 AND received_at<=$6
            ORDER BY received_at DESC LIMIT 1),false)`, local.Venue, q.Symbol, q.ReceivedAt, q.Bid, q.Ask, at).Scan(&different)
		if err != nil {
			return view, err
		}
		if different {
			return view, ResumeIssue("ACCOUNT_PREDATES_QUOTE")
		}
	}
	return view, nil
}

func (r RiskResumer) inspect(ctx context.Context, tx pgx.Tx, b proposal.Binding, version int64, policy string) (ResumeReview, []byte, error) {
	var result ResumeReview
	f := &result.Facts
	f.Scope = broker.Scope{Venue: b.Environment.Venue(), AccountID: b.AccountID, Epoch: b.Epoch}
	f.Policy, f.Actor, f.Version = policy, r.Owner, version
	var raw []byte
	var breached bool
	err := tx.QueryRow(ctx, `SELECT s.payload,s.observed_at,s.state_hash,s.managed_nav::text,`+drawdownColumns+`,
        COALESCE(replay_drawdown_reached(NULLIF(s.baseline_nav,'')::numeric,s.managed_nav),false)
        FROM account_risk_observations s WHERE s.mode=$1 AND s.account_id=$2 AND s.epoch=$3 ORDER BY s.observed_at DESC LIMIT 1`,
		b.Environment, b.AccountID, b.Epoch).Scan(&raw, &result.ObservedAt, &f.AccountHash, &f.NAV, &f.Drawdown.BaselineAt, &f.Drawdown.BaselineNAV,
		&f.Drawdown.HaltAt, &f.Drawdown.HaltBaselineAt, &f.Drawdown.HaltBaselineNAV, &f.Drawdown.HaltNAV, &breached)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, nil, evidence.ErrMissing
	}
	if err != nil {
		return result, nil, err
	}
	if f.Drawdown.HaltAt == 0 {
		return result, nil, ResumeIssue("NO_ACTIVE_DRAWDOWN")
	}
	if policy == lateBaselinePolicy {
		if evidence.UTCDay(result.ObservedAt) != evidence.UTCDay(r.nowMillis()) {
			return result, nil, ResumeIssue("ACCOUNT_NOT_FRESH")
		}
		if f.Drawdown.BaselineAt != 0 {
			return result, nil, ResumeIssue("DAILY_BASELINE_ALREADY_ESTABLISHED")
		}
		if evidence.UTCDay(result.ObservedAt) == evidence.UTCDay(f.Drawdown.HaltAt) {
			return result, nil, evidence.ErrCorrupt
		}
	} else if f.Drawdown.BaselineAt == 0 {
		return result, nil, ResumeIssue("DAILY_BASELINE_REQUIRED")
	}
	if breached || result.ObservedAt <= f.Drawdown.HaltAt {
		return result, nil, ResumeIssue("DRAWDOWN_STILL_BREACHED")
	}
	local, err := resumeSnapshot(raw, result.ObservedAt)
	if err != nil {
		return result, nil, err
	}
	view, err := checkResumePrices(ctx, tx, local, r.nowMillis())
	if err != nil {
		return result, nil, err
	}
	stored, err := decimal.NewFromString(f.NAV)
	if err != nil || stored.String() != view.NAV || local.BusinessHash() != f.AccountHash {
		return result, nil, evidence.ErrCorrupt
	}
	if !stored.IsPositive() {
		return result, nil, ResumeIssue("POSITIVE_NAV_REQUIRED")
	}
	f.NAV = view.NAV
	reader, err := r.Reader(f.Scope)
	if err != nil {
		return result, nil, err
	}
	inv, err := inventoryFor(ctx, reader, f.Scope)
	if err != nil {
		return result, nil, err
	}
	match, err := matchesEpochReceipt(ctx, tx, f.Scope, inv.OpenedBy)
	if err != nil {
		return result, nil, err
	}
	if !match || inv.RetiredBy != nil {
		return result, nil, evidence.ErrScope
	}
	s := ReplaySender{binding: b, scope: f.Scope}
	if err = s.checkResumeInventory(ctx, tx, local, inv, f, r.nowMillis()); err != nil {
		return result, nil, err
	}
	// Capture the independent book in stable order. The hash binds the same evidence at confirmation.
	inv.Balances = slices.Clone(inv.Balances)
	sort.Slice(inv.Balances, func(i, j int) bool { return inv.Balances[i].Asset < inv.Balances[j].Asset })
	sortOrders := func(orders []broker.ExternalOrder) []broker.ExternalOrder {
		v := slices.Clone(orders)
		sort.Slice(v, func(i, j int) bool {
			if v[i].Symbol == v[j].Symbol {
				return v[i].ID < v[j].ID
			}
			return v[i].Symbol < v[j].Symbol
		})
		return v
	}
	inv.OpenOrders, inv.ClosedOrders = sortOrders(inv.OpenOrders), sortOrders(inv.ClosedOrders)
	inv.Fills = slices.Clone(inv.Fills)
	sort.Slice(inv.Fills, func(i, j int) bool {
		if inv.Fills[i].Symbol == inv.Fills[j].Symbol {
			return inv.Fills[i].TradeID < inv.Fills[j].TradeID
		}
		return inv.Fills[i].Symbol < inv.Fills[j].Symbol
	})
	inventory, err := json.Marshal(inv)
	if err != nil {
		return result, nil, err
	}
	f.InventoryHash = evidence.Hash(inventory)
	f.Prices = map[string][2]string{}
	for _, q := range local.Quotes {
		bid, _ := evidence.ParseAmount(q.Bid, false)
		ask, _ := evidence.ParseAmount(q.Ask, false)
		f.Prices[q.Symbol] = [2]string{bid.String(), ask.String()}
	}
	result.CheckedAt = r.nowMillis()
	_, err = checkResumePrices(ctx, tx, local, result.CheckedAt)
	return result, inventory, err
}

// Compare without booking fills, changing a reservation, canceling or resubmitting anything.
func (s *ReplaySender) checkResumeInventory(ctx context.Context, tx pgx.Tx, local ledger.Snapshot, v broker.ReplayInventory, f *ResumeFacts, at int64) error {
	var cancelPending, submissionUnknown bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM replay_cancel_requests WHERE epoch=$1 AND state IN ('REQUESTED','UNKNOWN')),
        EXISTS(SELECT 1 FROM order_intents i JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
        WHERE h.epoch=$1 AND i.state IN ('DISPATCHING','SUBMISSION_UNKNOWN'))`, s.scope.Epoch).Scan(&cancelPending, &submissionUnknown); err != nil {
		return err
	}
	if submissionUnknown {
		return ResumeIssue("UNRESOLVED_SUBMISSION")
	}
	if cancelPending {
		return ResumeIssue("CANCEL_UNRESOLVED")
	}
	seen := map[inventoryOrderKey]bool{}
	for _, list := range [][]broker.ExternalOrder{v.OpenOrders, v.ClosedOrders} {
		for _, o := range list {
			key := inventoryOrderKey{o.Symbol, o.ID}
			if seen[key] {
				return ResumeIssue("ORDER_EVIDENCE_CONFLICT")
			}
			seen[key] = true
		}
	}
	orders, issue, err := s.inventoryOrders(ctx, tx, v)
	if err != nil {
		return err
	}
	if issue != "" {
		return ResumeIssue(issue)
	}
	if issue, err = s.checkReceipts(ctx, tx, orders); err != nil {
		return err
	}
	if issue != "" {
		return ResumeIssue(issue)
	}
	if issue, err = s.checkTerminals(ctx, tx, orders); err != nil {
		return err
	}
	if issue != "" {
		return ResumeIssue(issue)
	}
	remote := local
	remote.Balances = v.Balances
	remote.OpenOrders = make([]ledger.Order, 0, len(v.OpenOrders))
	for _, o := range v.OpenOrders {
		remote.OpenOrders = append(remote.OpenOrders, o.Order)
	}
	if _, err := remote.Value(config.Replay, local.ObservedAt); err != nil {
		return ResumeIssue("INVALID_INVENTORY")
	}
	fills, issue := validatedFills(s.scope, orders, v.Fills, at)
	if issue != "" {
		return ResumeIssue(issue)
	}
	if issue = settlementIssue(local, remote, fills, orders, at); issue != "" {
		return ResumeIssue(issue)
	}
	unbooked, issue, err := s.unbookedFills(ctx, tx, fills, orders)
	if err != nil {
		return err
	}
	if issue != "" {
		return ResumeIssue(issue)
	}
	if len(unbooked) > 0 {
		return ResumeIssue("UNBOOKED_TRADE")
	}
	holds, err := readRiskHolds(ctx, tx, s.binding, 0)
	if err != nil {
		return err
	}
	for _, o := range orders {
		if finalOrder(o.Status) {
			if o.terminalSeenAt == 0 || (o.Status != "FILLED" && local.ObservedAt <= o.terminalSeenAt) {
				return ResumeIssue("TERMINAL_RECONCILIATION_REQUIRED")
			}
		} else if o.Side == "BUY" {
			return ResumeIssue("BUY_CLEANUP_PENDING")
		}
	}
	f.ReadySells, err = checkResumeHolds(local, orders, holds)
	if err != nil {
		return err
	}
	f.OpenSells, f.ClosedOrders, f.Fills = len(v.OpenOrders), len(v.ClosedOrders), len(fills)
	return nil
}

func checkResumeHolds(local ledger.Snapshot, orders map[inventoryOrderKey]mappedReplayOrder, holds []risk.Hold) (int, error) {
	free := map[string]decimal.Decimal{}
	for _, b := range local.Balances {
		free[b.Asset], _ = evidence.ParseAmount(b.Free, true)
	}
	ready := 0
	covered := map[inventoryOrderKey]bool{}
	for _, h := range holds {
		if h.State == "DISPATCHING" || h.State == "SUBMISSION_UNKNOWN" {
			return 0, ResumeIssue("UNRESOLVED_SUBMISSION")
		}
		if h.Side == "BUY" {
			return 0, ResumeIssue("BUY_CLEANUP_PENDING")
		}
		base := strings.TrimSuffix(h.Symbol, "USDT")
		remaining := h.OriginalQuantity
		if h.Side != "SELL" || h.Asset != base || !h.Fee.IsZero() || !h.NominalExposure.IsZero() {
			return 0, ResumeIssue("RESERVATION_DIFFERENCE")
		}
		switch h.State {
		case "READY":
			if h.ExternalOrderID != 0 || h.Reflected {
				return 0, ResumeIssue("RESERVATION_DIFFERENCE")
			}
			ready++
			free[base] = free[base].Sub(remaining)
			if free[base].IsNegative() {
				return 0, ResumeIssue("RESERVATION_DIFFERENCE")
			}
		case "ACKNOWLEDGED":
			key := inventoryOrderKey{h.Symbol, h.ExternalOrderID}
			o, ok := orders[key]
			if !ok || finalOrder(o.Status) || covered[key] {
				return 0, ResumeIssue("RESERVATION_DIFFERENCE")
			}
			done, _ := evidence.ParseAmount(o.Executed, true)
			remaining = remaining.Sub(done)
			covered[key] = true
		default:
			return 0, ResumeIssue("RESERVATION_DIFFERENCE")
		}
		if !remaining.IsPositive() || !h.Amount.Equal(remaining) {
			return 0, ResumeIssue("RESERVATION_DIFFERENCE")
		}
	}
	for k, o := range orders {
		if !finalOrder(o.Status) && !covered[k] {
			return 0, ResumeIssue("RESERVATION_DIFFERENCE")
		}
	}
	return ready, nil
}

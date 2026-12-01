package store

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/shopspring/decimal"
)

// Check the entire immutable terminal history and all definitive cancel replies before booking any inventory.
// A later open snapshot or a different cumulative quantity cannot reverse a terminal observation.
func (s *ReplaySender) checkTerminals(ctx context.Context, tx pgx.Tx, orders map[inventoryOrderKey]mappedReplayOrder) (string, error) {
	rows, err := tx.Query(ctx, `SELECT symbol,external_order_id,status,executed_quantity::text,seen_at FROM replay_order_terminals WHERE epoch=$1
        UNION ALL SELECT symbol,external_order_id,reply->>'status',reply->>'executed_qty',0 FROM replay_cancel_requests WHERE epoch=$1 AND reply IS NOT NULL`, s.scope.Epoch)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	for rows.Next() {
		var k inventoryOrderKey
		var status string
		var cumulative decimal.Decimal
		var seen int64
		if err = rows.Scan(&k.symbol, &k.id, &status, &cumulative, &seen); err != nil {
			return "", err
		}
		o, found := orders[k]
		done, _ := decimal.NewFromString(o.Executed)
		if !found || o.Status != status || !done.Equal(cumulative) {
			return "ORDER_EVIDENCE_CONFLICT", nil
		}
		if seen > 0 {
			o.terminalSeenAt = seen
			orders[k] = o
		}
	}
	return "", rows.Err()
}

// The first trustworthy terminal observation also resolves abandoned requests. Keep the economic release separate.
func recordReplayTerminals(ctx context.Context, tx pgx.Tx, orders map[inventoryOrderKey]mappedReplayOrder, at, checkID int64) (int64, error) {
	var latestClosure int64
	for _, o := range orders {
		if !finalOrder(o.Status) {
			continue
		}
		seen := o.terminalSeenAt
		if seen > 0 {
			if o.Status != "FILLED" {
				latestClosure = max(latestClosure, seen)
			}
			continue
		}
		err := tx.QueryRow(ctx, `INSERT INTO replay_order_terminals(intent_id,epoch,symbol,external_order_id,status,executed_quantity,seen_at,check_id)
            VALUES($1,$2,$3,$4,$5,$6::text::numeric,COALESCE((SELECT updated_at FROM replay_cancel_requests WHERE intent_id=$1 AND reply IS NOT NULL),$7),$8)
            RETURNING seen_at`, o.intentID, o.Scope.Epoch, o.Symbol, o.ID, o.Status, o.Executed, at, checkID).Scan(&seen)
		if err != nil {
			return 0, err
		}
		state := "REJECTED"
		if o.Status == "CANCELED" {
			state = "CONFIRMED"
		}
		_, err = tx.Exec(ctx, `UPDATE replay_cancel_requests SET state=$2,reason=$3,updated_at=greatest(updated_at,$4)
            WHERE intent_id=$1 AND state IN ('REQUESTED','UNKNOWN')`, o.intentID, state, "INVENTORY_"+o.Status, at)
		if err != nil {
			return 0, err
		}
		if o.Status != "FILLED" {
			latestClosure = max(latestClosure, seen)
		}
	}
	return latestClosure, nil
}

// Settle actual executions first, then release only what the verified terminal left unexecuted.
func releaseReplayTerminal(ctx context.Context, tx pgx.Tx, o mappedReplayOrder, checkID, observed int64) (bool, error) {
	var released, held bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM replay_terminal_releases WHERE intent_id=$1),
        EXISTS(SELECT 1 FROM reservations WHERE intent_id=$1)`, o.intentID).Scan(&released, &held)
	if err != nil {
		return false, err
	}
	if released {
		if held {
			return false, evidence.ErrCorrupt
		}
		return false, nil
	}
	if _, err = settleReplayOrder(ctx, tx, o, checkID, observed); err != nil {
		return false, err
	}
	var residual remainingHold
	err = tx.QueryRow(ctx, `DELETE FROM reservations WHERE intent_id=$1 RETURNING asset,amount::text,fee_buffer_usdt::text,exposure_usdt::text`, o.intentID).
		Scan(&residual.asset, &residual.amount, &residual.fee, &residual.exposure)
	if errors.Is(err, pgx.ErrNoRows) {
		done, _ := decimal.NewFromString(o.Executed)
		qty, _ := decimal.NewFromString(o.Quantity)
		if !done.Equal(qty) {
			return false, evidence.ErrCorrupt
		}
		residual.asset = "USDT"
		if o.Side == "SELL" {
			residual.asset = strings.TrimSuffix(o.Symbol, "USDT")
		}
	} else if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO replay_terminal_releases(intent_id,epoch,asset,amount,fee_buffer_usdt,exposure_usdt,check_id)
        VALUES($1,$2,$3,$4::text::numeric,$5::text::numeric,$6::text::numeric,$7)`, o.intentID, o.Scope.Epoch, residual.asset, residual.amount.String(), residual.fee.String(), residual.exposure.String(), checkID)
	return err == nil, err
}

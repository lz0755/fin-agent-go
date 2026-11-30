package store

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/shopspring/decimal"
)

type remainingHold struct {
	asset                 string
	amount, fee, exposure decimal.Decimal
}

// Scale the original approved fee without compounding rounding across fills. Round up to one atto-USDT.
func holdForRemaining(o mappedReplayOrder, price, size, remaining, originalFee decimal.Decimal) remainingHold {
	fee, remainder := originalFee.Mul(remaining).QuoRem(size, 18)
	if remainder.IsPositive() {
		fee = fee.Add(decimal.New(1, -18))
	}
	if o.Side == "SELL" {
		return remainingHold{asset: strings.TrimSuffix(o.Symbol, "USDT"), amount: remaining, fee: fee}
	}
	exposure := price.Mul(remaining)
	return remainingHold{asset: "USDT", amount: exposure.Add(fee), fee: fee, exposure: exposure}
}

// Resize only when the independent account observation and every fill agree.
// The booking transaction also carries the new risk version, proof and startup decision.
func settleReplayOrder(ctx context.Context, tx pgx.Tx, o mappedReplayOrder, checkID, observed int64) (bool, error) {
	price, _ := decimal.NewFromString(o.Price)
	size, _ := decimal.NewFromString(o.Quantity)
	done, _ := decimal.NewFromString(o.Executed)
	var settled, originalFee decimal.Decimal
	var held remainingHold
	var reflected, hasHold, hasProof bool
	var reflectedAt int64
	err := tx.QueryRow(ctx, `SELECT r.intent_id IS NOT NULL,COALESCE(r.asset,''),COALESCE(r.amount,0)::text,
        COALESCE(r.fee_buffer_usdt,0)::text,COALESCE(r.exposure_usdt,0)::text,COALESCE(r.reflected,false),COALESCE(m.reflected_at,0),
        f.intent_id IS NOT NULL,COALESCE(f.settled_quantity,0)::text,COALESCE(f.original_fee_usdt,r.fee_buffer_usdt,0)::text
        FROM intent_order_mappings m LEFT JOIN reservations r USING(intent_id) LEFT JOIN LATERAL
          (SELECT * FROM replay_fill_settlements WHERE intent_id=m.intent_id ORDER BY settled_quantity DESC LIMIT 1) f ON true
        WHERE m.intent_id=$1 AND (f.intent_id IS NULL OR f.original_quantity=$2::text::numeric)`, o.intentID, size.String()).
		Scan(&hasHold, &held.asset, &held.amount, &held.fee, &held.exposure, &reflected, &reflectedAt, &hasProof, &settled, &originalFee)
	if err != nil {
		return false, err
	}
	if settled.GreaterThan(done) {
		return false, evidence.ErrConflict
	}
	if !hasHold {
		if hasProof && done.Equal(size) && settled.Equal(done) && finalOrder(o.Status) {
			return false, nil
		}
		return false, evidence.ErrCorrupt
	}
	previous := holdForRemaining(o, price, size, size.Sub(settled), originalFee)
	if held.asset != previous.asset || !held.amount.Equal(previous.amount) || !held.fee.Equal(previous.fee) || !held.exposure.Equal(previous.exposure) {
		return false, evidence.ErrCorrupt
	}
	if settled.Equal(done) && reflected && reflectedAt == observed {
		return false, nil
	}
	remaining := size.Sub(done)
	next := holdForRemaining(o, price, size, remaining, originalFee)
	if remaining.IsZero() {
		if !finalOrder(o.Status) {
			return false, evidence.ErrConflict
		}
		_, err = tx.Exec(ctx, "DELETE FROM reservations WHERE intent_id=$1", o.intentID)
	} else {
		_, err = tx.Exec(ctx, `UPDATE reservations SET amount=$2::text::numeric,fee_buffer_usdt=$3::text::numeric,
            exposure_usdt=$4::text::numeric,reflected=true WHERE intent_id=$1`, o.intentID, next.amount.String(), next.fee.String(), next.exposure.String())
	}
	if err != nil {
		return false, err
	}
	if _, err = tx.Exec(ctx, "UPDATE intent_order_mappings SET reflected_at=$2 WHERE intent_id=$1", o.intentID, observed); err != nil {
		return false, err
	}
	if done.Equal(settled) {
		return true, nil
	} // Only the observation supporting this existing reserve changed.
	_, err = tx.Exec(ctx, `INSERT INTO replay_fill_settlements(intent_id,epoch,symbol,external_order_id,original_quantity,original_fee_usdt,settled_quantity,
        asset,previous_amount,remaining_amount,remaining_fee_usdt,check_id)
        VALUES($1,$2,$3,$4,$5::text::numeric,$6::text::numeric,$7::text::numeric,$8,$9::text::numeric,$10::text::numeric,$11::text::numeric,$12)`,
		o.intentID, o.Scope.Epoch, o.Symbol, o.ID, size.String(), originalFee.String(), done.String(), held.asset, held.amount.String(), next.amount.String(), next.fee.String(), checkID)
	return err == nil, err
}

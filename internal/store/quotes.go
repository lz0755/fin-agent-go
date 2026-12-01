package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

func (a Archive) SaveQuotes(ctx context.Context, quotes []evidence.Quote, asOf int64) error {
	return pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error { return saveQuotes(ctx, tx, a.Mode, quotes, asOf) })
}

func saveQuotes(ctx context.Context, tx pgx.Tx, mode config.Mode, quotes []evidence.Quote, asOf int64) error {
	if len(quotes) == 0 {
		return evidence.ErrInvalid
	}
	for _, q := range quotes {
		if _, err := q.Mid(mode, asOf); err != nil {
			return err
		}
		body, _ := json.Marshal(q)
		// A duplicate observation must have identical data.
		result, err := tx.Exec(ctx, `INSERT INTO market_quotes(venue,symbol,received_at,source_time,payload)
			VALUES($1,$2,$3,$4,$5) ON CONFLICT (venue,symbol,received_at) DO UPDATE
			SET payload=market_quotes.payload WHERE market_quotes.payload=EXCLUDED.payload`, q.Venue, q.Symbol, q.ReceivedAt, q.SourceTime, body)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return evidence.ErrConflict
		}
	}
	return nil
}
func (a Archive) Quote(ctx context.Context, symbol string) (evidence.Quote, error) {
	var q evidence.Quote
	if !evidence.Symbol(symbol) {
		return q, evidence.ErrInvalid
	}
	var b []byte
	err := a.Pool.QueryRow(ctx, `SELECT payload FROM market_quotes WHERE venue=$1 AND symbol=$2 ORDER BY received_at DESC LIMIT 1`, a.Mode.Venue(), symbol).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return q, evidence.ErrMissing
	}
	if err != nil {
		return q, err
	}
	if err = json.Unmarshal(b, &q); err != nil || q.Symbol != symbol {
		return q, evidence.ErrCorrupt
	}
	if _, err = q.Mid(a.Mode, q.ReceivedAt); err != nil {
		return q, evidence.ErrCorrupt
	}
	return q, nil
}

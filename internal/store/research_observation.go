package store

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
	"github.com/shopspring/decimal"
)

// RecordedQuote reads the exact observation selected by the research service.
func (a Archive) RecordedQuote(ctx context.Context, symbol string, received, asOf int64) (evidence.Quote, error) {
	var q evidence.Quote
	if !evidence.Symbol(symbol) || !evidence.ValidTime(received) || !evidence.ValidTime(asOf) || received > asOf {
		return q, evidence.ErrScope
	}
	var body []byte
	var source int64
	err := a.Pool.QueryRow(ctx, `SELECT source_time,payload FROM market_quotes WHERE venue=$1 AND symbol=$2 AND received_at=$3`,
		a.Mode.Venue(), symbol, received).Scan(&source, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return q, evidence.ErrMissing
	}
	if err != nil {
		return q, err
	}
	if jsonv2.Unmarshal(body, &q, jsonv2.RejectUnknownMembers(true)) != nil || q.Venue != a.Mode.Venue() || q.Symbol != symbol || q.ReceivedAt != received || q.SourceTime != source {
		return evidence.Quote{}, evidence.ErrCorrupt
	}
	if _, err = q.Mid(a.Mode, received); err != nil {
		return evidence.Quote{}, evidence.ErrCorrupt
	}
	if _, err = q.Mid(a.Mode, asOf); err != nil {
		return evidence.Quote{}, err
	}
	return q, nil
}

type RecordedAccount struct {
	Account    string            `json:"account_id"`
	Epoch      int64             `json:"account_epoch"`
	Version    int64             `json:"portfolio_version"`
	ObservedAt int64             `json:"observed_at"`
	Venue      string            `json:"venue"`
	Balances   []ledger.Balance  `json:"balances"`
	Positions  []ledger.Position `json:"managed_positions"`
	NAV        string            `json:"managed_nav"`
	OpenOrders []ledger.Order    `json:"open_orders"`
}

// RecordedSnapshot verifies the historical row and uses its saved portfolio
// version. Current-epoch state and prices can have changed since this observation.
func (a Accounts) RecordedSnapshot(ctx context.Context, epoch, observed, asOf int64) (RecordedAccount, error) {
	var out RecordedAccount
	if epoch < 1 || !evidence.ValidTime(observed) || !evidence.ValidTime(asOf) || observed > asOf {
		return out, evidence.ErrScope
	}
	var body []byte
	var hash, nav string
	err := a.Pool.QueryRow(ctx, `SELECT portfolio_version,state_hash,managed_nav::text,
        CASE WHEN octet_length(payload::text)<=65536 THEN payload END FROM account_snapshots
        WHERE mode=$1 AND account_id=$2 AND epoch=$3 AND observed_at=$4`,
		a.Mode, a.AccountID, epoch, observed).Scan(&out.Version, &hash, &nav, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, evidence.ErrMissing
	}
	if err != nil {
		return out, err
	}
	if body == nil {
		return out, evidence.ErrTooLarge
	}
	var snap ledger.Snapshot
	if jsonv2.Unmarshal(body, &snap, jsonv2.RejectUnknownMembers(true)) != nil || snap.ObservedAt != observed || snap.Venue != a.Mode.Venue() || out.Version < 1 {
		return out, evidence.ErrCorrupt
	}
	view, err := snap.Value(a.Mode, observed)
	stored, navErr := decimal.NewFromString(nav)
	if err != nil || navErr != nil || stored.String() != view.NAV || snap.BusinessHash() != hash {
		return out, evidence.ErrCorrupt
	}
	if asOf != observed {
		if _, err = snap.Value(a.Mode, asOf); err != nil {
			return out, err
		}
	}
	out.Account, out.Epoch, out.ObservedAt, out.Venue = a.AccountID, epoch, observed, snap.Venue
	out.Balances, out.Positions, out.NAV, out.OpenOrders = snap.Balances, view.Managed, view.NAV, snap.OpenOrders
	return out, nil
}

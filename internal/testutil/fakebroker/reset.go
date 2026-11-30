package fakebroker

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/ledger"
)

// Reset is a fixture control, never an application protocol method. Retain the old book
// for read-only evidence. Install matching receipts on both books in one venue transaction.
func (b *Book) Reset(ctx context.Context, next broker.Scope, funds []ledger.Balance) (*Book, error) {
	return b.reset(ctx, next, funds, "RETAINED")
}

// ResetPurgingHistory models a venue reset that actually erases the old orders and trades.
func (b *Book) ResetPurgingHistory(ctx context.Context, next broker.Scope, funds []ledger.Balance) (*Book, error) {
	return b.reset(ctx, next, funds, "PURGED")
}

func (b *Book) reset(ctx context.Context, next broker.Scope, funds []ledger.Balance, history string) (*Book, error) {
	if next.Venue != b.scope.Venue || next.AccountID != b.scope.AccountID || next.Epoch <= b.scope.Epoch {
		return nil, evidence.ErrScope
	}
	if _, _, err := openingFunds(funds); err != nil {
		return nil, err
	}
	err := pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		old, err := b.load(ctx, tx)
		if err != nil {
			return err
		}
		if old.RetiredBy != nil {
			return evidence.ErrConflict
		}
		receipt := &broker.EpochReceipt{ID: rand.Text(), Previous: b.scope, Next: next, History: history, At: time.Now().UnixMilli()}
		if old.OpenedBy != nil {
			receipt.PreviousOpeningID = old.OpenedBy.ID
		}
		if history == "PURGED" {
			old = state{OpenedBy: old.OpenedBy, SubmitReceipts: old.SubmitReceipts, CancelReceipts: old.CancelReceipts, Lookups: old.Lookups}
		}
		old.RetiredBy = receipt
		before, err := json.Marshal(old)
		if err != nil {
			return err
		}
		after, err := json.Marshal(state{OpenedBy: receipt, OpeningBalances: funds})
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE fake_broker_books SET ledger=$4 WHERE "+key, b.scope.Venue, b.scope.AccountID, b.scope.Epoch, before); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO fake_broker_books(venue,account_id,account_epoch,script,ledger) VALUES($1,$2,$3,'{}',$4)`,
			next.Venue, next.AccountID, next.Epoch, after)
		return err
	})
	if err != nil {
		return nil, err
	}
	return Open(ctx, b.pool, next, Script{})
}

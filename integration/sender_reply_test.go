//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
)

// Exercise the worker's own trust boundary after the fixture has accepted a real request.
type changedReply struct {
	*countedVenue
	afterSubmit func(broker.ExternalOrder) (broker.ExternalOrder, error)
	afterLookup func(broker.ExternalOrder) broker.ExternalOrder
}

func (v *changedReply) Submit(ctx context.Context, r broker.LimitOrder) (broker.ExternalOrder, error) {
	o, err := v.countedVenue.Submit(ctx, r)
	if err != nil {
		return o, err
	}
	return v.afterSubmit(o)
}
func (v *changedReply) Lookup(ctx context.Context, r broker.OrderRef) (broker.ExternalOrder, error) {
	o, err := v.countedVenue.Lookup(ctx, r)
	if err == nil && v.afterLookup != nil {
		o = v.afterLookup(o)
	}
	return o, err
}

func TestReplaySenderAmbiguousRepliesKeepReserve(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(broker.ExternalOrder) (broker.ExternalOrder, error)
	}{
		{"wrong_epoch", func(o broker.ExternalOrder) (broker.ExternalOrder, error) { o.Scope.Epoch++; return o, nil }},
		{"inconsistent_fill", func(o broker.ExternalOrder) (broker.ExternalOrder, error) { o.Status = "FILLED"; return o, nil }},
		{"ambiguous_rejection", func(o broker.ExternalOrder) (broker.ExternalOrder, error) {
			return o, errors.Join(broker.ErrRejected, broker.ErrOutcomeUnknown)
		}},
		{"order_and_rejection", func(o broker.ExternalOrder) (broker.ExternalOrder, error) {
			return o, broker.ErrRejected
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			v := &changedReply{countedVenue: f.venue, afterSubmit: tc.change, afterLookup: func(o broker.ExternalOrder) broker.ExternalOrder { o.Quantity = "0.7"; return o }}
			s, err := store.OpenReplaySender(t.Context(), f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			i, err := s.Wake(t.Context(), f.event)
			if !errors.Is(err, broker.ErrOutcomeUnknown) || i.State != "SUBMISSION_UNKNOWN" {
				t.Fatal(i, err)
			}
			f.clock.Add(1000)
			i, err = s.LookupUnknown(t.Context(), f.event)
			if !errors.Is(err, evidence.ErrConflict) || i.State != "SUBMISSION_UNKNOWN" {
				t.Fatal(i, err)
			}
			f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 0, "60.06"}, 1, 1, 1, 1)
			v.afterLookup = nil
			f.clock.Add(2000)
			i, err = s.LookupUnknown(t.Context(), f.event)
			if err != nil || i.State != "ACKNOWLEDGED" {
				t.Fatal(i, err)
			}
			f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 2)
		})
	}
}

func TestReplaySenderChecksExistingMapping(t *testing.T) {
	for _, externalID := range []int64{1, 99} {
		name := "same"
		if externalID != 1 {
			name = "conflict"
		}
		t.Run(name, func(t *testing.T) {
			f := newSenderFixture(t, "BUY", fakebroker.Script{})
			v := &changedReply{countedVenue: f.venue, afterSubmit: func(o broker.ExternalOrder) (broker.ExternalOrder, error) {
				err := pgx.BeginFunc(t.Context(), f.a.book.Pool, func(tx pgx.Tx) error {
					if _, err := tx.Exec(t.Context(), "SELECT epoch FROM account_epochs WHERE epoch=$1 FOR UPDATE", f.a.b.Epoch); err != nil {
						return err
					}
					if _, err := tx.Exec(t.Context(), `INSERT INTO intent_order_mappings(intent_id,mode,account_id,epoch,symbol,external_order_id)
						VALUES($1,$2,$3,$4,$5,$6)`, f.intent.ID, f.a.b.Environment, f.a.b.AccountID, f.a.b.Epoch, o.Symbol, externalID); err != nil {
						return err
					}
					_, err := tx.Exec(t.Context(), "UPDATE account_epochs SET portfolio_version=portfolio_version+1 WHERE epoch=$1", f.a.b.Epoch)
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				return o, nil
			}}
			s, err := store.OpenReplaySender(t.Context(), f.cfg, v)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			i, err := s.Wake(t.Context(), f.event)
			if externalID == 1 {
				if err != nil || i.State != "ACKNOWLEDGED" {
					t.Fatal(i, err)
				}
				f.check(t, senderRows{"ACKNOWLEDGED", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 0)
			} else {
				if !errors.Is(err, evidence.ErrConflict) || i != (store.Intent{}) {
					t.Fatal(i, err)
				}
				i, err = s.Wake(t.Context(), f.event)
				if err != nil || i.State != "SUBMISSION_UNKNOWN" {
					t.Fatal(i, err)
				}
				f.clock.Add(1000)
				if _, err = s.LookupUnknown(t.Context(), f.event); !errors.Is(err, evidence.ErrConflict) {
					t.Fatal(err)
				}
				f.check(t, senderRows{"SUBMISSION_UNKNOWN", 1, 1, 1, 1, "60.06"}, 1, 1, 1, 1)
			}
			var stored int64
			if err = f.a.book.Pool.QueryRow(t.Context(), "SELECT external_order_id FROM intent_order_mappings WHERE intent_id=$1", f.intent.ID).Scan(&stored); err != nil || stored != externalID {
				t.Fatal(stored, err)
			}
		})
	}
}

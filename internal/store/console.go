package store

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/risk"
)

var ErrConsoleEpoch = errors.New("SESSION_EPOCH_CHANGED")

type ProposalPreview struct {
	AccountAt int64  `json:"account_as_of"`
	QuoteAt   int64  `json:"quote_as_of"`
	Version   int64  `json:"portfolio_version"`
	Gross     string `json:"gross_usdt"`
	Fee       string `json:"fee_buffer_usdt"`
	Asset     string `json:"reserve_asset"`
	Amount    string `json:"reserve_amount"`
}
type ProposalCard struct {
	proposal.Version
	ResearchRunID string           `json:"research_run_id,omitempty"`
	ResearchAsOf  int64            `json:"research_as_of,omitempty"`
	State         string           `json:"state"`
	Preview       *ProposalPreview `json:"preview,omitempty"`
	PreviewIssue  string           `json:"preview_issue,omitempty"`
}
type ConsoleProposal struct {
	proposal.Reference
	Symbol   string `json:"symbol"`
	Side     string `json:"side"`
	Quantity string `json:"quantity"`
	Price    string `json:"limit_price"`
	State    string `json:"state"`
	Expires  int64  `json:"expires_at"`
}
type ConsoleBoard struct {
	Binding          proposal.Binding  `json:"binding"`
	Account          AccountState      `json:"account"`
	Proposals        []ConsoleProposal `json:"proposals"`
	Orders           OrderReport       `json:"orders"`
	RecoveryRequired bool              `json:"recovery_required"`
	Pending          int64             `json:"pending_count"`
	OpenOrders       int               `json:"open_order_count"`
	ServerTime       int64             `json:"server_time"`
}

func (r RiskResumer) ConsoleBinding(ctx context.Context) (proposal.Binding, error) {
	b := proposal.Binding{Environment: r.Accounts.Mode, AccountID: r.Accounts.AccountID, OwnerID: r.Owner}
	if b.Environment != config.Replay || !config.ValidIdentifier(b.AccountID) || !config.ValidIdentifier(b.OwnerID) {
		return b, evidence.ErrScope
	}
	err := r.Accounts.Pool.QueryRow(ctx, "SELECT epoch FROM account_epochs WHERE mode=$1 AND account_id=$2 AND active", b.Environment, b.AccountID).Scan(&b.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		err = evidence.ErrMissing
	}
	return b, err
}
func (r RiskResumer) checkBinding(ctx context.Context, b proposal.Binding) error {
	current, err := r.ConsoleBinding(ctx)
	if err != nil {
		return err
	}
	if current != b {
		return ErrConsoleEpoch
	}
	return nil
}
func (r RiskResumer) ConsoleBoard(ctx context.Context, b proposal.Binding) (ConsoleBoard, error) {
	out := ConsoleBoard{Binding: b, Proposals: []ConsoleProposal{}}
	if err := r.checkBinding(ctx, b); err != nil {
		return out, err
	}
	var err error
	out.Account, err = r.Accounts.Current(ctx)
	if err != nil {
		return out, err
	}
	out.Orders, err = r.Accounts.orders(ctx, b.OwnerID)
	if err != nil {
		return out, err
	}
	if out.Account.Epoch != b.Epoch || out.Orders.Epoch != b.Epoch {
		return out, ErrConsoleEpoch
	}
	recovery, err := r.Accounts.RecoveryStatus(ctx, r.RuntimeDir)
	if err != nil {
		return out, err
	}
	out.RecoveryRequired = recovery.Required
	rows, err := r.Accounts.Pool.Query(ctx, `SELECT h.proposal_id,h.current_version,v.payload_hash,t->>'symbol',t->>'side',t->>'quantity',t->>'limit_price',h.state,(t->>'expires_at')::bigint,count(*) FILTER(WHERE h.state='PENDING_APPROVAL') OVER()
        FROM proposal_heads h JOIN proposal_versions v ON (v.proposal_id,v.version)=(h.proposal_id,h.current_version)
        CROSS JOIN LATERAL (SELECT convert_from(v.payload,'UTF8')::jsonb AS t) terms
        WHERE h.mode=$1 AND h.account_id=$2 AND h.epoch=$3 AND h.owner_id=$4
        ORDER BY (t->>'issued_at')::bigint DESC,h.proposal_id LIMIT 100`, b.Environment, b.AccountID, b.Epoch, b.OwnerID)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var ref ConsoleProposal
		if err = rows.Scan(&ref.ProposalID, &ref.Version, &ref.PayloadHash, &ref.Symbol, &ref.Side, &ref.Quantity, &ref.Price, &ref.State, &ref.Expires, &out.Pending); err != nil {
			return out, err
		}
		out.Proposals = append(out.Proposals, ref)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	out.OpenOrders = len(out.Account.Snapshot.OpenOrders)
	out.ServerTime = r.nowMillis()
	return out, nil
}

func previewProposal(ctx context.Context, tx pgx.Tx, v proposal.Version, at int64) (ProposalPreview, error) {
	var out ProposalPreview
	rules, err := proposal.ReplayRules(v.Payload.Symbol)
	if err != nil {
		return out, err
	}
	if err = v.CheckReview(v.Reference(), v.Payload.Binding, at, rules); err != nil {
		return out, err
	}
	review, err := reviewReplayCapacity(ctx, tx, v, at)
	if err != nil {
		return out, err
	}
	observed, protection, err := latestProtection(ctx, tx, v.Payload.Binding)
	if err != nil {
		return out, err
	}
	if observed != review.AccountAsOf {
		return out, evidence.ErrStale
	}
	if err = review.checkInputs(v, review.PortfolioVersion, at); err != nil {
		return out, err
	}
	if err = review.applyReplayDrawdown(protection, v.Payload.Side, at); err != nil {
		return out, err
	}
	if review.capacity.Reason != risk.Allow {
		return out, review.capacity.Reason
	}
	hold, err := review.reservation(v)
	if err != nil {
		return out, err
	}
	return ProposalPreview{AccountAt: review.AccountAsOf, QuoteAt: review.QuoteAsOf, Version: review.PortfolioVersion,
		Gross: review.capacity.Gross.String(), Fee: review.FeeBufferUSDT, Asset: hold.asset, Amount: hold.amount}, nil
}

func (r RiskResumer) ConsoleProposal(ctx context.Context, b proposal.Binding, id string) (ProposalCard, error) {
	var card ProposalCard
	if !config.ValidIdentifier(id) {
		return card, evidence.ErrInvalid
	}
	if err := r.checkBinding(ctx, b); err != nil {
		return card, err
	}
	err := pgx.BeginTxFunc(ctx, r.Accounts.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		h, err := readHead(ctx, tx, b, id)
		if err != nil {
			return err
		}
		card.Version, card.State, card.ResearchRunID = h.Version, h.State, h.ResearchRunID
		if h.ResearchRunID != "" {
			if err := tx.QueryRow(ctx, `SELECT (spec->'bindings'->>'as_of')::bigint FROM research_runs WHERE run_id=$1 AND account_id=$2`, h.ResearchRunID, b.AccountID).Scan(&card.ResearchAsOf); err != nil {
				return err
			}
		}
		var preview ProposalPreview
		err = tx.QueryRow(ctx, "SELECT facts FROM replay_proposal_previews WHERE proposal_id=$1 AND version=$2 AND payload_hash=$3", id, h.Version.Payload.Version, h.Version.PayloadHash).Scan(&preview)
		if errors.Is(err, pgx.ErrNoRows) {
			if h.State != pending {
				return nil
			}
			preview, err = previewProposal(ctx, tx, h.Version, r.nowMillis())
			if err != nil {
				var reason risk.Reason
				if errors.As(err, &reason) {
					card.PreviewIssue = reason.Error()
					return nil
				}
				// Keep verified historical terms visible when today's inputs prevent a new precheck.
				for _, issue := range []error{proposal.ErrTerms, proposal.ErrRules, proposal.ErrExpired, proposal.ErrTime, evidence.ErrStale, evidence.ErrMissing} {
					if errors.Is(err, issue) {
						card.PreviewIssue = issue.Error()
						return nil
					}
				}
			}
		}
		if err != nil {
			return err
		}
		card.Preview = &preview
		return nil
	})
	return card, err
}

// Request fields can select displayed terms. Identity, environment, epoch and rule book come only from the server.
type ConsoleAction struct {
	Key      string `json:"request_key"`
	Number   int64  `json:"version,omitempty"`
	Hash     string `json:"payload_hash,omitempty"`
	Symbol   string `json:"symbol,omitempty"`
	Price    string `json:"limit_price,omitempty"`
	Quantity string `json:"quantity,omitempty"`
	Amount   string `json:"quote_amount,omitempty"`
	Expected string `json:"expected_state,omitempty"`
}
type ConsoleReceipt struct {
	Key        string         `json:"request_key"`
	Action     string         `json:"action"`
	ProposalID string         `json:"proposal_id,omitempty"`
	Version    int64          `json:"version,omitempty"`
	Intent     *Intent        `json:"intent,omitempty"`
	Cancel     *CancelRequest `json:"cancel,omitempty"`
	State      string         `json:"state,omitempty"`
	Issue      string         `json:"error,omitempty"`
}

func (r RiskResumer) ConsoleReceipt(ctx context.Context, b proposal.Binding, key string) (ConsoleReceipt, error) {
	var receipt ConsoleReceipt
	if !config.ValidIdentifier(key) {
		return receipt, evidence.ErrInvalid
	}
	if err := r.checkBinding(ctx, b); err != nil {
		return receipt, err
	}
	err := r.Accounts.Pool.QueryRow(ctx, "SELECT reply FROM replay_console_actions WHERE (mode,account_id,epoch,actor,request_key)=($1,$2,$3,$4,$5)", b.Environment, b.AccountID, b.Epoch, b.OwnerID, key).Scan(&receipt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = evidence.ErrMissing
	}
	return receipt, err
}

func (r RiskResumer) ConsoleWrite(ctx context.Context, session proposal.Binding, action, id string, intentID int64, in ConsoleAction) (ConsoleReceipt, error) {
	var result ConsoleReceipt
	if !config.ValidIdentifier(in.Key) {
		return result, evidence.ErrInvalid
	}
	body, err := json.Marshal(struct {
		Action, ID string
		IntentID   int64
		Input      ConsoleAction
	}{action, id, intentID, in})
	if err != nil {
		return result, err
	}
	digest := evidence.Hash(body)
	err = r.withReview(ctx, func(tx pgx.Tx, b proposal.Binding, version int64, _ *os.File) error {
		if b != session {
			return ErrConsoleEpoch
		}
		var prior string
		var epoch int64
		err := tx.QueryRow(ctx, "SELECT request_hash,epoch,reply FROM replay_console_actions WHERE (mode,account_id,actor,request_key)=($1,$2,$3,$4)", b.Environment, b.AccountID, b.OwnerID, in.Key).Scan(&prior, &epoch, &result)
		if err == nil {
			if prior != digest || epoch != b.Epoch {
				return evidence.ErrConflict
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		book := Proposals{Pool: r.Accounts.Pool, Now: r.Now, tx: tx, ResearchCheck: r.ResearchCheck}
		result = ConsoleReceipt{Key: in.Key, Action: action, ProposalID: id}
		err = r.applyConsoleAction(ctx, tx, book, b, version, action, id, intentID, in, &result)
		if err != nil {
			var denied risk.Reason
			// Confirm already wrote the negative risk decision. Commit it with the failed request receipt.
			if action != "approve" || !errors.As(err, &denied) {
				return err
			}
			result.Issue = denied.Error()
		}
		_, err = tx.Exec(ctx, `INSERT INTO replay_console_actions(mode,account_id,epoch,actor,request_key,action,request_hash,reply,recorded_at)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, b.Environment, b.AccountID, b.Epoch, b.OwnerID, in.Key, action, digest, result, r.nowMillis())
		return err
	})
	if err != nil {
		return ConsoleReceipt{}, err
	}
	return result, nil
}

func (r RiskResumer) applyConsoleAction(ctx context.Context, tx pgx.Tx, book Proposals, b proposal.Binding, portfolio int64, action, id string, intentID int64, in ConsoleAction, result *ConsoleReceipt) error {
	ref := proposal.Reference{ProposalID: id, Version: in.Number, PayloadHash: in.Hash}
	var v proposal.Version
	var err error
	switch action {
	case "fixed", "manual-reduction":
		draft := proposal.Draft{Symbol: "ETHUSDT", Side: "BUY", LimitPrice: "100", QuoteAmount: "25"}
		if action == "manual-reduction" {
			draft = proposal.Draft{Symbol: in.Symbol, Side: "SELL", LimitPrice: in.Price, Quantity: in.Quantity}
		}
		rules, err := proposal.ReplayRules(draft.Symbol)
		if err != nil {
			return err
		}
		v, err = book.Create(ctx, b, "p-"+rand.Text(), draft, rules)
		if err != nil {
			return err
		}
	case "cancel":
		return requestConsoleCancel(ctx, tx, book, b, portfolio, intentID, in, result)
	default:
		if !config.ValidIdentifier(id) || in.Number < 1 || len(in.Hash) != 64 {
			return evidence.ErrInvalid
		}
		h, readErr := readHead(ctx, tx, b, id)
		if readErr != nil {
			return readErr
		}
		if h.Version.Reference() != ref {
			return proposal.ErrReference
		}
		rules, ruleErr := proposal.ReplayRules(h.Version.Payload.Symbol)
		if ruleErr != nil {
			return ruleErr
		}
		switch action {
		case "revise":
			v, err = book.ReviseAmount(ctx, b, ref, in.Amount, rules)
		case "reject":
			if h.State != "REJECTED" {
				if err = changePending(ctx, tx, ref, ref.Version, "REJECTED"); err != nil {
					return err
				}
				if err = auditProposal(ctx, tx, h.Version, "REJECTED", r.nowMillis(), nil); err != nil {
					return err
				}
			}
			result.Version, result.State = ref.Version, "REJECTED"
			return nil
		case "approve":
			i, err := book.ConfirmReplayCapacity(ctx, b, ref, rules)
			if err != nil {
				return err
			}
			result.Intent, result.Version, result.State = &i, ref.Version, approved
			return nil
		default:
			return evidence.ErrInvalid
		}
	}
	if err != nil {
		return err
	}
	err = saveProposalPreview(ctx, tx, v, r.nowMillis())
	result.ProposalID, result.Version, result.State = v.Payload.ProposalID, v.Payload.Version, pending
	return err
}

func saveProposalPreview(ctx context.Context, tx pgx.Tx, v proposal.Version, at int64) error {
	pre, err := previewProposal(ctx, tx, v, at)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO replay_proposal_previews(proposal_id,version,payload_hash,facts) VALUES($1,$2,$3,$4)", v.Payload.ProposalID, v.Payload.Version, v.PayloadHash, pre)
	return err
}

func requestConsoleCancel(ctx context.Context, tx pgx.Tx, book Proposals, b proposal.Binding, portfolio, id int64, in ConsoleAction, result *ConsoleReceipt) error {
	var i Intent
	err := tx.QueryRow(ctx, `SELECT i.intent_id,i.client_order_id,i.state FROM order_intents i JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
        WHERE i.intent_id=$1 AND (h.mode,h.account_id,h.epoch,h.owner_id)=($2,$3,$4,$5) AND a.actor=h.owner_id`, id, b.Environment, b.AccountID, b.Epoch, b.OwnerID).Scan(&i.ID, &i.ClientOrderID, &i.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return evidence.ErrScope
	}
	if err != nil {
		return err
	}
	if i.State != in.Expected {
		return ErrOrderNotOpen
	}
	switch in.Expected {
	case "READY":
		s := ReplaySender{scope: broker.Scope{Venue: b.Environment.Venue(), AccountID: b.AccountID, Epoch: b.Epoch}}
		if err = s.move(ctx, tx, dispatchSelection{intent: i}, "ABORTED", "OPERATOR_CANCEL_UNSENT", book.nowMillis(), portfolio, map[string]string{"actor": b.OwnerID, "request_key": in.Key}); err != nil {
			return err
		}
		i.State = "ABORTED"
		result.Intent = &i
		result.State = i.State
	case "ACKNOWLEDGED":
		c, err := book.RequestReplayCancel(ctx, b, id, in.Key)
		if err != nil {
			return err
		}
		result.Cancel = &c
		result.State = c.State
	default:
		return ErrOrderNotOpen
	}
	return nil
}

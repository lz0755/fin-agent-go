package tools

import (
	"context"
	"slices"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// A model may name a returned version. ReceiptID disambiguates an identical
// version selected by more than one tool call.
type NewsCitation struct {
	EvidenceID string `json:"evidence_id"`
	ReceiptID  string `json:"receipt_id,omitempty"`
}
type VerifiedCitation struct {
	ReceiptID string `json:"receipt_id"`
	NewsBasis
	NewsItem
}

// VerifyNewsCitations takes the research runner's successful tool receipts
// separately from the model's references. Each selected search is reconstructed
// from local artifacts. A failed check returns no partially verified list.
func VerifyNewsCitations(ctx context.Context, archive store.Archive, accounts store.Accounts, scope Scope, receipts []NewsReceipt, refs []NewsCitation) ([]VerifiedCitation, error) {
	if err := scope.validate(); err != nil {
		return nil, err
	}
	if archive.Mode != config.Replay || accounts.Mode != archive.Mode || !config.ValidIdentifier(accounts.AccountID) || !slices.Contains(scope.Tools, Search) {
		return nil, evidence.ErrScope
	}
	if receipts == nil || refs == nil || len(receipts) > 32 || len(refs) > 64 {
		return nil, evidence.ErrInvalid
	}
	s := sources{scope: scope, archive: archive, accounts: accounts}
	requests := make(map[string]NewsRequest, len(receipts))
	versions := make(map[string][]VerifiedCitation)
	for _, receipt := range receipts {
		if !evidence.DigestPattern.MatchString(receipt.ID) {
			return nil, ErrReceipt
		}
		if p, seen := requests[receipt.ID]; seen {
			if p != receipt.Request {
				return nil, ErrReceipt
			}
			continue
		}
		got, err := s.news(ctx, receipt.Request)
		if err != nil {
			return nil, err
		}
		if got.Receipt != receipt {
			return nil, ErrReceipt
		}
		requests[receipt.ID] = receipt.Request
		for _, item := range got.Items {
			versions[item.ID] = append(versions[item.ID], VerifiedCitation{receipt.ID, got.NewsBasis, item})
		}
	}
	out := make([]VerifiedCitation, 0, len(refs))
	for _, ref := range refs {
		if !evidence.DigestPattern.MatchString(ref.EvidenceID) || ref.ReceiptID != "" && !evidence.DigestPattern.MatchString(ref.ReceiptID) {
			return nil, ErrCitation
		}
		matches := versions[ref.EvidenceID]
		if ref.ReceiptID == "" {
			if len(matches) != 1 {
				return nil, ErrCitation
			}
			out = append(out, matches[0])
			continue
		}
		idx := slices.IndexFunc(matches, func(m VerifiedCitation) bool { return m.ReceiptID == ref.ReceiptID })
		if idx < 0 {
			return nil, ErrCitation
		}
		out = append(out, matches[idx])
	}
	return out, nil
}

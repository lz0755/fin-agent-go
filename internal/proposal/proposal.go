// Package proposal builds and reviews versioned LIMIT/GTC terms without changing account state.
package proposal

import (
	"encoding/json"
	"errors"
	"math"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/shopspring/decimal"
)

const (
	schema               = "order-proposal/v1"
	validityMillis int64 = 120000
)

var (
	ErrTerms     = errors.New("INVALID_PROPOSAL_TERMS")
	ErrRules     = errors.New("INVALID_MARKET_RULES")
	ErrReference = errors.New("PROPOSAL_VERSION_MISMATCH")
	ErrIntegrity = errors.New("PROPOSAL_INTEGRITY_FAILURE")
	ErrExpired   = errors.New("PROPOSAL_EXPIRED")
	ErrTime      = errors.New("INVALID_REVIEW_TIME")
)

// Binding comes from the authenticated server session and active account ledger.
type Binding struct {
	OwnerID     string      `json:"owner_id"`
	AccountID   string      `json:"account_id"`
	Epoch       int64       `json:"account_epoch"`
	Environment config.Mode `json:"environment"`
}

func (b Binding) valid() bool {
	return config.ValidIdentifier(b.OwnerID) && config.ValidIdentifier(b.AccountID) && b.Epoch > 0 && b.Environment.Venue() != ""
}

// Draft specifies a base quantity or a gross quote amount in USDT before fees.
type Draft struct {
	Symbol      string `json:"symbol"`
	Side        string `json:"side"`
	LimitPrice  string `json:"limit_price"`
	Quantity    string `json:"quantity,omitempty"`
	QuoteAmount string `json:"quote_amount,omitempty"`
}

// Field order and compact UTF-8 JSON are part of the v1 hash contract.
type Payload struct {
	Schema     string `json:"schema_version"`
	ProposalID string `json:"proposal_id"`
	Version    int64  `json:"version"`
	Binding
	Symbol      string `json:"symbol"`
	Side        string `json:"side"`
	OrderType   string `json:"order_type"`
	TimeInForce string `json:"time_in_force"`
	LimitPrice  string `json:"limit_price"`
	Quantity    string `json:"quantity"`
	IssuedAt    int64  `json:"issued_at"`
	ExpiresAt   int64  `json:"expires_at"`
}

type Version struct {
	Payload     Payload `json:"payload"`
	PayloadHash string  `json:"payload_hash"`
}

// Reference is the selection returned by the client. The current Version must be loaded by the server.
type Reference struct {
	ProposalID  string `json:"proposal_id"`
	Version     int64  `json:"version"`
	PayloadHash string `json:"payload_hash"`
}

func (v Version) Reference() Reference {
	return Reference{v.Payload.ProposalID, v.Payload.Version, v.PayloadHash}
}

// Amounts returns the canonical limit price and base quantity covered by the payload hash.
func (p Payload) Amounts() (decimal.Decimal, decimal.Decimal, error) {
	price, e1 := evidence.ParseAmount(p.LimitPrice, false)
	qty, e2 := evidence.ParseAmount(p.Quantity, false)
	if e1 != nil || e2 != nil || price.String() != p.LimitPrice || qty.String() != p.Quantity {
		return decimal.Zero, decimal.Zero, ErrTerms
	}
	return price, qty, nil
}

func (p Payload) GrossNotional() (string, error) {
	price, qty, err := p.Amounts()
	if err != nil {
		return "", err
	}
	return price.Mul(qty).String(), nil
}

func (p Payload) digest() (string, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return evidence.Hash(data), nil
}

func New(id string, b Binding, issuedAt int64, d Draft, snapshot RuleSnapshot) (Version, error) {
	return makeVersion(id, 1, b, issuedAt, d, snapshot)
}

func makeVersion(id string, number int64, b Binding, issuedAt int64, d Draft, snapshot RuleSnapshot) (Version, error) {
	if !b.valid() || !config.ValidIdentifier(id) || !evidence.Symbol(d.Symbol) {
		return Version{}, evidence.ErrInvalid
	}
	if !evidence.ValidTime(issuedAt) || !evidence.ValidTime(issuedAt+validityMillis) {
		return Version{}, ErrTime
	}
	r, err := snapshot.forSymbol(b.Environment, d.Symbol)
	if err != nil {
		return Version{}, err
	}
	price, qty, err := r.normalize(d)
	if err != nil {
		return Version{}, err
	}
	p := Payload{
		Schema: schema, ProposalID: id, Version: number, Binding: b,
		Symbol: d.Symbol, Side: d.Side, OrderType: "LIMIT", TimeInForce: "GTC",
		LimitPrice: price.String(), Quantity: qty.String(), IssuedAt: issuedAt, ExpiresAt: issuedAt + validityMillis,
	}
	// A rounded price or quote-derived quantity may exceed the wire format's digit limits.
	if _, _, err := p.Amounts(); err != nil {
		return Version{}, err
	}
	hash, err := p.digest()
	if err != nil {
		return Version{}, err
	}
	return Version{p, hash}, nil
}

// CheckReference binds a read of an existing decision to its exact terms and owner.
// Starting a new decision also requires CheckReview with current time and rules.
func (v Version) CheckReference(ref Reference, b Binding) error {
	p := v.Payload
	if !b.valid() || p.Binding != b {
		return evidence.ErrScope
	}
	if p.Schema != schema || !config.ValidIdentifier(p.ProposalID) || p.Version < 1 || !evidence.Symbol(p.Symbol) ||
		(p.Side != "BUY" && p.Side != "SELL") || p.OrderType != "LIMIT" || p.TimeInForce != "GTC" ||
		!evidence.ValidTime(p.IssuedAt) || !evidence.ValidTime(p.ExpiresAt) || p.ExpiresAt != p.IssuedAt+validityMillis {
		return ErrIntegrity
	}
	if _, _, err := p.Amounts(); err != nil {
		return ErrIntegrity
	}
	hash, err := p.digest()
	if err != nil || hash != v.PayloadHash {
		return ErrIntegrity
	}
	if ref != v.Reference() {
		return ErrReference
	}
	return nil
}

func (v Version) checkSelection(ref Reference, b Binding, now int64) error {
	if err := v.CheckReference(ref, b); err != nil {
		return err
	}
	if !evidence.ValidTime(now) || now < v.Payload.IssuedAt {
		return ErrTime
	}
	if now >= v.Payload.ExpiresAt {
		return ErrExpired
	}
	return nil
}

// CheckReview checks the current version against the selection and current static rules.
// It performs no state transition or account risk check.
func (v Version) CheckReview(ref Reference, b Binding, now int64, snapshot RuleSnapshot) error {
	if err := v.checkSelection(ref, b, now); err != nil {
		return err
	}
	r, err := snapshot.forSymbol(b.Environment, v.Payload.Symbol)
	if err != nil {
		return err
	}
	price, qty, err := v.Payload.Amounts()
	if err != nil {
		return err
	}
	return r.check(price, qty)
}

// ReviseAmount returns a candidate successor. Only a transaction on the pending head can install it.
func (v Version) ReviseAmount(ref Reference, b Binding, now int64, quoteAmount string, snapshot RuleSnapshot) (Version, error) {
	if err := v.checkSelection(ref, b, now); err != nil {
		return Version{}, err
	}
	p := v.Payload
	if p.Version == math.MaxInt64 {
		return Version{}, ErrReference
	}
	d := Draft{Symbol: p.Symbol, Side: p.Side, LimitPrice: p.LimitPrice, QuoteAmount: quoteAmount}
	next, err := makeVersion(p.ProposalID, p.Version+1, b, now, d, snapshot)
	if err != nil {
		return Version{}, err
	}
	if next.Payload.LimitPrice != p.LimitPrice {
		return Version{}, ErrTerms
	}
	return next, nil
}

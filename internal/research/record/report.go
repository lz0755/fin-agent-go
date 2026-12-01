package record

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
	"github.com/shopspring/decimal"
)

type Issue struct {
	Call int64  `json:"call_id,omitempty"`
	Code string `json:"code"`
}
type Checks struct {
	Claims     int `json:"numeric_claims"`
	Supported  int `json:"supported_numeric_claims"`
	References int `json:"references"`
	Verified   int `json:"verified_references"`
}
type Report struct {
	Branches        []BranchReport              `json:"branches,omitempty"`
	Synthesis       *Synthesis                  `json:"synthesis,omitempty"`
	Schema          string                      `json:"schema_version"`
	ID              string                      `json:"run_id"`
	Account         string                      `json:"account_id"`
	Status          string                      `json:"status"`
	Reason          string                      `json:"reason,omitempty"`
	ReportStatus    string                      `json:"report_status"`
	BindingHash     string                      `json:"binding_sha256"`
	Spec            Spec                        `json:"spec"`
	Started         time.Time                   `json:"started_at"`
	Deadline        time.Time                   `json:"deadline_at"`
	Finished        *time.Time                  `json:"finished_at,omitempty"`
	ElapsedMS       int64                       `json:"elapsed_ms"`
	CancelRequested bool                        `json:"cancel_requested"`
	EventCursor     int64                       `json:"event_cursor"`
	Totals          Totals                      `json:"totals"`
	Calls           []CallRecord                `json:"calls"`
	Observations    []tools.VerifiedObservation `json:"observations"`
	Citations       []tools.VerifiedCitation    `json:"verified_citations"`
	Checks          Checks                      `json:"checks"`
	Issues          []Issue                     `json:"issues"`
	Decision        *Decision                   `json:"decision"`
}

var ErrClaim = errors.New("UNSUPPORTED_NUMERIC_CLAIM")
var ErrInlineNumber = errors.New("UNBOUND_NUMERIC_TEXT")
var plainDecimal = regexp.MustCompile(`^-?(0|[1-9][0-9]{0,39})(\.[0-9]{1,48})?$`)

func numericMatch(c NumberClaim, o tools.VerifiedObservation) bool {
	if o.CallID != c.CallID || !plainDecimal.MatchString(c.Value) {
		return false
	}
	proposed, err := decimal.NewFromString(c.Value)
	if err != nil {
		return false
	}
	for _, f := range o.Facts {
		if c.Field == f.Field && c.Unit == f.Unit && c.Subject == f.Subject && c.ObservedAt == f.ObservedAt {
			v, err := decimal.NewFromString(f.Value)
			return err == nil && proposed.Equal(v)
		}
	}
	return false
}
func observationFailure(err error) string {
	for _, e := range []error{tools.ErrObservation, tools.ErrReceipt, tools.ErrCitation, tools.ErrBinding, tools.ErrArchiveProof, tools.ErrEvidenceUse,
		evidence.ErrMissing, evidence.ErrCorrupt, evidence.ErrInvalid, evidence.ErrScope, evidence.ErrStale, evidence.ErrTooLarge, analysis.ErrIndicatorResult} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	return ""
}
func (p *Report) invalid(call int64, code string) {
	p.Issues = append(p.Issues, Issue{call, code})
	p.ReportStatus = "UNVERIFIABLE"
}
func hasCore(observations []tools.VerifiedObservation) bool {
	bars := map[string]bool{}
	calcs := map[string]bool{}
	account := false
	for _, o := range observations {
		switch o.Tool {
		case tools.Account:
			account = true
		case tools.ClosedBars:
			bars[o.SourceID] = true
		case tools.Indicators:
			calcs[o.SourceID] = o.Quality == "OK"
		}
	}
	for id := range bars {
		if account && calcs[id] {
			return true
		}
	}
	return false
}

func (p *Report) checkDecision(d Decision) {
	p.Checks.Claims = len(d.Claims)
	for _, c := range d.Claims {
		if slices.ContainsFunc(p.Observations, func(o tools.VerifiedObservation) bool { return numericMatch(c, o) }) {
			p.Checks.Supported++
		}
	}
	if p.Checks.Supported != p.Checks.Claims {
		p.invalid(0, ErrClaim.Error())
	}
	// Qualitative model prose is attributed separately. Numeric literals are
	// admitted only in typed claims, with independently verified units/bindings.
	texts := append([]string{d.Summary}, d.Warnings...)
	texts = append(texts, d.Missing...)
	for _, v := range texts {
		if strings.IndexFunc(v, unicode.IsNumber) >= 0 {
			p.invalid(0, ErrInlineNumber.Error())
			break
		}
	}
	if d.Action != "NO_ACTION" && !hasCore(p.Observations) {
		p.invalid(0, "MISSING_DIRECTIONAL_EVIDENCE")
	}
	if err := d.Validate(); err != nil {
		p.invalid(0, err.Error())
	}
}

// BuildReport reconstructs each successful tool result at its frozen source.
// A missing artifact invalidates the conclusion while other verified work and
// the cost of every call remain readable. Infrastructure errors propagate.
func BuildReport(ctx context.Context, a store.Archive, accounts store.Accounts, r Run) (Report, error) {
	if r.Spec.Workflow == DualWorkflow {
		p, _, err := dualReport(ctx, a, accounts, r, false)
		return p, err
	}
	return leafReport(ctx, a, accounts, r, nil)
}

func validReportBinding(spec Spec, id, hash string) (bool, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return false, err
	}
	bound, _ := json.Marshal(spec.Scope)
	_, err = tools.ReadScope(bytes.NewReader(bound))
	return err == nil && spec.Scope.RunID == id && evidence.Hash(raw) == hash, nil
}

func leafReport(ctx context.Context, a store.Archive, accounts store.Accounts, r Run, shared *Report) (Report, error) {
	if a.Mode != config.Replay || accounts.Mode != a.Mode || a.Pool != accounts.Pool || r.Account != accounts.AccountID {
		return Report{}, evidence.ErrScope
	}
	p := Report{Schema: "research-report/v1", ID: r.ID, Account: r.Account, Status: r.Status, Reason: r.Reason, ReportStatus: "PARTIAL", BindingHash: r.BindingHash, Spec: r.Spec,
		Started: r.Started, Deadline: r.Deadline, Finished: r.Finished, CancelRequested: r.CancelRequested, EventCursor: r.EventCursor, Totals: r.Totals,
		Calls: []CallRecord{}, Observations: []tools.VerifiedObservation{}, Citations: []tools.VerifiedCitation{}, Issues: []Issue{}}
	end := time.Now()
	if r.Finished != nil {
		end = *r.Finished
	}
	p.ElapsedMS = max(0, end.Sub(r.Started).Milliseconds())
	for _, c := range r.Calls {
		c.Detail = nil
		p.Calls = append(p.Calls, c)
	}
	bound, err := validReportBinding(r.Spec, r.ID, r.BindingHash)
	if err != nil {
		return p, err
	}
	if r.RecordIssue == "RESEARCH_BINDING_MISMATCH" || !bound {
		p.invalid(0, "RESEARCH_BINDING_MISMATCH")
		return p, nil
	}
	receipts := []tools.NewsReceipt{}
	seen := map[string]bool{}
	if shared != nil {
		p.Observations = append(p.Observations, shared.Observations...)
		for _, o := range shared.Observations {
			seen[o.CallID] = true
			if o.News != nil {
				receipts = append(receipts, o.News.Receipt)
			}
		}
		for _, issue := range shared.Issues {
			p.invalid(issue.Call, issue.Code)
		}
	}
	for _, c := range r.Calls {
		if c.Kind != "tool" || c.Status != "OK" {
			continue
		}
		var obs tools.Observation
		if jsonv2.Unmarshal(c.Detail, &obs, jsonv2.RejectUnknownMembers(true)) != nil || seen[obs.CallID] {
			p.invalid(c.ID, tools.ErrObservation.Error())
			continue
		}
		seen[obs.CallID] = true
		o, err := tools.VerifyObservation(ctx, a, accounts, r.Spec.Scope, c.Name, obs)
		if err != nil {
			code := observationFailure(err)
			if code == "" {
				return Report{}, err
			}
			p.invalid(c.ID, code)
			continue
		}
		p.Observations = append(p.Observations, o)
		if o.News != nil {
			receipts = append(receipts, o.News.Receipt)
		}
	}
	if r.RecordIssue != "" {
		p.invalid(0, r.RecordIssue)
		return p, nil
	}
	if r.Result == nil {
		if r.Status == "COMPLETED" || r.Status == "INSUFFICIENT_EVIDENCE" {
			p.invalid(0, "RESEARCH_RESULT_STATE_MISMATCH")
		}
		return p, nil
	}
	d := r.Result.Decision
	p.checkDecision(d)
	p.Checks.References = len(d.Citations)
	if len(d.Citations) > 0 {
		cited, err := tools.VerifyNewsCitations(ctx, a, accounts, r.Spec.Scope, receipts, d.Citations)
		if err != nil {
			code := observationFailure(err)
			if code == "" {
				return Report{}, err
			}
			p.invalid(0, code)
		} else {
			p.Citations = cited
			p.Checks.Verified = len(cited)
		}
	}
	ids := make([]string, len(p.Citations))
	for i, v := range p.Citations {
		ids[i] = v.ID
	}
	if !slices.Equal(ids, r.Result.EvidenceIDs) && p.Checks.Verified == p.Checks.References {
		p.invalid(0, tools.ErrCitation.Error())
	}
	if p.ReportStatus == "UNVERIFIABLE" {
		return p, nil
	}
	switch {
	case r.Status == "COMPLETED" && d.Status == "COMPLETE":
		p.ReportStatus = "VERIFIED"
	case r.Status == "INSUFFICIENT_EVIDENCE" && d.Status == "INSUFFICIENT_EVIDENCE":
	default:
		p.invalid(0, "RESEARCH_RESULT_STATE_MISMATCH")
		return p, nil
	}
	p.Decision = &d
	return p, nil
}

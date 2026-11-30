package record

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

// Tool-call IDs belong to a model conversation. Two different roles may
// legitimately choose the same ID for different observations.
type BranchReport struct {
	Warnings        []string                    `json:"warnings"`
	Missing         []string                    `json:"missing"`
	Actor           string                      `json:"actor"`
	Status          string                      `json:"status"`
	Reason          string                      `json:"reason,omitempty"`
	Started         *time.Time                  `json:"started_at,omitempty"`
	Finished        *time.Time                  `json:"finished_at,omitempty"`
	ReportStatus    string                      `json:"report_status"`
	Decision        *Decision                   `json:"decision"`
	EvidenceIDs     []string                    `json:"evidence_ids"`
	Observations    []tools.VerifiedObservation `json:"observations"`
	Citations       []tools.VerifiedCitation    `json:"verified_citations"`
	Checks          Checks                      `json:"checks"`
	Issues          []Issue                     `json:"issues"`
	OptionalMissing []string                    `json:"optional_missing"`
}
type View struct {
	Actor   string `json:"actor"`
	Action  string `json:"action"`
	Summary string `json:"summary"`
}
type Synthesis struct {
	Agreement       string   `json:"agreed_action,omitempty"`
	Disagreement    []View   `json:"disagreement"`
	Missing         []string `json:"missing"`
	OptionalMissing []string `json:"optional_missing"`
	Eligible        bool     `json:"eligible_for_proposal_precheck"`
	Reason          string   `json:"eligibility_reason"`
}

func actorCalls(calls []CallRecord, actors ...string) []CallRecord {
	var out []CallRecord
	for _, c := range calls {
		if slices.Contains(actors, c.Actor) {
			out = append(out, c)
		}
	}
	return out
}

func CheckCandidate(ctx context.Context, a store.Archive, accounts store.Accounts, r Run, actor string, out *Outcome) error {
	r.Status = "COMPLETED"
	if out.Status == "INSUFFICIENT_EVIDENCE" {
		r.Status = out.Status
	}
	r.Result = out
	if r.Spec.Workflow == DualWorkflow {
		r.Calls = actorCalls(r.Calls, Shared, actor)
	}
	p, err := leafReport(ctx, a, accounts, r, nil)
	if err != nil {
		return err
	}
	if len(p.Issues) > 0 {
		return errors.New(p.Issues[0].Code)
	}
	return nil
}

func requiredFacts(obs []tools.VerifiedObservation) []string {
	var missing []string
	for _, name := range []string{tools.Quote, tools.ClosedBars, tools.Account} {
		if !slices.ContainsFunc(obs, func(v tools.VerifiedObservation) bool { return v.Tool == name }) {
			missing = append(missing, name)
		}
	}
	matched := false
	for _, c := range obs {
		if c.Tool == tools.Indicators && c.Quality == "OK" && slices.ContainsFunc(obs, func(b tools.VerifiedObservation) bool { return b.Tool == tools.ClosedBars && b.SourceID == c.SourceID }) {
			matched = true
		}
	}
	if !matched {
		missing = append(missing, tools.Indicators)
	}
	return missing
}

func branchView(ctx context.Context, a store.Archive, acc store.Accounts, r Run, b Branch, common *Report) (BranchReport, error) {
	r.Status, r.Reason, r.Result, r.RecordIssue = b.Status, b.Reason, b.Result, b.RecordIssue
	r.Calls = actorCalls(r.Calls, b.Actor)
	if b.Status == "COMPLETED" || b.Status == "INSUFFICIENT_EVIDENCE" {
		var final CallRecord
		for _, c := range r.Calls {
			if c.Kind == "model" {
				final = c
			}
		}
		var receipt struct {
			Model  string `json:"response_model"`
			Finish string `json:"finish_reason"`
		}
		if final.Status != "OK" || final.ActualInput == nil || final.ActualOutput == nil || json.Unmarshal(final.Detail, &receipt) != nil || receipt.Model != r.Spec.Model || receipt.Finish != "stop" {
			r.RecordIssue = "MISSING_BRANCH_COMPLETION"
		}
	}
	p, err := leafReport(ctx, a, acc, r, common)
	if err != nil {
		return BranchReport{}, err
	}
	v := BranchReport{Actor: b.Actor, Status: b.Status, Reason: b.Reason, Started: b.Started, Finished: b.Finished, ReportStatus: p.ReportStatus, Decision: p.Decision,
		Citations: p.Citations, Checks: p.Checks, Issues: p.Issues, Observations: []tools.VerifiedObservation{}, EvidenceIDs: []string{}, OptionalMissing: []string{}}
	v.Warnings, v.Missing = []string{}, []string{}
	if v.Decision != nil {
		v.Warnings = append(v.Warnings, v.Decision.Warnings...)
		v.Missing = append(v.Missing, v.Decision.Missing...)
	}
	if b.Reason != "" {
		v.Missing = append(v.Missing, b.Reason)
	}
	if len(p.Observations) >= len(common.Observations) {
		v.Observations = append(v.Observations, p.Observations[len(common.Observations):]...)
	}
	for _, c := range p.Citations {
		v.EvidenceIDs = append(v.EvidenceIDs, c.ID)
	}
	for _, c := range r.Calls {
		if c.Kind == "tool" && c.Name == tools.Search && c.Status == "ERROR" && OptionalNewsFailure(c.Reason) {
			v.OptionalMissing = append(v.OptionalMissing, c.Name+"/"+c.Reason)
		}
	}
	return v, nil
}

func OptionalNewsFailure(reason string) bool {
	return slices.Contains([]string{"SNAPSHOT_MISSING", "STALE_DATA", "TOOL_TIMED_OUT", "TOOL_UNAVAILABLE"}, reason)
}

// Synthesize uses server-owned role order and requires complete common inputs
// and two matching directional views before enabling even the proposal precheck.
func synthesize(common []tools.VerifiedObservation, branches []BranchReport) (Synthesis, *Outcome) {
	s := Synthesis{Missing: requiredFacts(common), Disagreement: []View{}, OptionalMissing: []string{}}
	if s.Missing == nil {
		s.Missing = []string{}
	}
	views := []View{}
	complete := true
	for _, b := range branches {
		for _, gap := range b.OptionalMissing {
			s.OptionalMissing = append(s.OptionalMissing, b.Actor+"/"+gap)
		}
		if b.Decision == nil || b.Status != "COMPLETED" || b.ReportStatus != "VERIFIED" {
			complete = false
			s.Missing = append(s.Missing, b.Actor+"/"+b.Status)
			for _, gap := range b.Missing {
				s.Missing = append(s.Missing, b.Actor+"/"+gap)
			}
			continue
		}
		views = append(views, View{b.Actor, b.Decision.Action, b.Decision.Summary})
	}
	d := Decision{Status: "COMPLETE", Action: "NO_ACTION", Summary: "Both research roles recommend no action.", Citations: []tools.NewsCitation{}, Missing: []string{}, Warnings: []string{}}
	if len(views) == 2 {
		if views[0].Action == views[1].Action {
			s.Agreement = views[0].Action
		} else {
			s.Disagreement = views
		}
	}
	switch {
	case !complete || len(branches) != 2:
		s.Reason = "INCOMPLETE_RESEARCH_BRANCHES"
	case len(s.Missing) > 0:
		s.Reason = "MISSING_SHARED_EVIDENCE"
	case len(s.Disagreement) > 0:
		s.Reason = "BRANCH_DISAGREEMENT"
		d.Summary = "The research roles disagree on direction."
	case s.Agreement == "NO_ACTION":
		s.Reason = "NO_ACTION"
	default:
		s.Reason = "ELIGIBLE_FOR_PRECHECK"
		d.Action = s.Agreement
		d.Summary = "Both research roles support the same direction on verified common evidence."
	}
	if !complete || len(s.Missing) > 0 {
		d.Status = "INSUFFICIENT_EVIDENCE"
		d.Summary = "Research is incomplete. See the branch reports and missing evidence."
		// Detailed missing lists, including model prose, stay attributed to the
		// original branches. The aggregate carries a bounded server reason.
		d.Missing = []string{s.Reason}
	}
	return s, &Outcome{Decision: d, EvidenceIDs: []string{}}
}

func dualReport(ctx context.Context, a store.Archive, accounts store.Accounts, r Run, candidate bool) (Report, *Outcome, error) {
	base := r
	base.Status, base.Result = "RUNNING", nil
	if base.RecordIssue != "RESEARCH_BINDING_MISMATCH" {
		base.RecordIssue = ""
	}
	base.Calls = actorCalls(r.Calls, Shared)
	common, err := leafReport(ctx, a, accounts, base, nil)
	if err != nil {
		return Report{}, nil, err
	}
	p := common
	p.Schema = "dual-research-report/v1"
	p.Status = r.Status
	p.Calls = make([]CallRecord, 0, len(r.Calls))
	for _, c := range r.Calls {
		if c.Actor != Intel && c.Actor != Counter && !(c.Actor == Shared && c.Kind == "tool") {
			p.invalid(c.ID, "INVALID_RESEARCH_ACTOR")
		}
		c.Detail = nil
		p.Calls = append(p.Calls, c)
	}
	if len(r.Branches) != 2 || r.Branches[0].Actor != Intel || r.Branches[1].Actor != Counter {
		p.invalid(0, "INCOMPLETE_RESEARCH_BRANCHES")
	}
	if r.RecordIssue != "" {
		p.invalid(0, r.RecordIssue)
	}
	if !slices.ContainsFunc(p.Issues, func(i Issue) bool { return i.Code == "RESEARCH_BINDING_MISMATCH" }) {
		for _, b := range r.Branches {
			v, err := branchView(ctx, a, accounts, r, b, &common)
			if err != nil {
				return Report{}, nil, err
			}
			p.Branches = append(p.Branches, v)
			p.Checks.Claims += v.Checks.Claims
			p.Checks.Supported += v.Checks.Supported
			p.Checks.References += v.Checks.References
			p.Checks.Verified += v.Checks.Verified
			p.Citations = append(p.Citations, v.Citations...)
			if v.ReportStatus == "UNVERIFIABLE" {
				p.invalid(0, "UNVERIFIABLE_BRANCH_"+b.Actor)
			}
		}
	}
	s, out := synthesize(common.Observations, p.Branches)
	p.Synthesis = &s
	if p.ReportStatus == "UNVERIFIABLE" {
		s.Reason = "EVIDENCE_UNVERIFIABLE"
		return p, nil, nil
	}
	if candidate {
		return p, out, nil
	}
	if r.Status != "COMPLETED" && r.Status != "INSUFFICIENT_EVIDENCE" {
		s.Reason = "RUN_" + r.Status
		if r.Result != nil {
			p.invalid(0, "RESEARCH_RESULT_STATE_MISMATCH")
		}
		return p, nil, nil
	}
	allReturned := len(p.Branches) == 2 && p.Branches[0].Decision != nil && p.Branches[1].Decision != nil
	if !allReturned || !reflect.DeepEqual(r.Result, out) || (r.Status == "COMPLETED") != (out.Status == "COMPLETE") {
		p.invalid(0, "RESEARCH_RESULT_STATE_MISMATCH")
		s.Reason = "EVIDENCE_UNVERIFIABLE"
		return p, nil, nil
	}
	p.Decision = &out.Decision
	if r.Status == "COMPLETED" {
		p.ReportStatus = "VERIFIED"
		s.Eligible = s.Reason == "ELIGIBLE_FOR_PRECHECK"
	}
	return p, out, nil
}

// Aggregate verifies the snapshots before the terminal run transition. Readers
// repeat the checks before publishing the stored aggregate or eligibility.
func Aggregate(ctx context.Context, a store.Archive, accounts store.Accounts, r Run) (*Outcome, error) {
	if len(r.Branches) != 2 {
		return nil, errors.New("INCOMPLETE_RESEARCH_BRANCHES")
	}
	for _, b := range r.Branches {
		if b.Status != "COMPLETED" && b.Status != "INSUFFICIENT_EVIDENCE" {
			if b.Reason != "" {
				return nil, errors.New(b.Reason)
			}
			return nil, errors.New("INCOMPLETE_RESEARCH_BRANCHES")
		}
	}
	p, out, err := dualReport(ctx, a, accounts, r, true)
	if err != nil {
		return nil, err
	}
	if len(p.Issues) > 0 {
		return nil, errors.New(p.Issues[0].Code)
	}
	return out, nil
}

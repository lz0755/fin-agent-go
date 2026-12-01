package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// The server passes only business identifiers and its authenticated binding to
// the isolated worker. The worker resolves every Eino identifier in PostgreSQL.
type ResearchAction func(context.Context, proposal.Binding, string, string, string) (HandoffReply, error)
type HandoffReply struct {
	Result store.ResearchHandoff `json:"result"`
	Code   string                `json:"code,omitempty"`
	Status int                   `json:"status"`
}

func ResearchReply(result store.ResearchHandoff, err error) HandoffReply {
	reply := HandoffReply{Result: result, Status: http.StatusOK}
	if err == nil {
		return reply
	}
	for _, p := range []struct {
		err    error
		status int
	}{
		{evidence.ErrInvalid, 400}, {record.ErrNotFound, 404}, {evidence.ErrScope, 404}, {evidence.ErrMissing, 404},
		{store.ErrConsoleEpoch, 401}, {context.DeadlineExceeded, 503}, {context.Canceled, 503},
		{proposal.ErrTerms, 409}, {proposal.ErrRules, 409}, {proposal.ErrReference, 409}, {proposal.ErrExpired, 409}, {proposal.ErrTime, 409},
		{evidence.ErrConflict, 409}, {evidence.ErrCorrupt, 409}, {evidence.ErrStale, 409}, {store.ErrResearchIneligible, 409},
		{store.ErrRecoveryRequired, 409}, {store.ErrEpochPaused, 409}, {store.ErrResearchCheckpoint, 409},
	} {
		if errors.Is(err, p.err) {
			reply.Status, reply.Code = p.status, p.err.Error()
			return reply
		}
	}
	var reason risk.Reason
	var issue store.ResumeIssue
	switch {
	case errors.As(err, &reason):
		reply.Status, reply.Code = 409, reason.Error()
	case errors.As(err, &issue):
		reply.Status, reply.Code = 409, issue.Error()
	default:
		reply.Status, reply.Code = 500, "INTERNAL_ERROR"
	}
	return reply
}

func (s Server) researchAction(w http.ResponseWriter, r *http.Request, prepare bool) {
	var command, selection string
	if prepare {
		var in struct {
			Amount string `json:"quote_amount_usdt"`
		}
		if !readOperatorJSON(w, r, &in) {
			return
		}
		if _, err := evidence.ParseAmount(in.Amount, false); err != nil {
			problem(w, evidence.ErrInvalid)
			return
		}
		command, selection = "prepare-research-approval", in.Amount
	} else {
		var in struct {
			Version int64 `json:"version"`
		}
		if !readOperatorJSON(w, r, &in) {
			return
		}
		if in.Version < 1 {
			problem(w, evidence.ErrInvalid)
			return
		}
		command, selection = "resume-research-approval", strconv.FormatInt(in.Version, 10)
	}
	if s.ResearchAction == nil {
		respond(w, 503, map[string]string{"error": "RESEARCH_WORKER_UNAVAILABLE"})
		return
	}
	reply, err := s.ResearchAction(r.Context(), sessionFor(r).Binding, command, r.PathValue("id"), selection)
	if err != nil {
		problem(w, err)
		return
	}
	if reply.Code != "" {
		respond(w, reply.Status, map[string]string{"error": reply.Code})
		return
	}
	respond(w, 200, reply.Result)
}

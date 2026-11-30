package research

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/schema"
	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

const approvalWorkflow = "research-approval/v1"

var errCheckpoint = errors.New("RESEARCH_CHECKPOINT_INVALID")

// Only the ADK owns the checkpoint bytes. On resume the application verifies the
// digest recorded at creation and supplies only the interrupt stored for this key.
type approvalCheckpoint struct {
	tx        pgx.Tx
	key, hash string
}

func (c *approvalCheckpoint) Set(ctx context.Context, key string, payload []byte) error {
	if key != c.key || c.hash != "" || len(payload) == 0 {
		return errCheckpoint
	}
	_, err := c.tx.Exec(ctx, `INSERT INTO research_checkpoints(workflow_version,checkpoint_id,payload) VALUES($1,$2,$3)`, approvalWorkflow, key, payload)
	if err == nil {
		c.hash = evidence.Hash(payload)
	}
	return err
}
func (c *approvalCheckpoint) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if key != c.key || c.hash == "" {
		return nil, false, errCheckpoint
	}
	var raw []byte
	err := c.tx.QueryRow(ctx, `SELECT payload FROM research_checkpoints WHERE workflow_version=$1 AND checkpoint_id=$2`, approvalWorkflow, key).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, errCheckpoint
	}
	if err != nil {
		return nil, false, err
	}
	if evidence.Hash(raw) != c.hash {
		return nil, false, errCheckpoint
	}
	return raw, true, nil
}

type approvalSnapshot struct {
	Schema, Workflow, RunID, BindingHash, ReportHash, Model, PromptHash string
	ResearchWorkflow, FixtureHash                                       string
	Binding                                                             proposal.Binding
	Initial                                                             proposal.Reference
	Sources                                                             []string
}

func savedApproval(p record.Report, hash string, v proposal.Reference, b proposal.Binding) (string, error) {
	s := approvalSnapshot{Schema: "research-approval-state/v1", Workflow: approvalWorkflow, RunID: p.ID, BindingHash: p.BindingHash, ReportHash: hash, Model: p.Spec.Model, PromptHash: p.Spec.PromptHash, ResearchWorkflow: p.Spec.Workflow, FixtureHash: p.Spec.FixtureHash, Binding: b, Initial: v}
	for _, obs := range p.Observations {
		s.Sources = append(s.Sources, obs.SourceID)
	}
	for _, c := range p.Citations {
		s.Sources = append(s.Sources, c.ID)
	}
	raw, err := json.Marshal(s)
	return string(raw), err
}

// This node can inspect a business decision. It has no proposal-write or broker capability.
type approvalAgent struct {
	saved string
	read  func(context.Context) (string, error)
}

func (approvalAgent) Name(context.Context) string { return "research-approval" }
func (approvalAgent) Description(context.Context) string {
	return "Wait for a durable decision on a research proposal"
}
func (a approvalAgent) Run(ctx context.Context, in *adk.AgentInput, _ ...adk.AgentRunOption) *adk.AsyncIterator[*adk.AgentEvent] {
	if len(in.Messages) != 1 || in.Messages[0].Content != a.saved {
		return singleEvent(&adk.AgentEvent{Err: errCheckpoint})
	}
	return singleEvent(adk.StatefulInterrupt(ctx, "Read the business decision after human review", a.saved))
}
func (a approvalAgent) Resume(ctx context.Context, i *adk.ResumeInfo, _ ...adk.AgentRunOption) *adk.AsyncIterator[*adk.AgentEvent] {
	state, ok := i.InterruptState.(string)
	if !ok || state != a.saved || !i.WasInterrupted || !i.IsResumeTarget || i.ResumeData != "read-decision" || a.read == nil {
		return singleEvent(&adk.AgentEvent{Err: errCheckpoint})
	}
	decision, err := a.read(ctx)
	if err != nil {
		return singleEvent(&adk.AgentEvent{Err: err})
	}
	return singleEvent(adk.EventFromMessage(schema.AssistantMessage(decision, nil), nil, schema.Assistant, ""))
}
func approvalEvents(events *adk.AsyncIterator[*adk.AgentEvent]) (interrupt, decision string, err error) {
	// Drain the iterator before returning the transaction to pgx.
	for ev, ok := events.Next(); ok; ev, ok = events.Next() {
		if ev.Err != nil {
			err = ev.Err
			continue
		}
		if ev.Action != nil && ev.Action.Interrupted != nil {
			for _, i := range ev.Action.Interrupted.InterruptContexts {
				if i.IsRootCause {
					if interrupt != "" {
						err = errCheckpoint
					}
					interrupt = i.ID
				}
			}
		}
		if ev.Output != nil && ev.Output.MessageOutput != nil && ev.Output.MessageOutput.Message != nil {
			if decision != "" {
				err = errCheckpoint
			}
			decision = ev.Output.MessageOutput.Message.Content
		}
	}
	return
}

func interruptApproval(ctx context.Context, cp *approvalCheckpoint, saved string) (string, error) {
	r := adk.NewRunner(ctx, adk.RunnerConfig{Agent: approvalAgent{saved: saved}, CheckPointStore: cp})
	id, msg, err := approvalEvents(r.Run(ctx, []adk.Message{schema.UserMessage(saved)}, adk.WithCheckPointID(cp.key)))
	if err != nil {
		return "", err
	}
	if id == "" || msg != "" || cp.hash == "" {
		return "", errCheckpoint
	}
	return id, nil
}
func resumeApproval(ctx context.Context, cp *approvalCheckpoint, saved string, link store.ResearchHandoff, read func(context.Context) (string, error)) (string, error) {
	r := adk.NewRunner(ctx, adk.RunnerConfig{Agent: approvalAgent{saved: saved, read: read}, CheckPointStore: cp})
	events, err := r.ResumeWithParams(ctx, cp.key, &adk.ResumeParams{Targets: map[string]any{link.Interrupt: "read-decision"}})
	if err != nil {
		return "", errors.Join(errCheckpoint, err)
	}
	id, msg, err := approvalEvents(events)
	if err != nil {
		return "", err
	}
	if id != "" || msg == "" {
		return "", errCheckpoint
	}
	return msg, nil
}

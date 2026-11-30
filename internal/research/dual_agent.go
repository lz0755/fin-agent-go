package research

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/cloudwego/eino/compose"
	"github.com/cloudwego/eino/schema"
	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

const dualFixtureVersion = "dual-model-replay/v1"
const intelPrompt = reportPrompt + " You are the intelligence researcher. Summarize events, attribute sources and explain uncertainty. Shared observations arrive as tool messages before your first turn. Cite only those observations and your own tool results."
const counterPrompt = reportPrompt + " You are the counter-argument researcher. Seek contrary evidence and state when the thesis would fail. Shared observations arrive as tool messages before your first turn. Cite only those observations and your own tool results."

func bindDual(s *Spec) {
	s.Workflow = record.DualWorkflow
	s.Prompt = "dual-research/v1"
	s.RolePrompts = map[string]string{record.Intel: evidence.Hash([]byte(intelPrompt)), record.Counter: evidence.Hash([]byte(counterPrompt))}
	s.PromptHash = evidence.Hash([]byte(intelPrompt + "\x00" + counterPrompt))
}

func (f ModelFixture) Dual() bool { return f.version == dualFixtureVersion }

type sharedInput struct {
	facts    researchFacts
	messages []*schema.Message
	ids      []string
}

func (s sharedInput) branchFacts() researchFacts {
	f := researchFacts{bars: map[string]bool{}, indicators: map[string]bool{}, account: s.facts.account, receipts: append([]tools.NewsReceipt{}, s.facts.receipts...)}
	maps.Copy(f.bars, s.facts.bars)
	maps.Copy(f.indicators, s.facts.indicators)
	return f
}

func sharedCall(id, name string, args any) schema.ToolCall {
	// All arguments here are typed values constructed from the validated scope.
	raw, _ := json.Marshal(args)
	return schema.ToolCall{ID: id, Type: "function", Function: schema.FunctionCall{Name: functionNames[name], Arguments: string(raw)}}
}

func commonRequests(s tools.Scope) []schema.ToolCall {
	var calls []schema.ToolCall
	add := func(id, name string, args any) {
		if slices.Contains(s.Tools, name) {
			calls = append(calls, sharedCall(id, name, args))
		}
	}
	add("shared-quote", tools.Quote, map[string]string{"symbol": s.Symbol})
	var window tools.BarBinding
	for _, b := range s.Bars {
		if b.Limit > window.Limit {
			window = b
		}
	}
	if window.Limit > 0 {
		add("shared-bars", tools.ClosedBars, map[string]any{"symbol": s.Symbol, "timeframe": "1h", "limit": window.Limit})
	}
	add("shared-account", tools.Account, struct{}{})
	if window.Limit > 0 {
		add("shared-indicators", tools.Indicators, map[string]string{"dataset_id": window.DatasetID, "tool_id": analysis.FixedToolID})
	}
	return calls
}

func missingCommon(code string) bool {
	switch code {
	case "SNAPSHOT_MISSING", "SNAPSHOT_CORRUPT", "STALE_DATA", "SCOPE_MISMATCH", "INVALID_DATA", "RESULT_TOO_LARGE", "TOOL_TIMED_OUT", "TOOL_UNAVAILABLE", "INVALID_INDICATOR_RESULT", "COMPUTE_UNAVAILABLE", "INVALID_COMPUTE_RECEIPT", "COMPUTE_ARCHIVE_UNAVAILABLE":
		return true
	}
	return strings.HasPrefix(code, "JOB_")
}

func (l *Lease) sharedObservations(ctx context.Context, t *researchTools) (sharedInput, error) {
	s := sharedInput{}
	s.facts = s.branchFacts()
	calls := commonRequests(l.spec.Scope)
	if len(calls) > 0 {
		s.messages = append(s.messages, schema.AssistantMessage("", calls))
	}
	for _, c := range calls {
		msg, err := l.toolTurn(ctx, record.Shared, t, c, &s.facts)
		if err != nil {
			code := failureCode(err)
			if !missingCommon(code) {
				return s, err
			}
			raw, _ := json.Marshal(map[string]string{"error": code})
			msg = schema.ToolMessage(string(raw), c.ID)
		}
		s.messages = append(s.messages, msg)
		s.ids = append(s.ids, c.ID)
	}
	return s, nil
}

func sharedBudgetFailure(err error) bool {
	return errors.Is(err, errRunModels) || errors.Is(err, errRunTools) || errors.Is(err, errTokens) || errors.Is(err, errDaily) || errors.Is(err, errMonthly)
}

func (l *Lease) startBranch(ctx context.Context, actor string) error {
	return pgx.BeginFunc(ctx, l.journal.Pool, func(tx pgx.Tx) error {
		if err := record.LockLedger(ctx, tx); err != nil {
			return err
		}
		if err := l.condition(ctx, tx); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE research_branches SET status='RUNNING',started_at=clock_timestamp() WHERE run_id=$1 AND actor=$2 AND status='PENDING'`, l.spec.Scope.RunID, actor)
		if err == nil && tag.RowsAffected() != 1 {
			return errLost
		}
		return err
	})
}

func (l *Lease) finishBranch(parent context.Context, actor string, out *Outcome, problem error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), journalTimeout)
	defer cancel()
	return pgx.BeginFunc(ctx, l.journal.Pool, func(tx pgx.Tx) error {
		if err := record.LockLedger(ctx, tx); err != nil {
			return err
		}
		if err := l.condition(ctx, tx); err != nil {
			if !errors.Is(err, errDeadline) && !errors.Is(err, errCancelled) {
				return err
			}
			out, problem = nil, err
		}
		if cause := context.Cause(parent); cause != nil {
			out, problem = nil, cause
		}
		state, reason := executionState(out, problem)
		var raw []byte
		if out != nil {
			var err error
			raw, err = json.Marshal(out)
			if err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `UPDATE research_branches SET status=$3,reason=$4,result=$5,finished_at=clock_timestamp() WHERE run_id=$1 AND actor=$2 AND status='RUNNING'`,
			l.spec.Scope.RunID, actor, state, reason, raw)
		if err == nil && tag.RowsAffected() != 1 {
			return errLost
		}
		return err
	})
}

// Eino schedules both nodes from the same predecessor. Branch-level model
// failures settle durably and reach the join as data. A shared cancellation
// stops both work contexts; the scheduler still drains both nodes before the
// parent can close reservations or publish a terminal event.
func (l *Lease) runDual(parent context.Context, a store.Archive, accounts store.Accounts, t *researchTools, f ModelFixture) (*Outcome, error) {
	ctx, stop := context.WithCancelCause(parent)
	defer stop(nil)
	shared, err := l.sharedObservations(ctx, t)
	if err != nil {
		return nil, err
	}
	g := compose.NewGraph[*sharedInput, *Outcome]()
	var repair atomic.Bool
	for _, role := range []struct{ actor, prompt string }{{record.Intel, intelPrompt}, {record.Counter, counterPrompt}} {
		node := compose.InvokableLambda(func(_ context.Context, input *sharedInput) (string, error) {
			if err := l.startBranch(ctx, role.actor); err != nil {
				stop(err)
				return role.actor, nil
			}
			script := ModelFixture{turns: f.roles[role.actor]}
			out, problem := l.runRole(ctx, a, accounts, t, script, role.actor, role.prompt, *input, &repair)
			if sharedBudgetFailure(problem) {
				stop(problem)
			}
			if err := l.finishBranch(ctx, role.actor, out, problem); err != nil {
				stop(err)
			}
			return role.actor, nil
		})
		if err := g.AddLambdaNode(role.actor, node, compose.WithOutputKey(role.actor)); err != nil {
			return nil, err
		}
		if err := g.AddEdge(compose.START, role.actor); err != nil {
			return nil, err
		}
	}
	var joinProblem error
	join := compose.InvokableLambda(func(_ context.Context, completed map[string]any) (*Outcome, error) {
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		if completed[record.Intel] != record.Intel || completed[record.Counter] != record.Counter {
			return nil, errors.New("INCOMPLETE_RESEARCH_BRANCHES")
		}
		r, err := l.journal.Read(ctx, l.spec.Scope.RunID)
		if err != nil {
			return nil, err
		}
		out, err := record.Aggregate(ctx, a, accounts, r)
		joinProblem = err
		return out, err
	})
	if err := g.AddLambdaNode("synthesis", join); err != nil {
		return nil, err
	}
	for _, edge := range [][2]string{{record.Intel, "synthesis"}, {record.Counter, "synthesis"}, {"synthesis", compose.END}} {
		if err := g.AddEdge(edge[0], edge[1]); err != nil {
			return nil, err
		}
	}
	graph, err := g.Compile(ctx, compose.WithNodeTriggerMode(compose.AllPredecessor), compose.WithGraphName("dual-research"))
	if err != nil {
		return nil, err
	}
	out, err := graph.Invoke(context.WithoutCancel(ctx), &shared)
	// Eino wraps errors with node diagnostics. Preserve the domain reason from
	// the join for the public journal, instead of publishing orchestration text.
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	if err != nil && joinProblem != nil {
		return nil, joinProblem
	}
	return out, err
}

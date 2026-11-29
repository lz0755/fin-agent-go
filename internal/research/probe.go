// Package research exercises the M0 SDK boundary using fixed, read-only data.
package research

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/schema"

	"github.com/cloudwego/eino/compose"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const QuoteTool = "probe_quote"

type QuoteArgs struct {
	Symbol string `json:"symbol"`
}
type ProbeQuote struct {
	Evidence string `json:"evidence"`
}

// ProbeSession owns an in-process MCP connection. There is no network transport.
func ProbeSession(ctx context.Context) (*mcp.ClientSession, func(), error) {
	s := mcp.NewServer(&mcp.Implementation{Name: "fixture-market", Version: "1"}, nil)
	mcp.AddTool(s, &mcp.Tool{Name: QuoteTool, Description: "Read the frozen BTCUSDT evidence ID"}, func(ctx context.Context, req *mcp.CallToolRequest, args QuoteArgs) (*mcp.CallToolResult, ProbeQuote, error) {
		if args.Symbol != "BTCUSDT" {
			return nil, ProbeQuote{}, errors.New("unsupported symbol")
		}
		return nil, ProbeQuote{Evidence: "fixture-quote-1"}, nil
	})
	a, b := mcp.NewInMemoryTransports()
	ss, err := s.Connect(ctx, a, nil)
	if err != nil {
		return nil, nil, err
	}
	c := mcp.NewClient(&mcp.Implementation{Name: "capability", Version: "1"}, nil)
	cs, err := c.Connect(ctx, b, nil)
	if err != nil {
		ss.Close()
		return nil, nil, err
	}
	return cs, func() { cs.Close(); ss.Close() }, nil
}

func readProbe(ctx context.Context, cs *mcp.ClientSession, args QuoteArgs) (string, error) {
	result, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: QuoteTool, Arguments: args})
	if err != nil {
		return "", err
	}
	if result.IsError {
		return "", errors.New("fixture tool rejected request")
	}
	b, err := json.Marshal(result.StructuredContent)
	if err != nil {
		return "", err
	}
	var q ProbeQuote
	if err = json.Unmarshal(b, &q); err != nil || q.Evidence == "" {
		return "", errors.New("missing structured evidence")
	}
	return q.Evidence, nil
}

func probeGraph(ctx context.Context, client *mcp.ClientSession) (compose.Runnable[string, string], error) {
	g := compose.NewGraph[string, string]()
	market := compose.InvokableLambda(func(ctx context.Context, symbol string) (string, error) {
		return readProbe(ctx, client, QuoteArgs{Symbol: symbol})
	})
	counter := compose.InvokableLambda(func(_ context.Context, symbol string) (string, error) {
		return "counter:" + symbol, nil
	})
	join := compose.InvokableLambda(func(_ context.Context, facts map[string]any) (string, error) {
		market, okMarket := facts["market"].(string)
		counter, okCounter := facts["counter"].(string)
		if !okMarket || !okCounter || market == "" || counter == "" {
			return "", errors.New("incomplete research branches")
		}
		return market + "|" + counter, nil
	})
	for _, node := range []struct {
		name    string
		handler *compose.Lambda
	}{{"market", market}, {"counter", counter}} {
		if err := g.AddLambdaNode(node.name, node.handler, compose.WithOutputKey(node.name)); err != nil {
			return nil, err
		}
		if err := g.AddEdge(compose.START, node.name); err != nil {
			return nil, err
		}
	}
	if err := g.AddLambdaNode("join", join); err != nil {
		return nil, err
	}
	for _, edge := range [][2]string{{"market", "join"}, {"counter", "join"}, {"join", compose.END}} {
		if err := g.AddEdge(edge[0], edge[1]); err != nil {
			return nil, err
		}
	}
	return g.Compile(ctx, compose.WithNodeTriggerMode(compose.AllPredecessor), compose.WithGraphName("capability"))
}

type ProbeResult struct {
	Status     string `json:"status"`
	Checkpoint string `json:"checkpoint"`
	Interrupt  string `json:"interrupt,omitempty"`
	Report     string `json:"report,omitempty"`
}

// The ADK checkpoint owns only the merged research facts. Resume reads those
// facts directly, so it cannot rerun a branch or acquire an execution right.
type probeAgent struct {
	graph compose.Runnable[string, string]
}

func (probeAgent) Name(context.Context) string { return "fixture-research" }
func (probeAgent) Description(context.Context) string {
	return "Read and review a fixed research snapshot"
}

func singleEvent(e *adk.AgentEvent) *adk.AsyncIterator[*adk.AgentEvent] {
	iter, gen := adk.NewAsyncIteratorPair[*adk.AgentEvent]()
	gen.Send(e)
	gen.Close()
	return iter
}
func (a probeAgent) Run(ctx context.Context, in *adk.AgentInput, _ ...adk.AgentRunOption) *adk.AsyncIterator[*adk.AgentEvent] {
	if len(in.Messages) != 1 {
		return singleEvent(&adk.AgentEvent{Err: errors.New("one symbol required")})
	}
	report, err := a.graph.Invoke(ctx, in.Messages[0].Content)
	if err != nil {
		return singleEvent(&adk.AgentEvent{Err: err})
	}
	return singleEvent(adk.StatefulInterrupt(ctx, "review fixture research", report))
}
func (probeAgent) Resume(_ context.Context, info *adk.ResumeInfo, _ ...adk.AgentRunOption) *adk.AsyncIterator[*adk.AgentEvent] {
	saved, ok := info.InterruptState.(string)
	if !info.WasInterrupted || !info.IsResumeTarget || info.ResumeData != "read" || !ok || saved == "" {
		return singleEvent(&adk.AgentEvent{Err: errors.New("invalid research resume")})
	}
	return singleEvent(adk.EventFromMessage(schema.AssistantMessage(saved, nil), nil, schema.Assistant, ""))
}

func RunProbe(ctx context.Context, db Checkpoints, args []string) (ProbeResult, error) {
	cs, closeSession, err := ProbeSession(ctx)
	if err != nil {
		return ProbeResult{}, err
	}
	defer closeSession()
	graph, err := probeGraph(ctx, cs)
	if err != nil {
		return ProbeResult{}, err
	}
	runner := adk.NewRunner(ctx, adk.RunnerConfig{Agent: probeAgent{graph}, CheckPointStore: db})
	var events *adk.AsyncIterator[*adk.AgentEvent]
	var r ProbeResult
	start := len(args) == 1 && args[0] == "start"
	switch {
	case start:
		r.Checkpoint = rand.Text()
		events = runner.Run(ctx, []adk.Message{schema.UserMessage("BTCUSDT")}, adk.WithCheckPointID(r.Checkpoint))
	case len(args) == 3 && args[0] == "resume":
		r.Checkpoint = args[1]
		events, err = runner.ResumeWithParams(ctx, r.Checkpoint, &adk.ResumeParams{Targets: map[string]any{args[2]: "read"}})
		if err != nil {
			return r, err
		}
	default:
		return r, errors.New("usage: capability start | resume CHECKPOINT INTERRUPT")
	}
	for event, ok := events.Next(); ok; event, ok = events.Next() {
		if event.Err != nil {
			return r, event.Err
		}
		if event.Action != nil && event.Action.Interrupted != nil {
			for _, target := range event.Action.Interrupted.InterruptContexts {
				if target.IsRootCause {
					if r.Interrupt != "" {
						return r, errors.New("multiple research interrupts")
					}
					r.Interrupt = target.ID
				}
			}
		}
		if out := event.Output; out != nil && out.MessageOutput != nil && out.MessageOutput.Message != nil {
			r.Report = out.MessageOutput.Message.Content
		}
	}
	switch {
	case start && r.Interrupt != "" && r.Report == "":
		r.Status = "INTERRUPTED"
	case !start && r.Interrupt == "" && r.Report != "":
		r.Status = "RESUMED"
	default:
		return r, errors.New("unexpected research terminal state")
	}
	return r, nil
}

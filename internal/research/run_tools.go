package research

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/cloudwego/eino/schema"
	providerSchema "github.com/eino-contrib/jsonschema"
	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// OpenAI-compatible function names allow underscores but not MCP's dotted names.
var functionNames = map[string]string{
	tools.ClosedBars: "market_get_closed_bars", tools.Quote: "market_get_quote", tools.Search: "news_search", tools.Account: "account_get_snapshot", tools.Indicators: "analysis_compute_indicators",
}

type researchTools struct {
	definitions []*schema.ToolInfo
	names       map[string]string
	client      *mcp.ClientSession
	server      *mcp.ServerSession
}

func connectTools(ctx context.Context, a store.Archive, accounts store.Accounts, scope tools.Scope, socket string) (*researchTools, error) {
	server, err := tools.NewServer(a, accounts, scope, socket)
	if err != nil {
		return nil, err
	}
	tr1, tr2 := mcp.NewInMemoryTransports()
	s, err := server.Connect(ctx, tr1, nil)
	if err != nil {
		return nil, err
	}
	c, err := mcp.NewClient(&mcp.Implementation{Name: "single-research", Version: "1"}, nil).Connect(ctx, tr2, nil)
	if err != nil {
		s.Close()
		return nil, err
	}
	t := &researchTools{names: map[string]string{}, client: c, server: s}
	listing, err := c.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		t.close()
		return nil, err
	}
	if listing.NextCursor != "" || len(listing.Tools) != len(scope.Tools) {
		t.close()
		return nil, errors.New("INVALID_TOOL_REGISTRY")
	}
	for _, tool := range listing.Tools {
		fn := functionNames[tool.Name]
		if fn == "" || !slices.Contains(scope.Tools, tool.Name) || t.names[fn] != "" {
			t.close()
			return nil, errors.New("INVALID_TOOL_REGISTRY")
		}
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.close()
			return nil, err
		}
		var in providerSchema.Schema
		if err = json.Unmarshal(raw, &in); err != nil {
			t.close()
			return nil, err
		}
		t.names[fn] = tool.Name
		t.definitions = append(t.definitions, &schema.ToolInfo{Name: fn, Desc: tool.Description, ParamsOneOf: schema.NewParamsOneOfByJSONSchema(&in)})
	}
	return t, nil
}
func (t *researchTools) close() { t.client.Close(); t.server.Close() }

type toolObservation struct {
	CallID    string             `json:"tool_call_id"`
	Arguments json.RawMessage    `json:"arguments"`
	Result    json.RawMessage    `json:"result,omitempty"`
	Receipt   *tools.NewsReceipt `json:"news_receipt,omitempty"`
	Job       string             `json:"compute_job_id,omitempty"`
	Attempt   string             `json:"compute_run_id,omitempty"`
}
type researchFacts struct {
	receipts        []tools.NewsReceipt
	bars            map[string]bool
	indicators      map[string]bool
	account         bool
	optionalMissing []string
}

func toolError(result *mcp.CallToolResult) string {
	if len(result.Content) == 1 {
		if text, ok := result.Content[0].(*mcp.TextContent); ok && len(text.Text) > 0 && len(text.Text) <= 80 &&
			strings.IndexFunc(text.Text, func(r rune) bool { return !(r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_') }) < 0 {
			return text.Text
		}
	}
	return "TOOL_CALL_FAILED"
}
func (t *researchTools) call(ctx context.Context, scope tools.Scope, name string, call schema.ToolCall, facts *researchFacts) (toolObservation, error) {
	obs := toolObservation{CallID: call.ID, Arguments: json.RawMessage(call.Function.Arguments)}
	got, err := t.client.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: obs.Arguments})
	if err != nil {
		return obs, errors.New("TOOL_CALL_FAILED")
	}
	if got.IsError {
		obs.Job, _ = got.Meta["compute_job_id"].(string)
		obs.Attempt, _ = got.Meta["compute_run_id"].(string)
		return obs, errors.New(toolError(got))
	}
	var identity struct {
		Run  string `json:"research_run_id"`
		AsOf int64  `json:"as_of"`
	}
	meta, err := json.Marshal(got.Meta)
	if err != nil || json.Unmarshal(meta, &identity) != nil || identity.Run != scope.RunID || identity.AsOf != scope.AsOf || got.StructuredContent == nil {
		return obs, errors.New("INVALID_TOOL_RESULT")
	}
	obs.Result, err = json.Marshal(got.StructuredContent)
	if err != nil || len(obs.Result) > tools.MaxResult {
		return obs, errors.New("INVALID_TOOL_RESULT")
	}
	switch name {
	case tools.Search:
		var news tools.NewsResult
		if json.Unmarshal(obs.Result, &news) != nil || news.Receipt.ID == "" {
			return obs, errors.New("INVALID_TOOL_RESULT")
		}
		obs.Receipt = &news.Receipt
		facts.receipts = append(facts.receipts, news.Receipt)
	case tools.ClosedBars:
		var bars struct {
			ID      string `json:"dataset_id"`
			Quality string `json:"quality_status"`
		}
		if json.Unmarshal(obs.Result, &bars) != nil || bars.ID == "" || bars.Quality != "OK" {
			return obs, errors.New("INVALID_TOOL_RESULT")
		}
		facts.bars[bars.ID] = true
	case tools.Account:
		facts.account = true
	case tools.Indicators:
		var cal computeclient.Result
		if json.Unmarshal(obs.Result, &cal) != nil || cal.JobID == "" || cal.RunID == "" {
			return obs, errors.New("INVALID_TOOL_RESULT")
		}
		obs.Job, obs.Attempt = cal.JobID, cal.RunID
		facts.indicators[cal.Indicators.DatasetID] = cal.Indicators.Quality == "OK"
	}
	return obs, nil
}

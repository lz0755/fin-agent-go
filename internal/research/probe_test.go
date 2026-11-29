package research

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestProbeToolScopeAndBranchFailure(t *testing.T) {
	ctx := t.Context()
	cs, closeSession, err := ProbeSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closeSession()
	tools, err := cs.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil || len(tools.Tools) != 1 || tools.Tools[0].Name != QuoteTool {
		t.Fatal("unexpected tool scope", err)
	}
	for _, tc := range []struct {
		name string
		args map[string]any
	}{{"unlisted", map[string]any{}}, {QuoteTool, map[string]any{"symbol": "BTCUSDT", "as_of": 10}}, {QuoteTool, map[string]any{"symbol": "OTHER"}}} {
		r, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tc.name, Arguments: tc.args})
		if err == nil && !r.IsError {
			t.Fatalf("accepted unexpected call %v", tc)
		}
	}
	g, err := probeGraph(ctx, cs)
	if err != nil {
		t.Fatal(err)
	}
	if report, err := g.Invoke(ctx, "OTHER"); err == nil || report != "" {
		t.Fatal("failed branch produced a report")
	}
}

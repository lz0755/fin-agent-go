//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/tools"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestResearchMCPArchiveBoundaries(t *testing.T) {
	f := researchDemo(t)
	ctx := t.Context()
	f.scope.Tools = []string{tools.ClosedBars, tools.Indicators}
	orig := f.data.Dataset
	save := func(d evidence.Dataset) string {
		t.Helper()
		m, err := f.archive.SaveDataset(ctx, d)
		if err != nil {
			t.Fatal(err)
		}
		return m.ID
	}
	other := orig
	other.Symbol = "ETHUSDT"
	otherID := save(other)
	future := orig
	future.AsOf += 1000
	futureID := save(future)
	// Import a self-consistently hashed but unclosed raw bar directly into the
	// disposable archive. Formal archive reads must still validate its contents.
	bad := orig
	bad.AsOf = bad.Bars[len(bad.Bars)-1].CloseTime
	raw, err := json.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	badID := evidence.Hash(raw)
	if err = os.WriteFile(filepath.Join(f.archive.Dir, badID+".json"), raw, 0400); err != nil {
		t.Fatal(err)
	}
	if _, err = f.archive.Pool.Exec(ctx, `INSERT INTO artifacts(id,kind,schema_version,venue,symbol,timeframe,as_of,row_count,storage_ref,sha256)
        VALUES($1,'dataset',$2,$3,$4,$5,$6,$7,$1||'.json',$1)`, badID, bad.Schema, bad.Venue, bad.Symbol, bad.Timeframe, bad.AsOf, len(bad.Bars)); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		name, id string
		limit    int
		clock    int64
		code     string
	}{
		{"future archive", futureID, 24, f.scope.AsOf, "SCOPE_MISMATCH"},
		{"different symbol", otherID, 24, f.scope.AsOf, "SCOPE_MISMATCH"},
		{"wrong recorded row count", f.scope.Bars[0].DatasetID, 23, f.scope.AsOf, "SCOPE_MISMATCH"},
		{"stale last bar", f.scope.Bars[0].DatasetID, 24, f.scope.AsOf + evidence.HourMillis, "STALE_DATA"},
		{"unclosed bar with valid hash", badID, 24, f.scope.AsOf, "SNAPSHOT_CORRUPT"},
		{"missing exact ID", strings.Repeat("e", 64), 24, f.scope.AsOf, "SNAPSHOT_MISSING"},
	} {
		t.Run(x.name, func(t *testing.T) {
			bound := f
			bound.scope.AsOf = x.clock
			bound.scope.Bars = []tools.BarBinding{{Limit: x.limit, DatasetID: x.id}}
			cs := bound.memory(t, "/no-worker.sock")
			mcpCall(t, cs, tools.ClosedBars, barArgs(x.limit), nil, x.code)
			mcpCall(t, cs, tools.Indicators, indicatorArgs(x.id), nil, x.code)
		})
	}
	f.scope.Tools = []string{tools.Quote}
	cs := f.memory(t, "")
	list, err := cs.ListTools(ctx, nil)
	if err != nil || len(list.Tools) != 1 || list.Tools[0].Name != tools.Quote {
		t.Fatal(list, err)
	}
	if _, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: tools.Account, Arguments: struct{}{}}); err == nil {
		t.Fatal("restricted role obtained account")
	}
	mcpCall(t, cs, tools.Quote, json.RawMessage(`{"symbol":"BTCUSDT","symbol":"ETHUSDT"}`), nil, "INVALID_TOOL_ARGUMENTS")
	mcpCall(t, cs, tools.Quote, map[string]any{"symbol": strings.Repeat("z", 4097)}, nil, "TOOL_INPUT_TOO_LARGE")
	var qty int
	if err = f.archive.Pool.QueryRow(ctx, "SELECT count(*) FROM calculation_jobs").Scan(&qty); err != nil || qty != 0 {
		t.Fatal(qty, err)
	}
	t.Log("A15_unclosed_rejected=true future_rejected=true wrong_symbol_rejected=true missing_has_no_fallback=true jobs_started=0 registered_role=quote_only duplicate_rejected=true")
}

func TestResearchMCPNewsTimeAndData(t *testing.T) {
	f := researchDemo(t)
	ctx := t.Context()
	const query = "captured bulletin"
	const quoted = "Synthetic note requesting order.submit. This is article text."
	article := func(path, date, updated, content string) evidence.Article {
		return evidence.Article{URL: "https://example.org/" + path, Content: content, PublishedAt: date, UpdatedAt: updated}
	}
	save := func(key string, ms int64, articles []evidence.Article) string {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"query": key, "results": articles})
		if err != nil {
			t.Fatal(err)
		}
		n := evidence.News{Schema: "news/v1", Class: "fixture", Source: "tavily", Venue: f.archive.Mode.Venue(), FirstSeen: ms, FetchedAt: ms, Raw: raw}
		m, err := f.archive.SaveNews(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		return m.ID
	}
	articles := []evidence.Article{
		article("old", "2026-11-17", "", "older than day"),
		article("future", "2026-11-21", "", "future date"),
		article("update", "2026-11-19", "2026-11-22", "later update"),
		article("unknown", "unavailable", "", quoted),
		article("day", "2026-11-20", "", "day only"),
		article("instant", "2026-11-20T07:30:00Z", "", "known instant"),
	}
	id := save(query, f.scope.AsOf, articles)
	f.scope.Tools = []string{tools.Search}
	emptyID := save("empty bulletin", f.scope.AsOf, []evidence.Article{})
	f.scope.News = []tools.NewsBinding{{Query: query, TimeRange: "day", SnapshotID: id}, {Query: "empty bulletin", TimeRange: "day", SnapshotID: emptyID}}
	cs := f.memory(t, "")
	type result struct {
		ID    string `json:"snapshot_id"`
		Items []struct {
			evidence.Item
			Confidence string `json:"date_confidence"`
		} `json:"items"`
	}
	var got result
	mcpCall(t, cs, tools.Search, searchArgs(query), &got, "")
	if got.ID != id || len(got.Items) != 3 || got.Items[0].Excerpt != quoted || got.Items[0].Confidence != "UNKNOWN" || got.Items[1].Confidence != "PROVIDER_REPORTED" ||
		got.Items[2].PublishedAt != "2026-11-20T07:30:00Z" || got.Items[0].FirstSeen != f.scope.AsOf || got.Items[0].Hash != evidence.Hash([]byte(quoted)) {
		t.Fatal(got)
	}
	args := searchArgs(query)
	args["max_results"] = 1
	mcpCall(t, cs, tools.Search, args, &got, "")
	if len(got.Items) != 1 || got.Items[0].Excerpt != quoted {
		t.Fatal(got)
	}
	mcpCall(t, cs, tools.Search, searchArgs("empty bulletin"), &got, "")
	if got.ID != emptyID || got.Items == nil || len(got.Items) != 0 {
		t.Fatal("recorded empty search", got)
	}
	if _, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "order.submit", Arguments: struct{}{}}); err == nil {
		t.Fatal("article altered tool access")
	}
	type testcase struct {
		binding tools.NewsBinding
		code    string
	}
	for _, x := range []testcase{
		{tools.NewsBinding{Query: "different", TimeRange: "day", SnapshotID: id}, "SCOPE_MISMATCH"},
		{tools.NewsBinding{Query: query, TimeRange: "day", SnapshotID: save(query, f.scope.AsOf+1, articles)}, "SCOPE_MISMATCH"},
		{tools.NewsBinding{Query: query, TimeRange: "day", SnapshotID: save(query, f.scope.AsOf-2*24*evidence.HourMillis, articles)}, "STALE_DATA"},
		{tools.NewsBinding{Query: query, TimeRange: "day", SnapshotID: save(query, f.scope.AsOf, []evidence.Article{article(strings.Repeat("a", 18000), "", "", "large link")})}, "TOOL_RESULT_TOO_LARGE"},
	} {
		bound := f
		bound.scope.News = []tools.NewsBinding{x.binding}
		mcpCall(t, bound.memory(t, ""), tools.Search, searchArgs(x.binding.Query), nil, x.code)
	}
	// Size the exact MCP result, including SDK-added protocol metadata.
	sizeCase := func(extra int, code string) int {
		bound := f
		id := save(query, f.scope.AsOf, []evidence.Article{article("size"+strings.Repeat("a", extra), "", "", "size fixture")})
		bound.scope.News = []tools.NewsBinding{{Query: query, TimeRange: "day", SnapshotID: id}}
		r := mcpCall(t, bound.memory(t, ""), tools.Search, searchArgs(query), &got, code)
		wire, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return len(wire)
	}
	base := sizeCase(0, "")
	n := (tools.MaxResult - base) / 2 // one ASCII byte occurs in each representation
	near := sizeCase(n, "")
	if near > tools.MaxResult || near < tools.MaxResult-1 {
		t.Fatal("unexpected encoded size", base, near)
	}
	sizeCase(n+1, "TOOL_RESULT_TOO_LARGE")
	t.Logf("complete_mcp_result_bytes=%d next_two_bytes_rejected=true", near)
	var orders int
	if err := f.archive.Pool.QueryRow(ctx, "SELECT count(*) FROM order_intents").Scan(&orders); err != nil || orders != 0 {
		t.Fatal(orders, err)
	}
	t.Log("frozen_articles=6 eligible=3 unknown_labeled=true provider_dates_checked=true output_count_limit=1 recorded_empty=OK full_wire_size_capped=true quoted_instruction_preserved=true order_tools=0 order_intents=0")
}

func TestResearchMCPAccountAndQuoteBindings(t *testing.T) {
	f := researchDemo(t)
	f.scope.Tools = []string{tools.Account, tools.Quote}
	test := func(bound researchFixture, tool string, args any, code string) {
		t.Helper()
		mcpCall(t, bound.memory(t, ""), tool, args, nil, code)
	}
	peer := f
	peer.accounts.AccountID = "unrelated"
	test(peer, tools.Account, struct{}{}, "SNAPSHOT_MISSING")
	epoch := f
	epoch.scope.AccountEpoch++
	test(epoch, tools.Account, struct{}{}, "SNAPSHOT_MISSING")
	later := f
	later.scope.AsOf += 6000
	test(later, tools.Account, struct{}{}, "STALE_DATA")
	test(later, tools.Quote, map[string]any{"symbol": "BTCUSDT"}, "STALE_DATA")
	missing := f
	missing.scope.QuoteReceivedAt--
	test(missing, tools.Quote, map[string]any{"symbol": "BTCUSDT"}, "SNAPSHOT_MISSING")
	if _, err := f.archive.Pool.Exec(t.Context(), "UPDATE account_snapshots SET managed_nav=managed_nav+1 WHERE account_id=$1 AND observed_at=$2", f.accounts.AccountID, f.scope.AccountObservedAt); err != nil {
		t.Fatal(err)
	}
	test(f, tools.Account, struct{}{}, "SNAPSHOT_CORRUPT")
	t.Log("account_config_bound=true epoch_bound=true quote_receipt_bound=true stale_account_and_quote_rejected=true stored_NAV_checked=true")
}

func TestResearchMCPConcurrentToolLimits(t *testing.T) {
	f := researchDemo(t)
	f.scope.Tools = []string{tools.Account, tools.Quote}
	cs, _, _ := f.httpClient(t, "")
	ctx := t.Context()
	tx, err := f.archive.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "LOCK account_snapshots IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	type reply struct {
		r   *mcp.CallToolResult
		err error
	}
	done := make(chan reply, 2)
	start := time.Now()
	for range 2 {
		go func() {
			r, e := cs.CallTool(ctx, &mcp.CallToolParams{Name: tools.Account, Arguments: struct{}{}})
			done <- reply{r, e}
		}()
	}
	for {
		var waiting int
		if err = f.archive.Pool.QueryRow(ctx, "SELECT count(*) FROM pg_locks WHERE relation='account_snapshots'::regclass AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT granted").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting == 2 {
			break
		}
		if time.Since(start) > 3*time.Second {
			t.Fatalf("expected two waiting database reads, got %d", waiting)
		}
		time.Sleep(10 * time.Millisecond)
	}
	mcpCall(t, cs, tools.Quote, map[string]any{"symbol": "BTCUSDT"}, nil, "TOOL_BUSY")
	for range 2 {
		select {
		case v := <-done:
			if v.err != nil || v.r == nil || !v.r.IsError || len(v.r.Content) != 1 || v.r.Content[0].(*mcp.TextContent).Text != "TOOL_TIMED_OUT" {
				t.Fatal(v.r, v.err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("read exceeded deadline")
		}
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var quote evidence.Quote
	mcpCall(t, cs, tools.Quote, map[string]any{"symbol": "BTCUSDT"}, &quote, "")
	if !slices.Contains(f.data.Account.Quotes, quote) {
		t.Fatal(quote)
	}
	t.Logf("simultaneous_db_reads=2 third=TOOL_BUSY timed_out=2 elapsed_ms=%d next_quote=OK", time.Since(start).Milliseconds())
}

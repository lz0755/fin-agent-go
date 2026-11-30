//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/compute"
	"github.com/lz0755/fin-agent-go/internal/computeclient"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type researchFixture struct {
	archive  store.Archive
	accounts store.Accounts
	data     store.Fixture
	scope    tools.Scope
	dsn, cfg string
}

func researchDemo(t *testing.T) researchFixture {
	t.Helper()
	db, dsn := recoveryDatabase(t)
	a, acc, fx := setupOn(t, db)
	ids, err := a.Import(t.Context(), acc, fx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("../deploy/research-replay.json")
	if err != nil {
		t.Fatal(err)
	}
	scope, err := tools.ReadScope(bytes.NewReader(b))
	if err != nil || scope.Bars[0].DatasetID != ids.Dataset || scope.News[0].SnapshotID != ids.News {
		t.Fatal(scope, ids, err)
	}
	snap, err := acc.Current(t.Context())
	if err != nil || scope.AccountEpoch != snap.Epoch {
		t.Fatal(snap, err)
	}
	return researchFixture{a, acc, fx, scope, dsn, recoveryConfig(t, acc.AccountID, a.Dir)}
}

func (f researchFixture) memory(t *testing.T, socket string) *mcp.ClientSession {
	t.Helper()
	server, err := tools.NewServer(f.archive, f.accounts, f.scope, socket)
	if err != nil {
		t.Fatal(err)
	}
	a, b := mcp.NewInMemoryTransports()
	ss, err := server.Connect(t.Context(), a, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ss.Close() })
	return mcpConnect(t, b)
}
func mcpConnect(t *testing.T, tr mcp.Transport) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "offline-eval", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), tr, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

type researchBearer struct{ token string }

func (b researchBearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

func (f researchFixture) httpClient(t *testing.T, socket string) (*mcp.ClientSession, string, string) {
	t.Helper()
	url, _ := replayListener(t, f.cfg)
	b, err := json.Marshal(f.scope)
	if err != nil {
		t.Fatal(err)
	}
	bindings := filepath.Join(t.TempDir(), "scope.json")
	if err = os.WriteFile(bindings, b, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cmd := recoveryCommand(ctx, f.dsn, f.cfg, "serve-research-mcp", bindings, socket)
	token := rand.Text() + rand.Text()
	cmd.Env = []string{"PATH=/no-docker-or-external-clients", "FIN_DATABASE_URL=" + f.dsn, "FIN_MCP_TOKEN=" + token, "GORACE=atexit_sleep_ms=0"}
	var diag bytes.Buffer
	cmd.Stderr = &diag
	if err = cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	url += "/mcp"
	end := time.Now().Add(8 * time.Second)
	for {
		select {
		case <-done:
			t.Fatalf("research service exited: %s", diag.Bytes())
		default:
		}
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 401 {
				break
			}
		}
		if time.Now().After(end) {
			t.Fatal("service did not listen")
		}
		time.Sleep(15 * time.Millisecond)
	}
	client := &http.Client{Transport: researchBearer{token}, Timeout: 75 * time.Second}
	session := mcpConnect(t, &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: client, DisableStandaloneSSE: true, MaxRetries: -1, MaxEventSize: 64 << 10})
	return session, url, token
}

func mcpCall(t *testing.T, cs *mcp.ClientSession, name string, args any, out any, code string) *mcp.CallToolResult {
	t.Helper()
	got, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(name, err)
	}
	if code != "" {
		if !got.IsError || got.StructuredContent != nil || len(got.Content) != 1 {
			t.Fatalf("%s expected %s, got isError=%t content_parts=%d", name, code, got.IsError, len(got.Content))
		}
		msg, ok := got.Content[0].(*mcp.TextContent)
		if !ok || msg.Text != code {
			t.Fatalf("%s error %v, want %s", name, got.Content, code)
		}
		return got
	}
	if got.IsError || got.StructuredContent == nil || len(got.Content) != 1 {
		t.Fatalf("%s unexpected result %+v, content %v", name, got, got.Content)
	}
	data, err := json.Marshal(got.StructuredContent)
	if err != nil || json.Unmarshal(data, out) != nil {
		t.Fatalf("invalid structured content: %s %v", data, err)
	}
	return got
}
func barArgs(n int) map[string]any {
	return map[string]any{"symbol": "BTCUSDT", "timeframe": "1h", "limit": n}
}
func searchArgs(query string) map[string]any {
	return map[string]any{"query": query, "time_range": "day", "max_results": 5}
}
func indicatorArgs(id string) map[string]any {
	return map[string]any{"dataset_id": id, "tool_id": analysis.FixedToolID, "parameters": map[string]any{"annualized": false, "rsi_period": 14}}
}

func TestResearchMCPReplayTools(t *testing.T) {
	f := researchDemo(t)
	ctx := t.Context()
	// Install newer values to prove the MCP service does not read the latest records.
	q := f.data.Account.Quotes[0]
	q.ReceivedAt += 100
	q.SourceTime += 100
	q.Bid = "60000"
	if err := f.archive.SaveQuotes(ctx, []evidence.Quote{q}, q.ReceivedAt); err != nil {
		t.Fatal(err)
	}
	next := f.data.Account
	next.ObservedAt += 1000
	next.Balances = slices.Clone(next.Balances)
	next.Balances[0].Free = "901"
	if err := f.accounts.Record(ctx, next, next.ObservedAt, false); err != nil {
		t.Fatal(err)
	}
	cs, url, token := f.httpClient(t, filepath.Join(t.TempDir(), "executor.sock"))
	caps := cs.InitializeResult().Capabilities
	if caps.Tools == nil || caps.Tools.ListChanged || caps.Logging != nil || caps.Prompts != nil || caps.Resources != nil {
		t.Fatal("unexpected MCP capabilities", caps)
	}
	list, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, v := range list.Tools {
		names = append(names, v.Name)
		if v.Annotations == nil || !v.Annotations.ReadOnlyHint || v.Annotations.OpenWorldHint == nil || *v.Annotations.OpenWorldHint || v.OutputSchema == nil {
			t.Fatal(v)
		}
	}
	want := slices.Clone(f.scope.Tools)
	slices.Sort(want)
	slices.Sort(names)
	if !slices.Equal(names, want) {
		t.Fatal(names, want)
	}

	var bars struct {
		ID      string         `json:"dataset_id"`
		Rows    int            `json:"row_count"`
		First   int64          `json:"first_open_time"`
		Last    int64          `json:"last_close_time"`
		Preview []evidence.Bar `json:"preview"`
	}
	res := mcpCall(t, cs, tools.ClosedBars, barArgs(24), &bars, "")
	if bars.ID != f.scope.Bars[0].DatasetID || bars.Rows != 24 || bars.First != f.data.Dataset.Bars[0].OpenTime || bars.Last >= f.scope.AsOf ||
		!slices.Equal(bars.Preview, f.data.Dataset.Bars[21:]) || res.Meta["research_run_id"] != f.scope.RunID {
		t.Fatal(bars, res.Meta)
	}
	var quote evidence.Quote
	mcpCall(t, cs, tools.Quote, map[string]any{"symbol": "BTCUSDT"}, &quote, "")
	if quote != f.data.Account.Quotes[0] || quote == q {
		t.Fatal(quote, q)
	}
	var account store.RecordedAccount
	mcpCall(t, cs, tools.Account, struct{}{}, &account, "")
	if account.Account != f.accounts.AccountID || account.Epoch != f.scope.AccountEpoch || account.Version != 1 || account.ObservedAt != f.scope.AsOf ||
		account.NAV != "35000" || !slices.Equal(account.Balances, f.data.Account.Balances) || !slices.Equal(account.OpenOrders, f.data.Account.OpenOrders) {
		t.Fatal(account)
	}
	var news struct {
		Items []struct {
			evidence.Item
			Confidence string `json:"date_confidence"`
		} `json:"items"`
	}
	mcpCall(t, cs, tools.Search, searchArgs(f.scope.News[0].Query), &news, "")
	if len(news.Items) != 1 || news.Items[0].Confidence != "PROVIDER_REPORTED" || news.Items[0].FirstSeen != f.scope.AsOf || !evidence.DigestPattern.MatchString(news.Items[0].ID) {
		t.Fatal(news)
	}
	mcpCall(t, cs, tools.ClosedBars, barArgs(23), nil, evidence.ErrMissing.Error())
	mcpCall(t, cs, tools.Search, searchArgs("unrecorded search"), nil, evidence.ErrMissing.Error())
	mcpCall(t, cs, tools.Quote, map[string]any{"symbol": "ETHUSDT"}, nil, evidence.ErrScope.Error())
	mcpCall(t, cs, tools.Indicators, indicatorArgs(strings.Repeat("f", 64)), nil, evidence.ErrScope.Error())

	for name, test := range map[string]struct {
		tool string
		args any
	}{
		"deadline override":    {tools.ClosedBars, map[string]any{"symbol": "BTCUSDT", "timeframe": "1h", "limit": 24, "as_of": 1}},
		"account override":     {tools.Account, map[string]any{"account_id": "peer"}},
		"environment override": {tools.Account, map[string]any{"venue": "another"}},
		"role override":        {tools.Account, map[string]any{"tools": []string{tools.Quote}}},
		"unknown parameter":    {tools.Indicators, map[string]any{"dataset_id": bars.ID, "tool_id": analysis.FixedToolID, "parameters": map[string]string{"input_path": "local"}}},
		"unknown tool version": {tools.Indicators, map[string]any{"dataset_id": bars.ID, "tool_id": "other/v1"}},
		"large limit":          {tools.ClosedBars, barArgs(10001)},
		"bounded news":         {tools.Search, map[string]any{"query": "q", "time_range": "all", "max_results": 99}},
	} {
		t.Run(name, func(t *testing.T) { mcpCall(t, cs, test.tool, test.args, nil, "INVALID_TOOL_ARGUMENTS") })
	}
	if _, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "account.change_limits", Arguments: map[string]any{}}); err == nil {
		t.Fatal("unregistered operation callable")
	}
	if _, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "order.submit", Arguments: map[string]any{}}); err == nil {
		t.Fatal("unregistered order callable")
	}
	localHTTPBoundaries(t, url, token)
	// A plain HTTP client can use the documented stateless 2025-11-25 request.
	msg := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"market.get_quote","arguments":{"symbol":"BTCUSDT"},"_meta":{"as_of":1,"account_id":"other"}}}`
	req, err := http.NewRequestWithContext(ctx, "POST", url, strings.NewReader(msg))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("MCP-Protocol-Version", "2025-11-25")
	resp, err := (&http.Client{Transport: researchBearer{token}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var envelope struct {
		Result struct {
			Data evidence.Quote `json:"structuredContent"`
		} `json:"result"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&envelope); err != nil || resp.StatusCode != 200 || envelope.Result.Data != quote {
		t.Fatal("stateless quote", resp.StatusCode, envelope, err)
	}
	var jobs, intents int
	if err = f.archive.Pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM calculation_jobs),(SELECT count(*) FROM order_intents)").Scan(&jobs, &intents); err != nil || jobs != 0 || intents != 0 {
		t.Fatal(jobs, intents, err)
	}
	t.Logf("production_http=true tools=%v frozen_rows=%d preview=%d newer_quote_excluded=true account_epoch=%d recorded_version=%d nav=%s search_hits=%d out_of_scope_jobs=%d order_intents=%d", names, bars.Rows, len(bars.Preview), account.Epoch, account.Version, account.NAV, len(news.Items), jobs, intents)
}

func localHTTPBoundaries(t *testing.T, url, token string) {
	t.Helper()
	for _, v := range []struct {
		name, token, origin, host, body string
		want                            int
	}{
		{"no token", "", "", "", "{}", 401}, {"wrong token", "other", "", "", "{}", 401},
		{"cross origin", token, "https://example.org", "", "{}", 403}, {"nonlocal host", token, "", "example.org", "{}", 403},
		{"over HTTP cap", token, "", "", strings.Repeat(" ", 17<<10), 413},
	} {
		t.Run(v.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), "POST", url, io.NopCloser(strings.NewReader(v.body)))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Content-Type", "application/json")
			if v.token != "" {
				req.Header.Set("Authorization", "Bearer "+v.token)
			}
			if v.origin != "" {
				req.Header.Set("Origin", v.origin)
			}
			if v.host != "" {
				req.Host = v.host
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != v.want {
				b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
				t.Fatal(resp.StatusCode, v.want, string(b))
			}
		})
	}
}

func TestResearchMCPFixedCalculation(t *testing.T) {
	f := researchDemo(t)
	short := f.data.Dataset
	short.Bars = short.Bars[len(short.Bars)-14:]
	m, err := f.archive.SaveDataset(t.Context(), short)
	if err != nil {
		t.Fatal(err)
	}
	f.scope.Bars = append(f.scope.Bars, tools.BarBinding{Limit: 14, DatasetID: m.ID})
	dir := computeRuntime(t)
	launchCompute(t, f.dsn, f.cfg, dir, "../bin/compute-executor")
	cs, _, _ := f.httpClient(t, filepath.Join(dir, "executor.sock"))
	args := indicatorArgs(f.scope.Bars[0].DatasetID)
	if err := computeEngine(t, "fixed-indicators").CheckLimits(t.Context()); err != nil {
		if errors.Is(err, compute.ErrLimits) {
			mcpCall(t, cs, tools.Indicators, args, nil, compute.ErrLimits.Error())
		}
		t.Fatalf("formal five-tool acceptance requires enforcing Docker: %v", err)
	}
	var calc computeclient.Result
	mcpCall(t, cs, tools.Indicators, args, &calc, "")
	v := calc.Indicators
	if v.DatasetID != f.scope.Bars[0].DatasetID || v.InputHash == v.DatasetID || v.Version != analysis.FixedToolID || v.Window.Rows != 24 ||
		v.Metrics.RSI == nil || *v.Metrics.RSI != 100 || v.Metrics.Bollinger == nil || v.Metrics.Bollinger.Middle != 59990.5 || v.Quality != "OK" {
		t.Fatal(calc)
	}
	var state, cleanup, hash string
	if err := f.archive.Pool.QueryRow(t.Context(), "SELECT state,cleanup_status,input_sha256 FROM calculation_jobs WHERE job_id=$1 AND run_id=$2", calc.JobID, calc.RunID).Scan(&state, &cleanup, &hash); err != nil || state != "SUCCEEDED" || cleanup != "CLEAN" || hash != v.InputHash {
		t.Fatal(state, cleanup, hash, err)
	}
	var warm computeclient.Result
	mcpCall(t, cs, tools.Indicators, map[string]any{"dataset_id": m.ID, "tool_id": analysis.FixedToolID}, &warm, "")
	w := warm.Indicators
	if w.DatasetID != m.ID || w.Window.Rows != 14 || w.Quality != "INSUFFICIENT_HISTORY" || w.Metrics.RSI != nil || w.Metrics.Bollinger != nil || w.Metrics.Volatility != nil ||
		!slices.Equal(w.Warnings, []string{"RSI_NEEDS_15_CLOSES", "BOLLINGER_NEEDS_20_CLOSES", "VOLATILITY_NEEDS_21_CLOSES"}) {
		t.Fatal("warm-up", w)
	}
	t.Logf("warmup_rows=14 warmup_metrics=null warmup_quality=INSUFFICIENT_HISTORY http_mcp_to_private_worker=true job=%s exact_attempt=%s physical_sha256=%s rows=24 RSI=100 middle=59990.5 receipt=%s/%s", calc.JobID, calc.RunID, hash, state, cleanup)
}

func TestResearchMCPFailedCalculationReceipt(t *testing.T) {
	f := researchDemo(t)
	dir := computeRuntime(t)
	launchCompute(t, f.dsn, f.cfg, dir, installedFixture(t, "contract-invalid"))
	cs := f.memory(t, filepath.Join(dir, "executor.sock"))
	code := analysis.ErrIndicatorResult.Error()
	if err := computeEngine(t, "contract-invalid").CheckLimits(t.Context()); err != nil {
		if !errors.Is(err, compute.ErrLimits) {
			t.Fatal(err)
		}
		code = compute.ErrLimits.Error()
	}
	r := mcpCall(t, cs, tools.Indicators, indicatorArgs(f.scope.Bars[0].DatasetID), nil, code)
	job, jok := r.Meta["compute_job_id"].(string)
	run, rok := r.Meta["compute_run_id"].(string)
	if !jok || !rok || r.Meta["research_run_id"] != f.scope.RunID || len(run) != 32 || !strings.HasPrefix(job, f.scope.RunID+"-") {
		t.Fatal(r.Meta)
	}
	var state, cleanup, recorded string
	var empty bool
	err := f.archive.Pool.QueryRow(t.Context(), "SELECT state,cleanup_status,error_code,result IS NULL FROM calculation_jobs WHERE job_id=$1 AND run_id=$2", job, run).Scan(&state, &cleanup, &recorded, &empty)
	if err != nil || state != "FAILED" || cleanup != "CLEAN" || recorded != code || !empty {
		t.Fatal(state, cleanup, recorded, empty, err)
	}
	t.Logf("mcp_failure=%s accepted_job_and_attempt_match=true stored_result=null cleanup=%s", code, cleanup)
}

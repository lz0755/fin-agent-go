//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/research/record"
)

// Launch the shipped HTTP service, including its real request and write
// deadlines. Keep the database and research worker alive across API restarts.
func reportService(t *testing.T, f researchFixture) (string, string, func()) {
	t.Helper()
	url, _ := replayListener(t, f.cfg)
	token := rand.Text() + rand.Text()
	ctx, cancel := context.WithCancel(t.Context())
	cmd := recoveryCommand(ctx, f.dsn, f.cfg, "serve")
	cmd.Env = append(cmd.Env, "FIN_API_TOKEN="+token, "GORACE=atexit_sleep_ms=0")
	var diag bytes.Buffer
	cmd.Stderr = &diag
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	stop := sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	client := &http.Client{Timeout: 250 * time.Millisecond}
	until := time.Now().Add(7 * time.Second)
	for time.Now().Before(until) {
		select {
		case <-done:
			t.Fatalf("HTTP service ended %s", diag.Bytes())
		default:
		}
		resp, err := client.Get(url + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return url, token, stop
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("HTTP service did not listen")
	return "", "", nil
}
func reportRequest(t *testing.T, method, url, token string, cursors []string, status int) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for _, c := range cursors {
		req.Header.Add("Last-Event-ID", c)
	}
	client := http.Client{Timeout: 25 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != status {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 3000))
		resp.Body.Close()
		t.Fatalf("%s %s status=%d body=%s", method, url, resp.StatusCode, raw)
	}
	return resp
}
func sseRecords(t *testing.T, resp *http.Response, limit int) []record.Event {
	t.Helper()
	defer resp.Body.Close()
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatal(resp.Header)
	}
	scan := bufio.NewScanner(resp.Body)
	var ev record.Event
	var id, kind string
	var out []record.Event
	for scan.Scan() {
		line := scan.Text()
		switch {
		case strings.HasPrefix(line, ":"):
			continue
		case strings.HasPrefix(line, "id: "):
			id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			kind = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			if err := json.Unmarshal([]byte(line[6:]), &ev); err != nil {
				t.Fatal(err)
			}
		case line == "" && id != "":
			if id != strconv.FormatInt(ev.Seq, 10) || kind != ev.Kind {
				t.Fatal(id, kind, ev)
			}
			out = append(out, ev)
			if limit > 0 && len(out) == limit {
				return out
			}
			id, kind = "", ""
			ev = record.Event{}
		}
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
func TestResearchReportHTTPReconnect(t *testing.T) {
	f := researchDemo(t)
	url, token, stop := reportService(t, f)
	const id = "http-reconnect"
	path := "/api/research-runs/" + id
	last := decisionTurn(t, researchDecision("NO_ACTION"))
	last.DelayMS = 11000
	last.ExpectToolReplies = []string{"q"}
	args := researchArgs(t, f, id, loopBudget(t), reportScript(functionsTurn(t, quoteCall(t, "q")), last), "/unused/socket")
	process := startResearch(t, f, args)
	pendingModel(t, f, id, 3)
	for _, suffix := range []string{"", "/events"} {
		reportRequest(t, "GET", url+path+suffix, "", nil, 401).Body.Close()
	}
	events := sseRecords(t, reportRequest(t, "GET", url+path+"/events", token, nil, 200), 2)
	firstStatus := reportRequest(t, "GET", url+path, token, nil, 200)
	var state record.Report
	if err := json.NewDecoder(firstStatus.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	firstStatus.Body.Close()
	if state.Status != "RUNNING" || state.ReportStatus != "PARTIAL" || state.Decision != nil || state.EventCursor < events[1].Seq || len(state.Observations) != 1 {
		t.Fatal(state.Status, state.EventCursor, state.Observations)
	}
	stop()
	// A fresh process has no access to the old HTTP connection or its cursor.
	url, token, _ = reportService(t, f)
	rest := sseRecords(t, reportRequest(t, "GET", url+path+"/events", token, []string{strconv.FormatInt(events[1].Seq, 10)}, 200), 0)
	events = append(events, rest...)
	var kinds []string
	for i, ev := range events {
		if ev.RunID != id || ev.Seq != int64(i+1) {
			t.Fatal(ev)
		}
		kinds = append(kinds, ev.Kind)
	}
	if !slices.Equal(kinds, []string{"started", "reserved", "settled", "reserved", "settled", "reserved", "settled", "finished"}) || events[len(events)-1].State != "COMPLETED" {
		t.Fatal(events)
	}
	select {
	case <-process.done:
	case <-time.After(8 * time.Second):
		t.Fatal("worker did not finish")
	}
	if process.err != nil {
		t.Fatal(process.err, process.stderr.String())
	}
	p := fetchReport(t, f, id)
	req := reportRequest(t, "GET", url+path, token, nil, 200)
	var remote record.Report
	if err := json.NewDecoder(req.Body).Decode(&remote); err != nil {
		t.Fatal(err)
	}
	req.Body.Close()
	if remote.BindingHash != p.BindingHash || remote.EventCursor != 8 || remote.Decision == nil || p.Totals.Models != 2 || p.Totals.Tools != 1 || p.ElapsedMS < 10000 {
		t.Fatal(p.Status, p.ElapsedMS, p.Totals, remote.EventCursor)
	}
	for _, c := range [][]string{{"-1"}, {"01"}, {"+1"}, {"9223372036854775808"}, {"1", "2"}} {
		reportRequest(t, "GET", url+path+"/events", token, c, 400).Body.Close()
	}
	reportRequest(t, "GET", url+path+"/events", token, []string{"9"}, 409).Body.Close()
	reportRequest(t, "GET", url+path+"/events", token, []string{"8"}, 204).Body.Close()
	reportRequest(t, "GET", url+path+"?token=fake", token, nil, 400).Body.Close()
	reportRequest(t, "POST", url+path, token, nil, 405).Body.Close()
	reportRequest(t, "GET", url+"/api/research-runs/no-such-run/events", token, nil, 404).Body.Close()
	other := f
	other.cfg = recoveryConfig(t, "another-fixture-account", f.archive.Dir)
	foreign, ft, _ := reportService(t, other)
	for _, suffix := range []string{"", "/events"} {
		reportRequest(t, "GET", foreign+path+suffix, ft, nil, 404).Body.Close()
	}
	noResearchOrders(t, t.Context(), f)
	t.Logf("http_service_restarts=1 disconnected_after=2 resumed_from=3 terminal_event=8 elapsed_ms=%d additional_model_or_tool_calls=0 auth_and_account_checked=true", p.ElapsedMS)
}
func TestResearchReportEventHistory(t *testing.T) {
	f := researchDemo(t)
	j := record.Reader{Pool: f.archive.Pool, Account: f.accounts.AccountID}
	l := researchLease(t, f, "event-pages", loopBudget(t))
	for i := range 10 {
		if _, err := l.ReserveTool(t.Context(), "branch-"+strconv.Itoa(i), "market.get_quote"); err != nil {
			t.Fatal(err)
		}
	}
	active, err := j.Events(t.Context(), "event-pages", 0)
	if err != nil || active.Terminal || active.Latest != 11 {
		t.Fatal(active, err)
	}
	l.Close()
	var got []record.Event
	var cursor int64
	for {
		p, err := j.Events(t.Context(), "event-pages", cursor)
		if err != nil || !p.Terminal || len(p.Events) == 0 || len(p.Events) > 16 {
			t.Fatal(p, err)
		}
		got = append(got, p.Events...)
		cursor = got[len(got)-1].Seq
		if cursor == p.Latest {
			break
		}
	}
	if len(got) != 22 || got[21].Kind != "finished" || got[21].State != "INTERRUPTED" {
		t.Fatal(got)
	}
	for i, e := range got {
		if e.Seq != int64(i+1) || i >= 11 && i < 21 && (e.State != "UNKNOWN" || e.Kind != "settled") {
			t.Fatal(i, e)
		}
	}
	noResearchOrders(t, t.Context(), f)
	t.Log("durable_events=22 page_sizes=16,6 orphan_pending=10 terminal_event_last=true")
}

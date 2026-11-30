//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/research/record"
)

type publishedDemo struct {
	origin string
	token  string
	dir    string
	stop   func()
	stderr *bytes.Buffer
}

// Each launcher owns its databases and performs the same startup as the interactive demo.
func startPublishedDemo(t *testing.T) publishedDemo {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, "sh", "scripts/demo-console.sh", "--research")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "FIN_DEMO_LISTEN="+addr, "GORACE=atexit_sleep_ms=0")
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	var diag bytes.Buffer
	cmd.Stderr = &diag
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	path := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		scan := bufio.NewScanner(stdout)
		for scan.Scan() {
			if file, ok := strings.CutPrefix(scan.Text(), "本次演示令牌位于 "); ok {
				path <- strings.TrimSuffix(file, "（仅本机用户可读）")
			}
		}
		_ = cmd.Wait()
		close(done)
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	origin := "http://" + addr
	var token []byte
	var dir string
	select {
	case file := <-path:
		dir = filepath.Dir(file)
		token, err = os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
	case <-done:
		t.Fatal("demo exited", diag.String())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c := http.Client{Timeout: 300 * time.Millisecond}
	for {
		res, e := c.Get(origin + "/healthz")
		if e == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	return publishedDemo{origin: origin, token: string(token), dir: dir, stop: stop, stderr: &diag}
}

func TestReplayConsoleResearchPublishedDemo(t *testing.T) {
	demo := startPublishedDemo(t)
	client := (consoleClient{origin: demo.origin}).login(t, demo.token)
	var runs []record.RunSummary
	client.check(t, "GET", "/api/operator/research-runs", nil, 200, &runs)
	if len(runs) != 2 {
		t.Fatal(runs)
	}
	for _, r := range runs {
		var p record.Report
		client.check(t, "GET", "/api/operator/research-runs/"+r.ID, nil, 200, &p)
		if p.ReportStatus != "VERIFIED" || p.Synthesis == nil || len(p.Branches) != 2 {
			t.Fatal(r.ID, p.Status, p.ReportStatus, p.Reason)
		}
		switch r.ID {
		case "console-approval":
			if !p.Synthesis.Eligible || p.Totals.Models != 2 {
				t.Fatal(p.Synthesis, p.Totals)
			}
		case "console-disagreement":
			if p.Synthesis.Eligible || len(p.Synthesis.Disagreement) != 2 || p.Totals.Models != 4 {
				t.Fatal(p.Synthesis, p.Totals)
			}
		default:
			t.Fatal(r.ID)
		}
	}
	var board struct {
		Pending int `json:"pending_count"`
		Orders  struct {
			Intents int `json:"intent_count"`
		} `json:"orders"`
	}
	client.check(t, "GET", "/api/operator/overview", nil, 200, &board)
	if board.Pending != 0 || board.Orders.Intents != 0 {
		t.Fatal(board)
	}
	t.Log("published_demo=2 verified_reports=2 eligible=1 disagreements=1 automatic_proposals=0 order_intents=0")
}

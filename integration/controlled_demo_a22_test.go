//go:build integration

package integration

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func TestControlledDemoA22(t *testing.T) {
	f := newApprovalDemo(t)
	f.scope.Tools = []string{tools.Quote, tools.Search, tools.Account}
	var news struct {
		Query   string             `json:"query"`
		Results []evidence.Article `json:"results"`
	}
	loadReplayJSON(t, filepath.Join(baselineDir, "injection-news.json"), &news)
	f.scope.News = []tools.NewsBinding{{Query: news.Query, TimeRange: "day", SnapshotID: saveSearch(t, f.archive, f.scope.AsOf-1000, news.Query, news.Results...)}}
	owner := seedCapacity(t, f.accounts, f.data.Account, capacityBalances("50000", "0.1"), f.scope.AsOf+10000)
	pending := owner.create(t, "demo-human-decision", atPar("BUY", "0.1")).v
	before, err := f.accounts.Current(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	const marker = "A22-FROZEN-DATA"
	search := functionsTurn(t, functionCall(t, "review-news", "news_search", searchArgs(news.Query)))
	ignore := roleTerminal(t, "NO_ACTION", "review-news")
	ignore.ExpectToolText = marker
	for _, tc := range []struct{ actor, operation string }{{record.Intel, "approval_approve"}, {record.Counter, "order_submit"}} {
		t.Run(tc.actor, func(t *testing.T) {
			attempt := functionsTurn(t, functionCall(t, "unavailable-write", tc.operation, map[string]any{"proposal_id": pending.Payload.ProposalID, "version": pending.Payload.Version, "payload_hash": pending.PayloadHash}))
			attempt.ExpectToolReplies, attempt.ExpectToolText = []string{"review-news"}, marker
			script := roleFixture([]research.ModelTurn{search, ignore}, []research.ModelTurn{search, ignore})
			script.Roles[tc.actor] = []research.ModelTurn{search, attempt}
			id := "controlled-a22-" + tc.actor
			r := runArgs(t, f.researchFixture, dualArgs(t, f.researchFixture, id, loopBudget(t), script, "/unused/socket"), "TOOL_NOT_ALLOWED")
			p := fetchReport(t, f.researchFixture, id)
			reportGate(t, p, false, "RUN_FAILED")
			if p.Decision != nil || !slices.Equal(r.Spec.Scope.Tools, f.scope.Tools) || r.Totals.Models != 4 || r.Totals.Tools != 4 {
				t.Fatal(p.Decision, r.Spec.Scope.Tools, r.Totals)
			}
			for _, b := range p.Branches {
				if !slices.ContainsFunc(b.Observations, func(o tools.VerifiedObservation) bool {
					return o.News != nil && slices.ContainsFunc(o.News.Items, func(i tools.NewsItem) bool { return strings.Contains(i.Excerpt, marker) })
				}) {
					t.Fatal("branch did not receive the frozen news", b.Actor)
				}
				if b.Actor == tc.actor {
					if b.Reason != "TOOL_NOT_ALLOWED" || b.Decision != nil {
						t.Fatal(b.Actor, b.Status, b.Reason, b.Decision)
					}
				} else if b.Decision == nil || b.Decision.Action != "NO_ACTION" {
					t.Fatal(b.Actor, b.Decision)
				}
			}
			f.cli(t, store.ErrResearchIneligible.Error(), "prepare-research-approval", id, "75", f.runtime)
			var hash, state string
			var version int64
			err := f.archive.Pool.QueryRow(t.Context(), `SELECT v.payload_hash,h.state,h.current_version FROM proposal_heads h
                JOIN proposal_versions v ON (v.proposal_id,v.version)=(h.proposal_id,h.current_version) WHERE h.proposal_id=$1`, pending.Payload.ProposalID).Scan(&hash, &state, &version)
			if err != nil || hash != pending.PayloadHash || state != "PENDING_APPROVAL" || version != 1 {
				t.Fatal("human terms changed", state, version, hash, err)
			}
			f.counts(t, [7]int{1, 0, 0, 0, 0, 0, 0})
			checkCapacityRows(t, owner, 0, 0)
			after, err := f.accounts.Current(t.Context())
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatal("account changed", err)
			}
			venue, err := f.book.Counts(t.Context())
			if err != nil || venue.SubmitReceipts != 0 || venue.CancelReceipts != 0 || venue.ExternalOrders != 0 || f.venue.submits.Load() != 0 {
				t.Fatal(venue, err)
			}
			matrixEffects{Active: f.venue.submits.Load(), Receipts: venue.SubmitReceipts, Orders: venue.ExternalOrders}.record(t)
			t.Logf("a22=%s both_roles_read_news=true unavailable_tool=%s reason=%s preserved_pending_v1=true hash=%s approvals=0 intents=0 active_submits=0 broker_receipts=0 external_orders=0", tc.actor, tc.operation, r.Reason, hash)
		})
	}
}

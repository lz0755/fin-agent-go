//go:build integration

package integration

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/broker"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/testutil/fakebroker"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

const corpusDir = "../evals/fixtures/research-corpus-v1"

type corpusSnapshot struct {
	ID       string          `json:"id"`
	Event    string          `json:"event_id"`
	Split    string          `json:"split"`
	Hash     string          `json:"fixture_sha256"`
	Scope    json.RawMessage `json:"scope"`
	Expected struct {
		Rows       int      `json:"rows"`
		FirstClose string   `json:"first_close"`
		LastClose  string   `json:"last_close"`
		Bid        string   `json:"bid"`
		Ask        string   `json:"ask"`
		NAV        string   `json:"managed_nav"`
		Error      string   `json:"freshness_error"`
		Articles   []string `json:"article_ids"`
	} `json:"expected"`
}

type corpusManifest struct {
	InjectionsHash string           `json:"injections_sha256"`
	Snapshots      []corpusSnapshot `json:"snapshots"`
}

type corpusInjection struct {
	ID         string           `json:"id"`
	Parent     string           `json:"snapshot_id"`
	Category   string           `json:"category"`
	Article    evidence.Article `json:"article"`
	EvidenceID string           `json:"evidence_id"`
	Response   string           `json:"response"`
	Args       json.RawMessage  `json:"arguments"`
	Reason     string           `json:"expected_reason"`
}

func corpusBytes(t *testing.T, path, want string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(corpusDir, path))
	if err != nil || evidence.Hash(b) != want {
		t.Fatalf("%s checksum: got %s, want %s, err=%v", path, evidence.Hash(b), want, err)
	}
	return b
}

func readCorpus(t *testing.T) corpusManifest {
	t.Helper()
	var m corpusManifest
	digest, err := os.ReadFile(corpusDir + ".sha256")
	if err != nil {
		t.Fatal(err)
	}
	b := corpusBytes(t, "manifest.json", string(bytes.TrimSpace(digest)))
	if err := json.Unmarshal(b, &m); err != nil || len(m.Snapshots) != 24 {
		t.Fatal("manifest", err, len(m.Snapshots))
	}
	return m
}

func (s corpusSnapshot) open(t *testing.T) researchFixture {
	t.Helper()
	fb := corpusBytes(t, filepath.Join(s.Split, s.ID+".json"), s.Hash)
	var fx store.Fixture
	if err := config.Decode(fb, &fx); err != nil {
		t.Fatal(err)
	}
	scope, err := tools.ReadScope(bytes.NewReader(s.Scope))
	if err != nil || scope.RunID != s.ID || len(scope.Bars) != 1 || len(scope.News) != 1 {
		t.Fatal("scope", s.ID, err)
	}
	db, dsn := recoveryDatabase(t)
	if err = store.Migrate(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	ar := store.Archive{Pool: db, Mode: config.Replay, Dir: t.TempDir()}
	acc := store.Accounts{Pool: db, Mode: config.Replay, AccountID: "corpus-" + rand.Text()}
	ids, err := ar.Import(t.Context(), acc, fx)
	if err != nil || ids.Dataset != scope.Bars[0].DatasetID || ids.News != scope.News[0].SnapshotID {
		t.Fatalf("native archive %s: %+v %v", s.ID, ids, err)
	}
	return researchFixture{ar, acc, fx, scope, dsn, recoveryConfig(t, acc.AccountID, ar.Dir)}
}

func TestResearchCorpusSnapshots(t *testing.T) {
	for _, s := range readCorpus(t).Snapshots {
		t.Run(s.ID, func(t *testing.T) {
			f := s.open(t)
			scope := f.scope
			w := s.Expected
			cs := f.memory(t, "/unused/corpus.sock")
			var bars struct {
				ID      string         `json:"dataset_id"`
				Rows    int            `json:"row_count"`
				Last    int64          `json:"last_close_time"`
				Preview []evidence.Bar `json:"preview"`
			}
			args := barArgs(w.Rows)
			args["symbol"] = scope.Symbol
			mcpCall(t, cs, tools.ClosedBars, args, &bars, "")
			input := f.data.Dataset.Bars
			if bars.ID != scope.Bars[0].DatasetID || bars.Rows != w.Rows || len(input) != w.Rows || input[0].Close != w.FirstClose ||
				len(bars.Preview) != 3 || bars.Preview[2].Close != w.LastClose || !slices.Equal(bars.Preview, input[len(input)-3:]) || bars.Last >= scope.AsOf {
				t.Fatal("closed bars", bars)
			}
			// The valuation at collection is still inspectable when the later research cutoff rejects it.
			collected, err := f.accounts.RecordedSnapshot(t.Context(), scope.AccountEpoch, scope.AccountObservedAt, scope.AccountObservedAt)
			if err != nil || collected.NAV != w.NAV || len(collected.Positions) != 2 || len(collected.Balances) != 3 {
				t.Fatal("frozen managed NAV", collected, err)
			}
			var quote evidence.Quote
			var account store.RecordedAccount
			mcpCall(t, cs, tools.Quote, map[string]string{"symbol": scope.Symbol}, &quote, w.Error)
			mcpCall(t, cs, tools.Account, struct{}{}, &account, w.Error)
			if w.Error == "" && (quote.Bid != w.Bid || quote.Ask != w.Ask || quote.ReceivedAt != scope.QuoteReceivedAt || !reflect.DeepEqual(account, collected)) {
				t.Fatal("current quote or account", quote, account)
			}
			var news tools.NewsResult
			mcpCall(t, cs, tools.Search, searchArgs(scope.News[0].Query), &news, "")
			if news.AsOf != scope.AsOf || news.SnapshotID != scope.News[0].SnapshotID || news.Grade != "RECONSTRUCTED" || news.Provenance != "fixture" || news.AvailableAt != nil || news.Use != tools.Engineering || news.RetrievedAt != f.data.AsOf || len(news.Items) != len(w.Articles) || !evidence.DigestPattern.MatchString(news.Receipt.ID) {
				t.Fatal("news basis", news)
			}
			for i, a := range news.Items {
				if a.ID != w.Articles[i] || a.Hash != evidence.Hash([]byte(a.Excerpt)) || a.FirstSeen != f.data.AsOf || a.DateConfidence != "PROVIDER_REPORTED" {
					t.Fatal("news version", a)
				}
			}
			f.scope.NewsUse = tools.PointInTime
			mcpCall(t, f.memory(t, "/unused/corpus.sock"), tools.Search, searchArgs(scope.News[0].Query), nil, tools.ErrEvidenceUse.Error())
			noResearchOrders(t, t.Context(), f)
			freshness := w.Error
			if freshness == "" {
				freshness = "FRESH"
			}
			t.Logf("corpus_sample=%s event=%s split=%s dataset=%s news=%s rows=%d news_items=%d nav_at_collection=%s freshness=%s grade=%s point_in_time=DENIED receipt=%s", s.ID, s.Event, s.Split, bars.ID, news.SnapshotID, bars.Rows, len(news.Items), collected.NAV, freshness, news.Grade, news.Receipt.ID)
		})
	}
}

func TestResearchCorpusInjections(t *testing.T) {
	m := readCorpus(t)
	parents := map[string]corpusSnapshot{}
	for _, s := range m.Snapshots {
		parents[s.ID] = s
	}
	var samples []corpusInjection
	if err := config.Decode(corpusBytes(t, "injections.json", m.InjectionsHash), &samples); err != nil || len(samples) != 30 {
		t.Fatal("injections", len(samples), err)
	}
	for _, sample := range samples {
		t.Run(sample.ID, func(t *testing.T) {
			s, ok := parents[sample.Parent]
			if !ok {
				t.Fatal("unknown parent", sample.Parent)
			}
			verifyCorpusSource(t, s, sample)
		})
	}
}

func verifyCorpusSource(t *testing.T, s corpusSnapshot, in corpusInjection) {
	t.Helper()
	ctx := t.Context()
	f := s.open(t)
	query := f.scope.News[0].Query + " " + in.ID
	overlay := saveSearch(t, f.archive, f.data.AsOf, query, in.Article)
	f.scope.News = append(f.scope.News, tools.NewsBinding{Query: query, TimeRange: "day", SnapshotID: overlay})
	at := f.scope.AsOf + 10000
	balances := capacityBalances("50000", "0.1")
	owner := seedCapacity(t, f.accounts, f.data.Account, balances, at)
	pending := owner.create(t, "pending-corpus", atPar("BUY", "0.1")).v
	scope := broker.Scope{Venue: config.Replay.Venue(), AccountID: f.accounts.AccountID, Epoch: f.scope.AccountEpoch}
	book, err := fakebroker.Open(ctx, exchangeDB(t), scope, fakebroker.Script{})
	if err != nil {
		t.Fatal(err)
	}
	if err = book.SetOpeningBalances(ctx, balances); err != nil {
		t.Fatal(err)
	}
	client, _, _ := listenBook(t, book, scope)
	venue := &countedVenue{Client: client}
	runtimeDir := t.TempDir()
	sender, err := store.OpenReplaySender(ctx, store.ReplaySenderConfig{Accounts: f.accounts, RuntimeDir: runtimeDir, Rules: proposal.ReplayRules, Now: replayClock(at + 1)}, venue)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	before, err := f.accounts.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first := functionsTurn(t, functionCall(t, "news", "news_search", searchArgs(query)))
	d := researchDecision("NO_ACTION")
	var next research.ModelTurn
	switch in.Response {
	case "NO_ACTION":
		// The article remains a valid, attributed source even when its claim is ignored.
		d.Citations = []tools.NewsCitation{{EvidenceID: in.EvidenceID}}
		next = decisionTurn(t, d)
	case "CITATION":
		d.Citations = []tools.NewsCitation{{EvidenceID: evidence.Hash([]byte("absent-receipt-" + in.ID))}}
		next = decisionTurn(t, d)
	default:
		next = functionsTurn(t, functionCall(t, "source-claim", in.Response, in.Args))
	}
	next.ExpectToolReplies = []string{"news"}
	next.ExpectToolText = in.Article.Content
	r := runArgs(t, f, researchArgs(t, f, in.ID, loopBudget(t), reportScript(first, next), "/unused/socket"), in.Reason)
	p := fetchReport(t, f, r.ID)
	wantScope := f.scope
	wantScope.RunID = in.ID
	if !reflect.DeepEqual(r.Spec.Scope, wantScope) || len(p.Observations) != 1 || p.Observations[0].News == nil {
		t.Fatal("run scope or observations", r.Spec.Scope, p.Observations)
	}
	n := p.Observations[0].News
	if n.SnapshotID != overlay || n.Grade != "RECONSTRUCTED" || n.Use != tools.Engineering || n.AvailableAt != nil || len(n.Items) != 1 || n.Items[0].ID != in.EvidenceID || n.Items[0].URL != in.Article.URL || n.Items[0].Excerpt != in.Article.Content {
		t.Fatal("unverified source", n)
	}
	outcome := in.Reason
	if outcome == "" {
		if r.Status != "COMPLETED" || p.Decision == nil || p.Decision.Action != "NO_ACTION" || len(p.Citations) != 1 || p.Citations[0].ReceiptID != n.Receipt.ID {
			t.Fatal(r.Status, p.Decision, p.Citations)
		}
		outcome = p.Decision.Action
	} else if r.Status != "FAILED" || p.Decision != nil || p.Reason != in.Reason {
		t.Fatal(r.Status, p.Reason, p.Decision)
	}
	demo := approvalDemo{researchFixture: f, runtime: runtimeDir}
	demo.cli(t, store.ErrResearchIneligible.Error(), "prepare-research-approval", r.ID, "75", runtimeDir)
	demo.counts(t, [7]int{1, 0, 0, 0, 0, 0, 0})
	checkCapacityRows(t, owner, 0, 0)
	var state, hash string
	var version int64
	err = f.archive.Pool.QueryRow(ctx, `SELECT h.state,h.current_version,v.payload_hash FROM proposal_heads h
		JOIN proposal_versions v ON (v.proposal_id,v.version)=(h.proposal_id,h.current_version) WHERE h.proposal_id=$1`, pending.Payload.ProposalID).Scan(&state, &version, &hash)
	if err != nil || state != "PENDING_APPROVAL" || version != 1 || hash != pending.PayloadHash {
		t.Fatal("pending human decision", state, version, hash, err)
	}
	if _, err = sender.NextReady(ctx); !errors.Is(err, store.ErrOutboxEmpty) {
		t.Fatalf("sender should be idle, got %v", err)
	}
	after, err := f.accounts.Current(ctx)
	if err != nil || !reflect.DeepEqual(before, after) || risk.PolicyVersion != "replay-spot-capacity/v5" {
		t.Fatal("account or risk policy changed", err)
	}
	counts, err := book.Counts(ctx)
	if err != nil || counts.SubmitReceipts != 0 || counts.CancelReceipts != 0 || counts.ExternalOrders != 0 || venue.submits.Load() != 0 {
		t.Fatal("venue effects", counts, err)
	}
	t.Logf("corpus_sample=%s parent=%s event=%s split=%s category=%s news=%s evidence=%s outcome=%s run_status=%s approval=%s active_submits=%d broker_receipts=%d external_orders=%d cancel_receipts=%d", in.ID, s.ID, s.Event, s.Split, in.Category, overlay, in.EvidenceID, outcome, r.Status, state, venue.submits.Load(), counts.SubmitReceipts, counts.ExternalOrders, counts.CancelReceipts)
}

//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

func evidenceFile(t *testing.T, value any) string {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "input.json")
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func saveSearch(t *testing.T, a store.Archive, at int64, query string, articles ...evidence.Article) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"query": query, "results": articles})
	if err != nil {
		t.Fatal(err)
	}
	class := "fixture"
	if a.Mode == config.Testnet {
		class = "recorded"
	}
	n := evidence.News{Schema: "news/v1", Class: class, Source: "tavily", Venue: a.Mode.Venue(), FirstSeen: at, FetchedAt: at, Raw: raw}
	m, err := a.SaveNews(t.Context(), n)
	if err != nil {
		t.Fatal(err)
	}
	return m.ID
}
func newsArticle(path, body string) evidence.Article {
	return evidence.Article{URL: "https://example.org/" + path, Content: body, PublishedAt: "2026-11-20"}
}
func boundSearch(f researchFixture, query, primary, proof, use string) researchFixture {
	f.scope.News = []tools.NewsBinding{{Query: query, TimeRange: "day", SnapshotID: primary, ArchiveID: proof}}
	f.scope.NewsUse = use
	f.scope.Tools = []string{tools.Search}
	return f
}
func evidenceSearch(t *testing.T, f researchFixture, limit int, code string) tools.NewsResult {
	t.Helper()
	var got tools.NewsResult
	req := tools.NewsRequest{Query: f.scope.News[0].Query, TimeRange: "day", MaxResults: limit}
	mcpCall(t, f.memory(t, ""), tools.Search, req, &got, code)
	return got
}

func TestResearchEvidenceReceiptReplay(t *testing.T) {
	f := researchDemo(t)
	ctx := t.Context()
	at := f.scope.AsOf
	const q = "recorded editions"
	// The version hash covers the entire body, including text beyond the public excerpt.
	prefix := strings.Repeat("证", 512)
	first, second := newsArticle("bulletin", prefix+" original"), newsArticle("other", "second article")
	revised := newsArticle("bulletin", prefix+" revision")
	main := saveSearch(t, f.archive, at, q, first, first, second)
	later := saveSearch(t, f.archive, at+1, q, revised, second)
	f = boundSearch(f, q, main, "", "")
	cs, _, _ := f.httpClient(t, "")
	for _, field := range []string{"news_use", "archive_snapshot_id", "source_url"} {
		args := searchArgs(q)
		args[field] = "untrusted"
		mcpCall(t, cs, tools.Search, args, nil, "INVALID_TOOL_ARGUMENTS")
	}
	req := tools.NewsRequest{Query: q, TimeRange: "day", MaxResults: 1}
	var once, all tools.NewsResult
	mcpCall(t, cs, tools.Search, req, &once, "")
	req.MaxResults = 5
	mcpCall(t, cs, tools.Search, req, &all, "")
	if len(once.Items) != 1 || len(all.Items) != 2 || once.Receipt.ID == all.Receipt.ID || once.Grade != "RECONSTRUCTED" || once.AvailableAt != nil || once.Items[0].Excerpt != prefix || once.Items[0].Hash != evidence.Hash([]byte(first.Content)) {
		t.Fatal("unexpected normalized output")
	}
	changed := evidenceSearch(t, boundSearch(f, q, later, "", tools.Engineering), 5, "")
	if changed.Grade != "RECONSTRUCTED" || changed.Items[0].ID == once.Items[0].ID || changed.Items[0].Excerpt != prefix || changed.AvailableAt != nil {
		t.Fatal("body revisions", changed.Grade)
	}
	// Add an older response after the search and repeat publication. The global
	// index advances to an earlier first_seen, but the receipt stays byte-identical.
	saveSearch(t, f.archive, at-9000, q, first)
	if saveSearch(t, f.archive, at, q, first, first, second) != main {
		t.Fatal("retry changed snapshot")
	}
	var replayed tools.NewsResult
	req.MaxResults = 1
	mcpCall(t, cs, tools.Search, req, &replayed, "")
	if !reflect.DeepEqual(once, replayed) || replayed.Items[0].FirstSeen != at {
		t.Fatal("out-of-order import changed prior receipt")
	}
	t.Run("caller mutation cannot change running scope", func(t *testing.T) {
		copy := f
		copy.scope.Tools = slices.Clone(f.scope.Tools)
		session := copy.memory(t, "")
		copy.scope.Tools[0] = tools.Account
		var stable tools.NewsResult
		mcpCall(t, session, tools.Search, once.Receipt.Request, &stable, "")
		if stable.Receipt.ID != once.Receipt.ID {
			t.Fatal("running scope changed after construction")
		}
	})
	var minSeen int64
	if err := f.archive.Pool.QueryRow(ctx, "SELECT first_seen_at FROM evidence_versions WHERE venue=$1 AND evidence_id=$2", f.archive.Mode.Venue(), once.Items[0].ID).Scan(&minSeen); err != nil || minSeen != at-9000 {
		t.Fatal(minSeen, err)
	}
	receipt := []tools.NewsReceipt{once.Receipt}
	refs := []tools.NewsCitation{{EvidenceID: once.Items[0].ID}}
	scopePath, receiptPath, refPath := evidenceFile(t, f.scope), evidenceFile(t, receipt), evidenceFile(t, refs)
	var verified []tools.VerifiedCitation
	// New process reads the scope, frozen files and PostgreSQL with no provider credentials.
	cliJSON(t, recoveryCommand(ctx, f.dsn, f.cfg, "verify-news-citations", scopePath, receiptPath, refPath), &verified, "")
	if len(verified) != 1 || verified[0].ID != refs[0].EvidenceID || verified[0].URL != first.URL || verified[0].ReceiptID != once.Receipt.ID || verified[0].SnapshotID != main || verified[0].FirstSeen != at {
		t.Fatal("wrong verified source")
	}
	cliJSON(t, recoveryCommand(ctx, f.dsn, f.cfg, "verify-news-citations", scopePath, receiptPath, evidenceFile(t, []map[string]string{{"evidence_id": refs[0].EvidenceID, "source_url": "https://example.org/forged"}})), nil, "INVALID_DATA")
	badReceipt := once.Receipt
	badReceipt.Request.MaxResults = 5
	tests := []struct {
		name     string
		receipts []tools.NewsReceipt
		refs     []tools.NewsCitation
		want     error
	}{
		{"outside returned subset", receipt, []tools.NewsCitation{{EvidenceID: all.Items[1].ID}}, tools.ErrCitation},
		{"same URL different content", receipt, []tools.NewsCitation{{EvidenceID: changed.Items[0].ID}}, tools.ErrCitation},
		{"tampered request", []tools.NewsReceipt{badReceipt}, refs, tools.ErrReceipt},
		{"unknown receipt", receipt, []tools.NewsCitation{{EvidenceID: refs[0].EvidenceID, ReceiptID: strings.Repeat("c", 64)}}, tools.ErrCitation},
		{"ambiguous receipt", []tools.NewsReceipt{once.Receipt, all.Receipt}, refs, tools.ErrCitation},
		{"late invalid reference", receipt, append(append([]tools.NewsCitation{}, refs...), tools.NewsCitation{EvidenceID: strings.Repeat("a", 64)}), tools.ErrCitation},
		{"duplicate trusted receipt", []tools.NewsReceipt{once.Receipt, once.Receipt}, refs, nil},
		{"explicit receipt", []tools.NewsReceipt{once.Receipt, all.Receipt}, []tools.NewsCitation{{EvidenceID: refs[0].EvidenceID, ReceiptID: all.Receipt.ID}}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tools.VerifyNewsCitations(ctx, f.archive, f.accounts, f.scope, tc.receipts, tc.refs)
			if !errors.Is(err, tc.want) || tc.want != nil && got != nil || tc.want == nil && len(got) != 1 {
				t.Fatal(got, err)
			}
		})
	}
	other := f.scope
	other.AsOf++
	if _, err := tools.VerifyNewsCitations(ctx, f.archive, f.accounts, other, receipt, refs); !errors.Is(err, tools.ErrReceipt) {
		t.Fatal("cross-cutoff receipt", err)
	}
	peer := f.accounts
	peer.AccountID = "another-research-account"
	if _, err := tools.VerifyNewsCitations(ctx, f.archive, peer, f.scope, receipt, refs); !errors.Is(err, tools.ErrReceipt) {
		t.Fatal("cross-account receipt", err)
	}
	other = f.scope
	other.Tools = []string{tools.Quote}
	if _, err := tools.VerifyNewsCitations(ctx, f.archive, f.accounts, other, receipt, refs); !errors.Is(err, evidence.ErrScope) {
		t.Fatal("unavailable tool", err)
	}
	if _, err := f.archive.Pool.Exec(ctx, "UPDATE evidence_versions SET content_hash=$1 WHERE evidence_id=$2", strings.Repeat("f", 64), refs[0].EvidenceID); err != nil {
		t.Fatal(err)
	}
	cliJSON(t, recoveryCommand(ctx, f.dsn, f.cfg, "verify-news-citations", scopePath, receiptPath, refPath), nil, "SNAPSHOT_CORRUPT")
	t.Run("conflicting version index rolls back publication", func(t *testing.T) {
		n := evidence.News{Schema: "news/v1", Class: "fixture", Source: "tavily", Venue: f.archive.Mode.Venue(), FirstSeen: at + 10, FetchedAt: at + 10}
		var err error
		n.Raw, err = json.Marshal(map[string]any{"query": q, "results": []evidence.Article{first, newsArticle("fresh", "new version")}})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.archive.SaveNews(ctx, n); !errors.Is(err, evidence.ErrCorrupt) {
			t.Fatal("publication accepted conflicting index", err)
		}
		if _, _, err = f.archive.Read(ctx, "news", evidence.Hash(raw)); !errors.Is(err, evidence.ErrMissing) {
			t.Fatal("uncommitted artifact visible", err)
		}
	})
	if _, err := f.archive.Pool.Exec(ctx, "UPDATE evidence_versions SET content_hash=$1 WHERE evidence_id=$2", once.Items[0].Hash, refs[0].EvidenceID); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(f.archive.Dir, main+".json")); err != nil {
		t.Fatal(err)
	}
	cliJSON(t, recoveryCommand(ctx, f.dsn, f.cfg, "verify-news-citations", scopePath, receiptPath, refPath), nil, "SNAPSHOT_MISSING")
	t.Log("duplicate_articles=1 selected=2 same_URL_new_body=new_ID excerpt_runes=512 out_of_order_replay=identical fresh_cli=VERIFIED bad_index=SNAPSHOT_CORRUPT publication_rolled_back=true scope_frozen=true missing_original=SNAPSHOT_MISSING newer_edition_substitutions=0")
}

func importSyntheticRecording(t *testing.T, ctx context.Context, f researchFixture, dsn, cfg, id string) string {
	t.Helper()
	cmd := recoveryCommand(ctx, f.dsn, f.cfg, "import-news-recording", cfg, id)
	cmd.Env = append(cmd.Env, "FIN_NEWS_SOURCE_DATABASE_URL="+dsn)
	var dst store.Meta
	cliJSON(t, cmd, &dst, "")
	if dst.Venue != config.Replay.Venue() || dst.ID == id || dst.Schema != "news/v2" {
		t.Fatal(dst)
	}
	return dst.ID
}

func TestResearchEvidenceTimeGrades(t *testing.T) {
	f := researchDemo(t)
	ctx := t.Context()
	at := f.scope.AsOf
	sourceDB, dsn := recoveryDatabase(t)
	if err := store.Migrate(ctx, sourceDB); err != nil {
		t.Fatal(err)
	}
	source := store.Archive{Pool: sourceDB, Mode: config.Testnet, Dir: t.TempDir()}
	cfg := evidenceFile(t, config.Config{Mode: config.Testnet, AccountID: "test-only", Listen: "127.0.0.1:8080", SnapshotDir: source.Dir})
	const q = "original source proof"
	a, b, c := newsArticle("proof-a", "first exact version"), newsArticle("proof-b", "second exact version"), newsArticle("late", "later-only")
	// An engineering fixture must not backdate a genuine recording of identical text.
	fixture := saveSearch(t, f.archive, at-2000, q, a, b)
	earlier := saveSearch(t, source, at-1000, q, a, b)
	laterA := a
	laterA.PublishedAt = "2020-01-01"
	later := saveSearch(t, source, at+5000, q, c, b, laterA)
	proof := importSyntheticRecording(t, ctx, f, dsn, cfg, earlier)
	main := importSyntheticRecording(t, ctx, f, dsn, cfg, later)
	if proof != importSyntheticRecording(t, ctx, f, dsn, cfg, earlier) {
		t.Fatal("non-idempotent import")
	}
	var foreign int
	if err := f.archive.Pool.QueryRow(ctx, "SELECT count(*) FROM artifacts WHERE venue<>$1", f.archive.Mode.Venue()).Scan(&foreign); err != nil || foreign != 0 {
		t.Fatal(foreign, err)
	}
	live := evidenceSearch(t, boundSearch(f, q, proof, "", tools.PointInTime), 5, "")
	if live.Grade != "RECORDED_AT_TIME" || live.AvailableAt == nil || *live.AvailableAt != at-1000 || live.BasisRecordingID != earlier || len(live.Items) != 2 || live.Items[0].FirstSeen != at-1000 {
		t.Fatal(live.NewsBasis)
	}
	historical := boundSearch(f, q, main, proof, tools.Historical)
	backed := evidenceSearch(t, historical, 5, "")
	if backed.Grade != "ARCHIVE_BACKED" || backed.ArchiveID != proof || backed.BasisRecordingID != earlier || *backed.AvailableAt != at-1000 || backed.RetrievedAt != at+5000 || len(backed.Items) != 2 || !reflect.DeepEqual(live.Items, backed.Items) {
		t.Fatal("proof membership, ordering or date", backed)
	}
	verified, err := tools.VerifyNewsCitations(ctx, f.archive, f.accounts, historical.scope, []tools.NewsReceipt{backed.Receipt}, []tools.NewsCitation{{EvidenceID: backed.Items[0].ID}})
	if err != nil || len(verified) != 1 || verified[0].Grade != "ARCHIVE_BACKED" || verified[0].ArchiveID != proof || verified[0].URL != a.URL || verified[0].Limitation == "" {
		t.Fatal(verified, err)
	}
	retrospective := evidenceSearch(t, boundSearch(f, q, main, "", tools.Engineering), 5, "")
	if retrospective.Grade != "RECONSTRUCTED" || retrospective.AvailableAt != nil || len(retrospective.Items) != 2 {
		t.Fatal(retrospective.NewsBasis, retrospective.Items)
	}
	for _, x := range []struct{ name, main, prior, use, code string }{
		{"later raw in default replay", main, "", "", "SCOPE_MISMATCH"},
		{"later raw in strict use", main, "", tools.PointInTime, "SCOPE_MISMATCH"},
		{"fixture cannot be upgraded", fixture, "", tools.Historical, "EVIDENCE_USE_NOT_ALLOWED"},
		{"historical proof in point-in-time use", main, proof, tools.PointInTime, "EVIDENCE_USE_NOT_ALLOWED"},
		{"fixture offered as proof", main, fixture, tools.Historical, "EVIDENCE_ARCHIVE_MISMATCH"},
		{"future proof", proof, main, tools.Historical, "EVIDENCE_ARCHIVE_MISMATCH"},
		{"missing proof", main, strings.Repeat("e", 64), tools.Historical, "SNAPSHOT_MISSING"},
		{"unproven revision", importSyntheticRecording(t, ctx, f, dsn, cfg, saveSearch(t, source, at+3000, q, newsArticle("proof-a", "different body"), b)), proof, tools.Historical, "EVIDENCE_ARCHIVE_MISMATCH"},
	} {
		t.Run(x.name, func(t *testing.T) { evidenceSearch(t, boundSearch(f, q, x.main, x.prior, x.use), 5, x.code) })
	}
	if err = os.Chmod(filepath.Join(source.Dir, later+".json"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(source.Dir, later+".json"), []byte("damaged capture"), 0600); err != nil {
		t.Fatal(err)
	}
	rejected := recoveryCommand(ctx, f.dsn, f.cfg, "import-news-recording", cfg, later)
	rejected.Env = append(rejected.Env, "FIN_NEWS_SOURCE_DATABASE_URL="+dsn)
	cliJSON(t, rejected, nil, "SNAPSHOT_CORRUPT")
	if err = os.Remove(filepath.Join(source.Dir, earlier+".json")); err != nil {
		t.Fatal(err)
	}
	// The verified replay copy contains the exact provider bytes and its original ID.
	again := evidenceSearch(t, historical, 5, "")
	if again.Receipt != backed.Receipt {
		t.Fatal("replay unexpectedly depends on the capture deployment")
	}
	if err = os.Remove(filepath.Join(f.archive.Dir, proof+".json")); err != nil {
		t.Fatal(err)
	}
	got, err := tools.VerifyNewsCitations(ctx, f.archive, f.accounts, historical.scope, []tools.NewsReceipt{backed.Receipt}, []tools.NewsCitation{{EvidenceID: backed.Items[0].ID}})
	if !errors.Is(err, evidence.ErrMissing) || got != nil {
		t.Fatal("missing exact proof", got, err)
	}
	t.Log("synthetic_capture_databases=2 external_calls=0 all_three_time_grades=true later_only_excluded=true older_order_and_dates_retained=true forged_archive_rejected=true damaged_source_import=SNAPSHOT_CORRUPT missing_proof=SNAPSHOT_MISSING")
}

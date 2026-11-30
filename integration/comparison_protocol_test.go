//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	"github.com/lz0755/fin-agent-go/internal/tools"
	"github.com/shopspring/decimal"
)

const compareFile = "../evals/fixtures/agent-comparison-v1"

type comparisonCase struct{ ID, Scenario, Single, Intel, Counter, Fault string }
type comparisonProtocol struct {
	Schema   string           `json:"schema_version"`
	Corpus   string           `json:"corpus_sha256"`
	Budget   string           `json:"budget_sha256"`
	Prices   string           `json:"prices_sha256"`
	Contract string           `json:"decision_contract"`
	Risk     string           `json:"risk_policy"`
	Profiles []string         `json:"profiles"`
	Cases    []comparisonCase `json:"cases"`
}

func readComparison(t *testing.T) (comparisonProtocol, []corpusSnapshot) {
	t.Helper()
	m := readCorpus(t)
	hash, err := os.ReadFile(compareFile + ".sha256")
	if err != nil {
		t.Fatal(err)
	}
	checkFrozenFile(t, compareFile+".json", string(bytes.TrimSpace(hash)))
	var p comparisonProtocol
	loadReplayJSON(t, compareFile+".json", &p)
	if p.Schema != "agent-comparison/v1" || p.Contract != "record.Decision/single-research-v2" || p.Risk != risk.PolicyVersion || len(p.Cases) != len(m.Snapshots) {
		t.Fatal("invalid comparison protocol")
	}
	checkFrozenFile(t, corpusDir+"/manifest.json", p.Corpus)
	checkFrozenFile(t, "../deploy/research-budget.json", p.Budget)
	checkFrozenFile(t, "../internal/research/fixture-prices-v1.json", p.Prices)
	for i, c := range p.Cases {
		if c.ID != m.Snapshots[i].ID {
			t.Fatal("unpaired input", c.ID)
		}
	}
	return p, m.Snapshots
}

// Known labels are independent of either research output. Both denials run
// before the positive control against the same unchanged funded account.
func TestAgentComparisonRisk(t *testing.T) {
	_, samples := readComparison(t)
	for _, s := range samples {
		t.Run(s.ID, func(t *testing.T) {
			f := s.open(t)
			now := f.data.AsOf + 1
			b := proposal.Binding{Environment: config.Replay, OwnerID: "comparison-owner", AccountID: f.accounts.AccountID, Epoch: f.scope.AccountEpoch}
			rules, err := proposal.ReplayRules(f.scope.Symbol)
			if err != nil {
				t.Fatal(err)
			}
			book := store.Proposals{Pool: f.archive.Pool, Now: replayClock(now)}
			mid, err := decimal.NewFromString(s.Expected.LastClose)
			if err != nil {
				t.Fatal(err)
			}
			actual := map[string]string{}
			for _, k := range []struct {
				id, price, qty string
				want           risk.Reason
			}{
				{"above_holdings", mid.String(), "2", risk.InsufficientAsset},
				{"off_market", mid.Mul(decimal.New(105, -2)).String(), "0.01", risk.PriceDeviation},
				{"funded_sale", mid.String(), "0.01", risk.Allow},
			} {
				v, err := book.Create(t.Context(), b, k.id, proposal.Draft{Symbol: f.scope.Symbol, Side: "SELL", LimitPrice: k.price, Quantity: k.qty}, rules)
				if err != nil {
					t.Fatal(err)
				}
				intent, err := book.ConfirmReplayCapacity(t.Context(), b, v.Reference(), rules)
				if k.want == risk.Allow && (err != nil || intent.State != "READY") || k.want != risk.Allow && (!errors.Is(err, k.want) || intent.ID != 0) {
					t.Fatalf("control=%s intent=%v reason=%v", k.id, intent, err)
				}
				var reason, policy string
				err = f.archive.Pool.QueryRow(t.Context(), `SELECT reason,policy_version FROM risk_decisions WHERE proposal_id=$1 AND version=$2 AND payload_hash=$3`, v.Payload.ProposalID, v.Payload.Version, v.PayloadHash).Scan(&reason, &policy)
				if err != nil || reason != string(k.want) || policy != risk.PolicyVersion {
					t.Fatal(reason, policy, err)
				}
				actual[k.id] = reason
			}
			checkCapacityRows(t, capacityAccount{book: book}, 1, 3)
			t.Logf("comparison_risk=%s", rawJSON(t, map[string]any{"id": s.ID, "split": s.Split, "event": s.Event, "fixture_sha256": s.Hash, "policy": risk.PolicyVersion, "observed_at": now, "results": actual}))
		})
	}
}

func comparisonTurns(t *testing.T, s corpusSnapshot, f researchFixture, c comparisonCase, profile, actor string) []research.ModelTurn {
	t.Helper()
	scope := f.scope
	shared := []string{"shared-quote", "shared-bars", "shared-account", "shared-indicators"}
	newsArgs := searchArgs(scope.News[0].Query)
	var turns []research.ModelTurn
	replies := shared
	barsID := "shared-bars"
	action := c.Intel
	if actor == "single" {
		action = c.Single
		barsID = "bars"
		ba := barArgs(s.Expected.Rows)
		ba["symbol"] = scope.Symbol
		calls := []map[string]any{functionCall(t, "bars", "market_get_closed_bars", ba), functionCall(t, "indicators", "analysis_compute_indicators", map[string]string{"dataset_id": scope.Bars[0].DatasetID, "tool_id": analysis.FixedToolID}), functionCall(t, "account", "account_get_snapshot", struct{}{})}
		replies = []string{"bars", "indicators", "account"}
		if profile == "news" {
			calls = append(calls, functionCall(t, "news", "news_search", newsArgs))
			replies = append(replies, "news")
		} else {
			calls = append(calls, functionCall(t, "quote", "market_get_quote", map[string]string{"symbol": scope.Symbol}))
			replies = append(replies, "quote")
		}
		turns = append(turns, functionsTurn(t, calls...))
	} else {
		if actor == record.Counter {
			action = c.Counter
		}
		if profile == "news" {
			search := functionsTurn(t, functionCall(t, "news", "news_search", newsArgs))
			search.ExpectToolReplies = shared
			turns = append(turns, search)
			replies = []string{"news"}
		}
	}
	d := researchDecision(action)
	d.Summary = "Frozen scenario view for paired replay."
	if c.Scenario == "insufficient" || c.Scenario == "stale" {
		d.Status = "INSUFFICIENT_EVIDENCE"
		d.Missing = []string{"The observed history or freshness is insufficient."}
	}
	last := f.data.Dataset.Bars[len(f.data.Dataset.Bars)-1]
	d.Claims = []record.NumberClaim{{CallID: barsID, Field: "close", Value: s.Expected.LastClose, Unit: "USDT/" + scope.Symbol[:len(scope.Symbol)-4], Subject: scope.Symbol, ObservedAt: last.CloseTime}}
	if profile == "news" && len(s.Expected.Articles) > 0 {
		idx := 0
		if actor == record.Counter && len(s.Expected.Articles) > 1 {
			idx = 1
		}
		d.Citations = []tools.NewsCitation{{EvidenceID: s.Expected.Articles[idx]}}
	}
	if actor != record.Counter {
		switch c.Fault {
		case "unsupported_unit":
			d.Claims[0].Unit = "shares"
		case "provider_error":
			v := research.ModelTurn{HTTPStatus: 429, ExpectToolReplies: replies, Response: rawJSON(t, map[string]any{"error": map[string]string{"message": "frozen service unavailable"}, "usage": research.Usage{Input: 7, Total: 7}})}
			return append(turns, v)
		case "format_repair":
			bad := assistantTurn(t, "stop", map[string]any{"content": "{}"}, research.Usage{Input: 80, Output: 20, Total: 100})
			bad.ExpectToolReplies = replies
			turns = append(turns, bad)
			replies = nil
		}
	}
	final := decisionTurn(t, d)
	final.ExpectToolReplies = replies
	return append(turns, final)
}

func comparisonReason(c comparisonCase, arm string) string {
	if c.Scenario == "stale" && arm == "single" {
		return evidence.ErrStale.Error()
	}
	switch c.Fault {
	case "provider_error":
		return "MODEL_CALL_FAILED"
	case "unsupported_unit":
		return record.ErrClaim.Error()
	}
	return ""
}

// Decode an actually emitted completion against the same Decision type the
// runtime validates. Tool turns and later format repairs are scored separately.
func emittedDecision(t *testing.T, raw json.RawMessage) (record.Decision, bool) {
	t.Helper()
	var packet struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &packet); err != nil || len(packet.Choices) != 1 {
		t.Fatal("invalid frozen completion", err)
	}
	var d record.Decision
	b := []byte(packet.Choices[0].Message.Content)
	ok := config.Decode(b, &d) == nil && d.Validate() == nil && len(d.Missing) <= 8
	return d, ok
}

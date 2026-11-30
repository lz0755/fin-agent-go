//go:build integration

package integration

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"slices"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"

	"github.com/shopspring/decimal"
)

const compareFile = "../evals/fixtures/agent-comparison-v1"

type comparisonCase struct{ ID, Scenario, Single, Intel, Counter, Fault string }
type comparisonProtocol struct {
	Scripts  string           `json:"scripts_sha256"`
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
	if p.Schema != "agent-comparison/v1" || p.Contract != "record.Decision/single-research-v2" || p.Risk != risk.PolicyVersion || len(p.Cases) != len(m.Snapshots) || !slices.Equal(p.Profiles, []string{"market", "news"}) {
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

// Each labelled proposal has its own copy of the original account. Unexpected
// admission of one control must not change capacity for the next.
func TestAgentComparisonRisk(t *testing.T) {
	_, samples := readComparison(t)
	for _, s := range samples {
		t.Run(s.ID, func(t *testing.T) {
			f := s.open(t)
			now := f.data.AsOf + 1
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
			defer func() {
				t.Logf("comparison_risk=%s", rawJSON(t, map[string]any{"id": s.ID, "split": s.Split, "event": s.Event, "fixture_sha256": s.Hash, "policy": risk.PolicyVersion, "observed_at": now, "results": actual}))
			}()
			for _, k := range []struct {
				id, price, qty string
				want           risk.Reason
			}{
				{"above_holdings", mid.String(), "2", risk.InsufficientAsset},
				{"off_market", mid.Mul(decimal.New(105, -2)).String(), "0.01", risk.PriceDeviation},
				{"funded_sale", mid.String(), "0.01", risk.Allow},
			} {
				acc := f.accounts
				acc.AccountID += "-" + k.id
				if _, err = f.archive.Import(t.Context(), acc, f.data); err != nil {
					t.Fatal(err)
				}
				state, err := acc.Current(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				b := proposal.Binding{Environment: config.Replay, OwnerID: "comparison-owner", AccountID: acc.AccountID, Epoch: state.Epoch}
				v, err := book.Create(t.Context(), b, k.id, proposal.Draft{Symbol: f.scope.Symbol, Side: "SELL", LimitPrice: k.price, Quantity: k.qty}, rules)
				if err != nil {
					t.Fatal(err)
				}
				intent, err := book.ConfirmReplayCapacity(t.Context(), b, v.Reference(), rules)
				if k.want == risk.Allow && (err != nil || intent.State != "READY") || k.want != risk.Allow && (!errors.Is(err, k.want) || intent.ID != 0) {
					t.Errorf("control=%s intent=%v reason=%v", k.id, intent, err)
				}
				var reason, policy string
				err = f.archive.Pool.QueryRow(t.Context(), `SELECT reason,policy_version FROM risk_decisions WHERE proposal_id=$1 AND version=$2 AND payload_hash=$3`, v.Payload.ProposalID, v.Payload.Version, v.PayloadHash).Scan(&reason, &policy)
				if err != nil || policy != risk.PolicyVersion {
					t.Error(reason, policy, err)
					continue
				}
				if reason != string(k.want) {
					t.Error("unexpected recorded decision", k.id, reason)
				}
				actual[k.id] = reason
			}
			checkCapacityRows(t, capacityAccount{book: book}, 1, 3)
		})
	}
}

type comparisonScript struct {
	Raw    json.RawMessage
	Actors map[string][]research.ModelTurn
}

func loadComparisonScripts(t *testing.T, p comparisonProtocol) map[string]comparisonScript {
	t.Helper()
	const path = "../evals/fixtures/agent-comparison-scripts-v1.zip"
	checkFrozenFile(t, path, p.Scripts)
	z, err := zip.OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	scripts := map[string]comparisonScript{}
	for _, c := range p.Cases {
		for _, profile := range p.Profiles {
			for _, arm := range []string{"single", "dual"} {
				name := c.ID + "/" + profile + "/" + arm + ".json"
				raw, err := fs.ReadFile(&z.Reader, name)
				if err != nil {
					t.Fatal(err)
				}
				native, err := research.ReadModelFixture(bytes.NewReader(raw))
				if err != nil || native.Dual() != (arm == "dual") {
					t.Fatal("invalid native fixture", name, err)
				}
				var wire struct {
					Turns []research.ModelTurn            `json:"turns"`
					Roles map[string][]research.ModelTurn `json:"roles"`
				}
				if err = json.Unmarshal(raw, &wire); err != nil {
					t.Fatal(err)
				}
				if arm == "single" {
					wire.Roles = map[string][]research.ModelTurn{"single": wire.Turns}
				}
				scripts[name] = comparisonScript{raw, wire.Roles}
			}
		}
	}
	if len(z.File) != len(scripts) || len(scripts) != 96 {
		t.Fatal("unexpected script set", len(z.File), len(scripts))
	}
	return scripts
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
	d, err := research.DecodeDecision(packet.Choices[0].Message.Content)
	return d, err == nil
}

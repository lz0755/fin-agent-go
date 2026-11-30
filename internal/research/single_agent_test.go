package research

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/tools"
)

func TestSingleResearchOutputContract(t *testing.T) {
	const valid = `{"status":"COMPLETE","action":"NO_ACTION","summary":"No reason to act.","citations":[],"warnings":[],"missing":[]}`
	if _, err := decodeDecision(valid); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, from, to string }{
		{"unknown", "\"summary\"", "\"order\":{},\"summary\""},
		{"duplicate", "\"action\"", "\"action\":\"BUY\",\"action\""},
		{"missing-field", ",\"warnings\":[]", ""},
		{"null-list", "\"citations\":[]", "\"citations\":null"},
		{"unsupported", "NO_ACTION", "MARKET"},
		{"contradictory", "\"missing\":[]", "\"missing\":[\"absent\"]"},
		{"incomplete", "COMPLETE", "INSUFFICIENT_EVIDENCE"},
		{"fabricated-source", "\"citations\":[]", "\"citations\":[{\"evidence_id\":\"abc\",\"url\":\"other\"}]"},
		{"oversized-summary", "No reason to act.", strings.Repeat("a", 2049)},
		{"empty-warning", "\"warnings\":[]", "\"warnings\":[\"  \"]"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := decodeDecision(strings.Replace(valid, c.from, c.to, 1)); err != errOutput {
				t.Fatal(err)
			}
		})
	}
}
func TestSingleResearchInputs(t *testing.T) {
	p := Policy{Version: "research-budget/v1", AgentModels: 3, AgentTools: 4, RunModels: 8, RunTools: 12, RunTokens: 30000, OutputCap: 1024, DeadlineMS: 120000, DailyCost: 0, MonthlyCost: 0}
	for _, c := range []struct {
		name  string
		alter func(*Policy)
	}{
		{"agent-models", func(p *Policy) { p.AgentModels++ }}, {"agent-tools", func(p *Policy) { p.AgentTools++ }},
		{"run-models", func(p *Policy) { p.RunModels++ }}, {"run-tools", func(p *Policy) { p.RunTools++ }},
		{"run-tokens", func(p *Policy) { p.RunTokens++ }}, {"deadline", func(p *Policy) { p.DeadlineMS++ }},
		{"zero-output", func(p *Policy) { p.OutputCap = 0 }}, {"negative-cost", func(p *Policy) { p.MonthlyCost = -1 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			candidate := p
			c.alter(&candidate)
			if candidate.Validate() == nil {
				t.Fatal(candidate)
			}
		})
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	fixture := `{"schema_version":"model-replay/v1","model":"fixture-model-v1","turns":[{"http_status":200,"response":{}}]}`
	for _, c := range []struct{ name, input string }{
		{"bad-model", strings.Replace(fixture, "fixture-model-v1", "live-model", 1)},
		{"bad-status", strings.Replace(fixture, "200", "150", 1)},
		{"bad-delay", strings.Replace(fixture, "\"http_status\"", "\"delay_ms\":120001,\"http_status\"", 1)},
		{"foreign-endpoint", strings.Replace(fixture, "\"model\"", "\"endpoint\":\"foreign\",\"model\"", 1)},
		{"bad-length", strings.Repeat("x", 256<<10+1)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := ReadModelFixture(strings.NewReader(c.input)); err == nil {
				t.Fatal("accepted invalid fixture")
			}
		})
	}
	first, err := ReadModelFixture(strings.NewReader(fixture))
	if err != nil {
		t.Fatal(err)
	}
	second, err := ReadModelFixture(strings.NewReader(fixture + "\n"))
	if err != nil || second.hash == first.hash {
		t.Fatal("fixture binding", err)
	}
	spec, err := newSpec(tools.Scope{}, p, first.hash)
	if err != nil || !spec.Prices.Synthetic || spec.Prices.Model != spec.Model || spec.Prices.Input != 1000 || spec.Prices.Output != 3000 || !json.Valid(fixtureRates) {
		t.Fatal(spec.Prices, err)
	}
}

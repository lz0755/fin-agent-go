package research

import (
	_ "embed"

	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/tools"
)

const (
	singleModel    = "fixture-model-v1"
	singleProvider = "eino-openai-replay"
	singleFormat   = "json_object"
	singleWorkflow = "single-agent/v1"
	promptVersion  = "single-research/v1"
	singleActor    = "single"
)

func readBounded(r io.Reader, limit int64, out any) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit || !jsontext.Value(b).IsValid() || jsonv2.Unmarshal(b, out, jsonv2.RejectUnknownMembers(true)) != nil {
		return nil, errors.New("INVALID_RESEARCH_INPUT")
	}
	return b, nil
}
func ReadPolicy(r io.Reader) (Policy, error) {
	var p Policy
	if _, err := readBounded(r, 4096, &p); err != nil {
		return p, err
	}
	return p, p.Validate()
}

//go:embed fixture-prices-v1.json
var fixtureRates []byte

func newSpec(scope tools.Scope, p Policy, fixtureHash string) (Spec, error) {
	var prices Prices
	if err := config.Decode(fixtureRates, &prices); err != nil {
		return Spec{}, err
	}
	return Spec{Layer: "A", Provider: singleProvider, Model: singleModel, ResponseFormat: singleFormat, Workflow: singleWorkflow, Prompt: promptVersion,
		PromptHash:  evidence.Hash([]byte(singlePrompt)),
		FixtureHash: fixtureHash, Scope: scope, Policy: p, Prices: prices}, p.Validate()
}

type Usage struct {
	Input  int64 `json:"prompt_tokens"`
	Output int64 `json:"completion_tokens"`
	Total  int64 `json:"total_tokens"`
}

func (u *Usage) valid() bool {
	return u != nil && u.Input > 0 && u.Input <= 2147483647 && u.Output >= 0 && u.Output <= 2147483647 && u.Total == u.Input+u.Output
}

type (
	Policy     = record.Policy
	Prices     = record.Prices
	Spec       = record.Spec
	Decision   = record.Decision
	Outcome    = record.Outcome
	CallRecord = record.CallRecord
	Totals     = record.Totals
	Run        = record.Run
)

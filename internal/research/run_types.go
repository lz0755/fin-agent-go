package research

import (
	_ "embed"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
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

type Policy struct {
	Version     string `json:"schema_version"`
	AgentModels int    `json:"agent_model_calls"`
	AgentTools  int    `json:"agent_tool_calls"`
	RunModels   int    `json:"run_model_calls"`
	RunTools    int    `json:"run_tool_calls"`
	RunTokens   int64  `json:"run_tokens"`
	OutputCap   int64  `json:"max_output_tokens"`
	DeadlineMS  int    `json:"deadline_ms"`
	DailyCost   int64  `json:"daily_cost_limit_nusd"`
	MonthlyCost int64  `json:"monthly_cost_limit_nusd"`
}

func (p Policy) validate() error {
	if p.Version != "research-budget/v1" || p.AgentModels < 0 || p.AgentModels > 3 || p.AgentTools < 0 || p.AgentTools > 4 ||
		p.RunModels < 0 || p.RunModels > 8 || p.RunTools < 0 || p.RunTools > 12 || p.RunTokens < 0 || p.RunTokens > 30000 ||
		p.OutputCap < 1 || p.OutputCap > 30000 || p.DeadlineMS < 1 || p.DeadlineMS > 120000 || p.DailyCost < 0 || p.MonthlyCost < 0 {
		return errors.New("INVALID_RESEARCH_BUDGET")
	}
	return nil
}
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
	return p, p.validate()
}

type Prices struct {
	Version       string `json:"version"`
	EffectiveDate string `json:"effective_date"`
	Model         string `json:"model"`
	Currency      string `json:"currency"`
	Synthetic     bool   `json:"synthetic"`
	Input         int64  `json:"input_nusd_per_token"`
	Output        int64  `json:"output_nusd_per_token"`
	LocalTool     int64  `json:"local_tool_nusd"`
}

//go:embed fixture-prices-v1.json
var fixtureRates []byte

type Spec struct {
	Layer          string      `json:"layer"`
	Provider       string      `json:"provider"`
	Model          string      `json:"model"`
	ResponseFormat string      `json:"response_format"`
	Workflow       string      `json:"workflow_version"`
	Prompt         string      `json:"prompt_version"`
	PromptHash     string      `json:"system_prompt_sha256"`
	FixtureHash    string      `json:"model_fixture_sha256"`
	Scope          tools.Scope `json:"bindings"`
	Policy         Policy      `json:"budget"`
	Prices         Prices      `json:"prices"`
}

func newSpec(scope tools.Scope, p Policy, fixtureHash string) (Spec, error) {
	var prices Prices
	if err := config.Decode(fixtureRates, &prices); err != nil {
		return Spec{}, err
	}
	return Spec{Layer: "A", Provider: singleProvider, Model: singleModel, ResponseFormat: singleFormat, Workflow: singleWorkflow, Prompt: promptVersion,
		PromptHash:  evidence.Hash([]byte(singlePrompt)),
		FixtureHash: fixtureHash, Scope: scope, Policy: p, Prices: prices}, p.validate()
}

type Usage struct {
	Input  int64 `json:"prompt_tokens"`
	Output int64 `json:"completion_tokens"`
	Total  int64 `json:"total_tokens"`
}

func (u *Usage) valid() bool {
	return u != nil && u.Input > 0 && u.Input <= 2147483647 && u.Output >= 0 && u.Output <= 2147483647 && u.Total == u.Input+u.Output
}

type Decision struct {
	Status    string               `json:"status"`
	Action    string               `json:"action"`
	Summary   string               `json:"summary"`
	Citations []tools.NewsCitation `json:"citations"`
	Warnings  []string             `json:"warnings"`
	Missing   []string             `json:"missing"`
}
type Outcome struct {
	Decision
	EvidenceIDs []string `json:"evidence_ids"`
}
type CallRecord struct {
	ID            int64           `json:"id"`
	Actor         string          `json:"actor"`
	Kind          string          `json:"kind"`
	Name          string          `json:"name"`
	Status        string          `json:"status"`
	Reason        string          `json:"reason,omitempty"`
	Started       time.Time       `json:"started_at"`
	Finished      *time.Time      `json:"finished_at,omitempty"`
	Day           string          `json:"budget_day_utc"`
	EstimateInput int64           `json:"estimated_input_tokens"`
	OutputCap     int64           `json:"reserved_output_tokens"`
	ActualInput   *int64          `json:"actual_input_tokens"`
	ActualOutput  *int64          `json:"actual_output_tokens"`
	ReservedCost  int64           `json:"reserved_cost_nusd"`
	AccountedCost int64           `json:"accounted_cost_nusd"`
	UsageBasis    string          `json:"usage_basis"`
	Detail        json.RawMessage `json:"detail,omitempty"`
}
type Totals struct {
	Models     int   `json:"model_calls"`
	Tools      int   `json:"tool_calls"`
	Tokens     int64 `json:"accounted_tokens"`
	Cost       int64 `json:"accounted_cost_nusd"`
	Unreported int   `json:"model_calls_without_usage"`
}
type Run struct {
	ID              string       `json:"run_id"`
	Account         string       `json:"account_id"`
	BindingHash     string       `json:"binding_sha256"`
	Spec            Spec         `json:"spec"`
	Status          string       `json:"status"`
	Reason          string       `json:"reason,omitempty"`
	Started         time.Time    `json:"started_at"`
	Deadline        time.Time    `json:"deadline_at"`
	Finished        *time.Time   `json:"finished_at,omitempty"`
	CancelRequested bool         `json:"cancel_requested"`
	Result          *Outcome     `json:"result"`
	Calls           []CallRecord `json:"calls"`
	Totals          Totals       `json:"totals"`
}

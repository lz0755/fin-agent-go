// Package record reads durable research state without loading a model runtime.
package record

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/tools"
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

func (p Policy) Validate() error {
	if p.Version != "research-budget/v1" || p.AgentModels < 0 || p.AgentModels > 3 || p.AgentTools < 0 || p.AgentTools > 4 ||
		p.RunModels < 0 || p.RunModels > 8 || p.RunTools < 0 || p.RunTools > 12 || p.RunTokens < 0 || p.RunTokens > 30000 ||
		p.OutputCap < 1 || p.OutputCap > 30000 || p.DeadlineMS < 1 || p.DeadlineMS > 120000 || p.DailyCost < 0 || p.MonthlyCost < 0 {
		return errors.New("INVALID_RESEARCH_BUDGET")
	}
	return nil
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

type Spec struct {
	Layer          string            `json:"layer"`
	Provider       string            `json:"provider"`
	Model          string            `json:"model"`
	ResponseFormat string            `json:"response_format"`
	Workflow       string            `json:"workflow_version"`
	Prompt         string            `json:"prompt_version"`
	PromptHash     string            `json:"system_prompt_sha256"`
	FixtureHash    string            `json:"model_fixture_sha256"`
	Scope          tools.Scope       `json:"bindings"`
	Policy         Policy            `json:"budget"`
	Prices         Prices            `json:"prices"`
	RolePrompts    map[string]string `json:"role_prompt_sha256,omitempty"`
}

// NumberClaim identifies a value in one tool response and the full context
// in which the model observed it. The source locator is resolved by the server.
type NumberClaim = tools.Measurement

type Decision struct {
	Claims    []NumberClaim        `json:"numeric_claims,omitempty"`
	Status    string               `json:"status"`
	Action    string               `json:"action"`
	Summary   string               `json:"summary"`
	Citations []tools.NewsCitation `json:"citations"`
	Warnings  []string             `json:"warnings"`
	Missing   []string             `json:"missing"`
}

var ErrInvalidDecision = errors.New("INVALID_AGENT_OUTPUT")

// Validate checks the model decision and the server-annotated missing evidence.
// The model decoder further limits missing items before the server adds any.
func (d Decision) Validate() error {
	if strings.TrimSpace(d.Summary) == "" || len(d.Summary) > 2048 || d.Citations == nil || len(d.Citations) > 16 ||
		len(d.Claims) > 16 || d.Warnings == nil || len(d.Warnings) > 8 || d.Missing == nil || len(d.Missing) > 20 ||
		!slices.Contains([]string{"COMPLETE", "INSUFFICIENT_EVIDENCE"}, d.Status) || !slices.Contains([]string{"NO_ACTION", "BUY", "SELL"}, d.Action) ||
		d.Status == "COMPLETE" && len(d.Missing) > 0 || d.Status == "INSUFFICIENT_EVIDENCE" && (d.Action != "NO_ACTION" || len(d.Missing) == 0) {
		return ErrInvalidDecision
	}
	for _, list := range [][]string{d.Warnings, d.Missing} {
		for _, v := range list {
			if strings.TrimSpace(v) == "" || len(v) > 256 {
				return ErrInvalidDecision
			}
		}
	}
	return nil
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
	Branches        []Branch     `json:"branches,omitempty"`
	RecordIssue     string       `json:"record_issue,omitempty"`
	EventCursor     int64        `json:"event_cursor"`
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

//go:build integration

package integration

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/tools"
	"github.com/shopspring/decimal"
)

type nodeScore struct {
	First          bool            `json:"first_schema_ok"`
	Repair         bool            `json:"repaired_schema_ok"`
	StructAttempts int             `json:"decision_attempts"`
	Claims         int             `json:"numeric_claims"`
	Supported      int             `json:"supported_numeric_claims"`
	References     int             `json:"references"`
	Verified       int             `json:"verified_references"`
	Calls          []modelEvidence `json:"model_calls"`
}

type modelEvidence struct {
	Status   string `json:"status"`
	Finish   string `json:"finish_reason"`
	Repair   bool   `json:"format_repair"`
	Request  string `json:"request_sha256"`
	Response string `json:"response_sha256"`
}

type armResult struct {
	AcceptedAt     time.Time `json:"accepted_at"`
	FinishedAt     time.Time `json:"finished_at"`
	ComputeJob     string    `json:"indicator_job_id"`
	ComputeAttempt string    `json:"indicator_run_id"`

	ID           string               `json:"id"`
	Event        string               `json:"event"`
	Split        string               `json:"split"`
	Profile      string               `json:"profile"`
	Arm          string               `json:"arm"`
	Run          string               `json:"run_id"`
	Order        int                  `json:"order"`
	Input        string               `json:"input_sha256"`
	Scope        string               `json:"scope_sha256"`
	Model        string               `json:"model"`
	Provider     string               `json:"provider"`
	Contract     string               `json:"decision_contract"`
	Format       string               `json:"response_format"`
	Policy       record.Policy        `json:"budget"`
	Rates        record.Prices        `json:"rates"`
	Risk         string               `json:"risk_policy"`
	Prompt       string               `json:"prompt_sha256"`
	RolePrompts  map[string]string    `json:"role_prompt_sha256,omitempty"`
	Script       string               `json:"model_fixture_sha256"`
	Binding      string               `json:"binding_sha256"`
	NativeSchema string               `json:"native_report"`
	Status       string               `json:"status"`
	Report       string               `json:"report_status"`
	Action       string               `json:"action,omitempty"`
	Reason       string               `json:"reason,omitempty"`
	Gate         string               `json:"precheck_reason,omitempty"`
	Elapsed      int64                `json:"run_ms"`
	Wall         int64                `json:"through_report_ms"`
	InputTokens  int64                `json:"input_tokens"`
	OutputTokens int64                `json:"output_tokens"`
	Totals       record.Totals        `json:"totals"`
	Nodes        map[string]nodeScore `json:"nodes"`
	Facts        map[string]string    `json:"observation_sha256"`
	Calls        map[string]int       `json:"tool_calls_by_name"`
}

// Use verified receipts for this actor, including any common material. Score
// claims emitted in rejected candidates too, before any report-level filtering.
func scoreDecision(d record.Decision, obs []tools.VerifiedObservation, v *nodeScore) {
	for _, c := range d.Claims {
		v.Claims++
		check := func(o tools.VerifiedObservation) bool {
			if o.CallID != c.CallID {
				return false
			}
			return slices.ContainsFunc(o.Facts, func(f tools.Measurement) bool {
				a, err := decimal.NewFromString(c.Value)
				b, e := decimal.NewFromString(f.Value)
				return err == nil && e == nil && a.Equal(b) && c.Field == f.Field && c.Unit == f.Unit && c.Subject == f.Subject && c.ObservedAt == f.ObservedAt
			})
		}
		if slices.ContainsFunc(obs, check) {
			v.Supported++
		}
	}
	for _, ref := range d.Citations {
		v.References++
		if slices.ContainsFunc(obs, func(o tools.VerifiedObservation) bool {
			return o.News != nil && (ref.ReceiptID == "" || ref.ReceiptID == o.News.Receipt.ID) && slices.ContainsFunc(o.News.Items, func(i tools.NewsItem) bool { return i.ID == ref.EvidenceID })
		}) {
			v.Verified++
		}
	}
}

func scoreNode(t *testing.T, r research.Run, actor string, turns []research.ModelTurn, obs []tools.VerifiedObservation) nodeScore {
	t.Helper()
	byHash := map[string]json.RawMessage{}
	for _, v := range turns {
		byHash[evidence.Hash(v.Response)] = v.Response
	}
	score := nodeScore{Calls: []modelEvidence{}}
	for _, c := range r.Calls {
		if c.Actor != actor || c.Kind != "model" {
			continue
		}
		var meter modelEvidence
		if err := json.Unmarshal(c.Detail, &meter); err != nil || !evidence.DigestPattern.MatchString(meter.Request) {
			t.Fatal("model receipt", c.ID, err)
		}
		raw, ok := byHash[meter.Response]
		if !ok {
			t.Fatal("emitted response missing from frozen script", c.ID, meter)
		}
		meter.Status = c.Status
		score.Calls = append(score.Calls, meter)
		if meter.Finish != "stop" || c.Status != "OK" {
			continue
		}
		d, valid := emittedDecision(t, raw)
		score.StructAttempts++
		if meter.Repair {
			score.Repair = valid
		} else if score.StructAttempts == 1 {
			score.First = valid
		}
		if valid {
			scoreDecision(d, obs, &score)
		}
	}
	return score
}

// Ignore conversation-local call IDs and compute attempt IDs. Retain source
// identity, every verified measurement, quality, warnings and news body IDs.
func observationDigest(t *testing.T, o tools.VerifiedObservation) string {
	t.Helper()
	facts := slices.Clone(o.Facts)
	for i := range facts {
		facts[i].CallID = ""
	}
	var articles []string
	if o.News != nil {
		if o.News.Grade != "RECONSTRUCTED" || o.News.AvailableAt != nil {
			t.Fatal("unexpected historical evidence", o.News.NewsBasis)
		}
		for _, n := range o.News.Items {
			articles = append(articles, n.ID)
		}
	}
	return evidence.Hash(rawJSON(t, struct {
		Source, Quality    string
		Facts              []tools.Measurement
		Warnings, Articles []string
	}{o.SourceID, o.Quality, facts, o.Warnings, articles}))
}

func recordObservations(t *testing.T, a *armResult, obs []tools.VerifiedObservation) {
	t.Helper()
	for _, o := range obs {
		hash := observationDigest(t, o)
		if prior, ok := a.Facts[o.Tool]; ok && prior != hash {
			t.Fatal("different evidence for same tool", o.Tool)
		}
		a.Facts[o.Tool] = hash
	}
}

package research

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
)

type ModelTurn struct {
	HTTPStatus        int             `json:"http_status"`
	DelayMS           int             `json:"delay_ms,omitempty"`
	ExpectToolReplies []string        `json:"expect_tool_replies,omitempty"`
	ExpectToolText    string          `json:"expect_tool_text,omitempty"`
	Response          json.RawMessage `json:"response"`
}
type ModelFixture struct {
	turns   []ModelTurn
	roles   map[string][]ModelTurn
	hash    string
	version string
}

func ReadModelFixture(r io.Reader) (ModelFixture, error) {
	var wire struct {
		Version string                 `json:"schema_version"`
		Model   string                 `json:"model"`
		Turns   []ModelTurn            `json:"turns"`
		Roles   map[string][]ModelTurn `json:"roles,omitempty"`
	}
	b, err := readBounded(r, 256<<10, &wire)
	if err != nil {
		return ModelFixture{}, err
	}
	invalid := errors.New("INVALID_MODEL_FIXTURE")
	if wire.Model != singleModel {
		return ModelFixture{}, invalid
	}
	batches := [][]ModelTurn{wire.Turns}
	switch wire.Version {
	case "model-replay/v1", "model-replay/v2":
		if wire.Roles != nil {
			return ModelFixture{}, invalid
		}
	case dualFixtureVersion:
		if len(wire.Roles) != 2 || wire.Turns != nil {
			return ModelFixture{}, invalid
		}
		batches = [][]ModelTurn{wire.Roles[record.Intel], wire.Roles[record.Counter]}
	default:
		return ModelFixture{}, invalid
	}
	for _, turns := range batches {
		if len(turns) < 1 || len(turns) > 8 {
			return ModelFixture{}, invalid
		}
		for _, t := range turns {
			if t.HTTPStatus < 200 || t.HTTPStatus > 599 || t.DelayMS < 0 || t.DelayMS > 120000 || len(t.Response) == 0 || len(t.Response) > 40<<10 || len(t.ExpectToolReplies) > 12 || len(t.ExpectToolText) > 256 || t.ExpectToolText != "" && len(t.ExpectToolReplies) == 0 {
				return ModelFixture{}, errors.New("INVALID_MODEL_FIXTURE")
			}
		}
	}
	return ModelFixture{turns: wire.Turns, roles: wire.Roles, hash: evidence.Hash(b), version: wire.Version}, nil
}

// The offline model uses the pinned Eino adapter. This transport consumes fixed
// completion responses directly. It has no network transport or external fallback.
type replayTransport struct {
	turns []ModelTurn
	next  int
	mu    sync.Mutex
}
type meterKey struct{}
type modelMeter struct {
	HTTPStatus   int    `json:"http_status,omitempty"`
	RequestHash  string `json:"request_sha256,omitempty"`
	RequestBytes int    `json:"request_bytes,omitempty"`
	ResponseHash string `json:"response_sha256,omitempty"`
	Model        string `json:"response_model,omitempty"`
	Finish       string `json:"finish_reason,omitempty"`
	Repair       bool   `json:"format_repair"`
	Usage        *Usage `json:"-"`
}

func (f *replayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != "POST" || req.URL.String() != "https://research-fixture.invalid/v1/chat/completions" {
		return nil, errors.New("INVALID_FIXTURE_REQUEST")
	}
	data, err := io.ReadAll(io.LimitReader(req.Body, (512<<10)+1))
	req.Body.Close()
	if err != nil || len(data) > 512<<10 {
		return nil, errors.New("INVALID_FIXTURE_REQUEST")
	}
	var input struct {
		Model  string `json:"model"`
		Max    int    `json:"max_completion_tokens"`
		Format struct {
			Type string `json:"type"`
		} `json:"response_format"`
		Messages []struct {
			Role    string
			Content json.RawMessage
			CallID  string `json:"tool_call_id"`
		} `json:"messages"`
	}
	if json.Unmarshal(data, &input) != nil || input.Model != singleModel || input.Format.Type != singleFormat || input.Max < 1 || input.Max > 30000 {
		return nil, errors.New("INVALID_FIXTURE_REQUEST")
	}
	f.mu.Lock()
	if f.next >= len(f.turns) {
		f.mu.Unlock()
		return nil, errors.New("MODEL_FIXTURE_EXHAUSTED")
	}
	turn := f.turns[f.next]
	f.next++
	f.mu.Unlock()
	meter, ok := req.Context().Value(meterKey{}).(*modelMeter)
	if !ok || meter == nil {
		return nil, errors.New("INVALID_FIXTURE_REQUEST")
	}
	meter.RequestHash, meter.RequestBytes = evidence.Hash(data), len(data)
	if turn.ExpectToolReplies != nil {
		var ids []string
		seenText := turn.ExpectToolText == ""
		for i := len(input.Messages) - 1; i >= 0 && input.Messages[i].Role == "tool"; i-- {
			var content string
			if json.Unmarshal(input.Messages[i].Content, &content) != nil || !json.Valid([]byte(content)) {
				return nil, errors.New("INVALID_FIXTURE_TOOL_MESSAGE")
			}
			if strings.Contains(content, turn.ExpectToolText) {
				seenText = true
			}
			ids = append(ids, input.Messages[i].CallID)
		}
		slices.Reverse(ids)
		if !seenText || !slices.Equal(ids, turn.ExpectToolReplies) {
			return nil, errors.New("FIXTURE_TOOL_REPLY_MISMATCH")
		}
	}
	if turn.ExpectToolText != "" {
		for _, message := range input.Messages {
			if message.Role != "tool" && strings.Contains(string(message.Content), turn.ExpectToolText) {
				return nil, errors.New("FIXTURE_TOOL_ROLE_MISMATCH")
			}
		}
	}
	if turn.DelayMS > 0 {
		timer := time.NewTimer(time.Duration(turn.DelayMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-timer.C:
		}
	}
	meter.HTTPStatus = turn.HTTPStatus
	meter.ResponseHash = evidence.Hash(turn.Response)
	// The compatibility adapter represents an omitted usage object by zeroes
	// and discards error bodies. Retain the provider's actual field presence.
	var envelope struct {
		Model json.RawMessage `json:"model"`
		Usage json.RawMessage `json:"usage"`
	}
	if json.Unmarshal(turn.Response, &envelope) == nil {
		_ = json.Unmarshal(envelope.Model, &meter.Model)
		var u struct {
			Input  *int64 `json:"prompt_tokens"`
			Output *int64 `json:"completion_tokens"`
			Total  *int64 `json:"total_tokens"`
		}
		if json.Unmarshal(envelope.Usage, &u) == nil && u.Input != nil && u.Output != nil && u.Total != nil {
			usage := &Usage{*u.Input, *u.Output, *u.Total}
			if usage.valid() {
				meter.Usage = usage
			}
		}
	}
	return &http.Response{StatusCode: turn.HTTPStatus, Status: http.StatusText(turn.HTTPStatus), Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(turn.Response)), Request: req}, nil
}
func fixtureChat(ctx context.Context, f ModelFixture, p Policy, definitions []*schema.ToolInfo) (model.ToolCallingChatModel, error) {
	transport := &replayTransport{turns: f.turns}
	m, err := openai.NewChatModel(ctx, &openai.ChatModelConfig{Model: singleModel, BaseURL: "https://research-fixture.invalid/v1", APIKey: "offline-fixture",
		HTTPClient:          &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		MaxCompletionTokens: new(int(p.OutputCap)), ResponseFormat: &openai.ChatCompletionResponseFormat{Type: singleFormat}})
	if err != nil {
		return nil, err
	}
	return m.WithTools(definitions)
}

package research

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/schema"
	"github.com/lz0755/fin-agent-go/internal/config"
)

// Verify wire formats through the real adapter. The HTTP peer is a loopback fixture.
func TestModelAdapterToolRoundTrip(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string
			Tools    []struct{ Function struct{ Name string } }
			Messages []struct {
				Role, Content string
				ToolCallID    string `json:"tool_call_id"`
			}
			Format struct{ Type string } `json:"response_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "request", 400)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || req.Model != "fixture-model-v1" || len(req.Tools) != 1 || req.Tools[0].Function.Name != QuoteTool || req.Format.Type != "json_object" {
			t.Error("unexpected adapter contract")
			http.Error(w, "contract", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		var msg any
		finish := "stop"
		switch calls.Add(1) {
		case 1:
			msg = map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{"id": "read-1", "type": "function", "function": map[string]any{"name": QuoteTool, "arguments": `{"symbol":"BTCUSDT"}`}}}}
			finish = "tool_calls"
		case 2:
			last := req.Messages[len(req.Messages)-1]
			if last.Role != "tool" || last.ToolCallID != "read-1" || last.Content != "fixture-quote-1" {
				t.Error("wrong tool reply")
			}
			msg = map[string]any{"role": "assistant", "content": `{"action":"NO_ACTION","evidence":"fixture-quote-1"}`}
		default:
			t.Error("unexpected retry")
			http.Error(w, "extra", 500)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"id": "fixture", "model": req.Model, "choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finish}}, "usage": map[string]int{"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}})
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base, err := openai.NewChatModel(ctx, &openai.ChatModelConfig{BaseURL: server.URL + "/v1", APIKey: "fixture", Model: "fixture-model-v1", HTTPClient: server.Client(), ResponseFormat: &openai.ChatCompletionResponseFormat{Type: openai.ChatCompletionResponseFormatTypeJSONObject}})
	if err != nil {
		t.Fatal(err)
	}
	model, err := base.WithTools([]*schema.ToolInfo{{Name: QuoteTool, Desc: "Read frozen quote", ParamsOneOf: schema.NewParamsOneOfByParams(map[string]*schema.ParameterInfo{"symbol": {Type: schema.String, Required: true}})}})
	if err != nil {
		t.Fatal(err)
	}
	history := []*schema.Message{schema.UserMessage("Read the frozen quote and return JSON.")}
	out, err := model.Generate(ctx, history)
	if err != nil || len(out.ToolCalls) != 1 {
		t.Fatalf("tool call: %v", err)
	}
	call := out.ToolCalls[0]
	var args QuoteArgs
	if call.Function.Name != QuoteTool || config.Decode([]byte(call.Function.Arguments), &args) != nil {
		t.Fatal("invalid tool request")
	}
	cs, closeSession, err := ProbeSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closeSession()
	id, err := readProbe(ctx, cs, args)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := model.Generate(ctx, append(history, out, schema.ToolMessage(id, call.ID)))
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Action   string `json:"action"`
		Evidence string `json:"evidence"`
	}
	if config.Decode([]byte(reply.Content), &report) != nil || report.Action != "NO_ACTION" || report.Evidence != id || calls.Load() != 2 || reply.ResponseMeta.Usage.TotalTokens != 15 {
		t.Fatal("invalid structured response or usage")
	}
}

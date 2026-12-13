package api

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/store"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func TestLocalDecisionTrace(t *testing.T) {
	var log bytes.Buffer
	s := Server{Logger: slog.New(slog.NewJSONHandler(&log, nil))}
	tr := s.tracer()
	req := httptest.NewRequest("POST", "http://localhost/api/proposals/secret-path/approve?secret-query", strings.NewReader("secret-body"))
	req.Header.Set("Authorization", "secret-auth")
	req.Header.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	w := httptest.NewRecorder()
	r, finish := beginRequest(tr, w, req, "POST /api/proposals/{id}/approve")
	_, span := tr.Start(r.Context(), "operator.write", trace.WithAttributes(attribute.String("untrusted", "secret-extra")))
	recordDecision(span, store.ConsoleReceipt{Key: "secret-key", ProposalID: "p1", Version: 2, State: "APPROVED", Intent: &store.Intent{ID: 3, ClientOrderID: "order1"}}, nil)
	span.End()
	finish()
	raw := log.String()
	id := w.Header().Get("X-Trace-ID")
	if len(id) != 32 || strings.Contains(raw, "secret") || strings.Contains(raw, "11111111111111111111111111111111") {
		t.Fatal(raw)
	}
	var write, request map[string]any
	d := json.NewDecoder(&log)
	if d.Decode(&write) != nil || d.Decode(&request) != nil ||
		request["trace_id"] != id || write["trace_id"] != id || write["parent_span_id"] != request["span_id"] ||
		request["request_id"] != w.Header().Get("X-Request-ID") || write["intent_id"] != float64(3) ||
		write["client_order_id"] != "order1" || write["proposal_id"] != "p1" {
		t.Fatal(raw)
	}
}

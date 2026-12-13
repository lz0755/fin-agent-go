package api

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net/http"

	"github.com/lz0755/fin-agent-go/internal/store"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// A local synchronous exporter has no network dependency. Only emit allowlisted
// fields. Raw URLs, auth, bodies, query parameters and exception text stay out.
type localSpans struct{ log *slog.Logger }

func (e localSpans) Shutdown(context.Context) error { return nil }

func (e localSpans) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	for _, span := range spans {
		fields := []slog.Attr{
			slog.String("trace_id", span.SpanContext().TraceID().String()),
			slog.String("span_id", span.SpanContext().SpanID().String()),
			slog.Int64("elapsed_ms", span.EndTime().Sub(span.StartTime()).Milliseconds()),
			slog.String("status", span.Status().Code.String()),
		}
		if parent := span.Parent(); parent.IsValid() {
			fields = append(fields, slog.String("parent_span_id", parent.SpanID().String()))
		}
		for _, a := range span.Attributes() {
			switch a.Key {
			case "request_id", "route", "action", "proposal_id", "proposal_version", "intent_id", "client_order_id", "cancel_request_id", "state", "error_class":
				fields = append(fields, slog.Any(string(a.Key), a.Value.AsInterface()))
			}
		}
		e.log.LogAttrs(ctx, slog.LevelInfo, span.Name(), fields...)
	}
	return nil
}

func (s Server) tracer() trace.Tracer {
	var opts []sdktrace.TracerProviderOption
	if s.Logger != nil {
		opts = append(opts, sdktrace.WithSyncer(localSpans{s.Logger}))
	}
	return sdktrace.NewTracerProvider(opts...).Tracer("fin-agent/operator")
}

func beginRequest(t trace.Tracer, w http.ResponseWriter, r *http.Request, pattern string) (*http.Request, func()) {
	id := rand.Text()
	ctx, span := t.Start(r.Context(), "request", trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("request_id", id), attribute.String("route", pattern)))
	w.Header().Set("X-Request-ID", id)
	w.Header().Set("X-Trace-ID", span.SpanContext().TraceID().String())
	return r.WithContext(ctx), func() { span.End() }
}

func recordDecision(span trace.Span, v store.ConsoleReceipt, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "")
		span.SetAttributes(attribute.String("error_class", "WRITE_FAILED"))
		return
	}
	if v.Issue != "" {
		span.SetStatus(codes.Error, "")
		span.SetAttributes(attribute.String("error_class", v.Issue))
	} else {
		span.SetStatus(codes.Ok, "")
		span.SetAttributes(attribute.String("state", v.State))
	}
	if v.ProposalID != "" {
		span.SetAttributes(attribute.String("proposal_id", v.ProposalID), attribute.Int64("proposal_version", v.Version))
	}
	if v.Intent != nil {
		span.SetAttributes(attribute.Int64("intent_id", v.Intent.ID), attribute.String("client_order_id", v.Intent.ClientOrderID))
	}
	if v.Cancel != nil {
		span.SetAttributes(attribute.Int64("intent_id", v.Cancel.IntentID), attribute.Int64("cancel_request_id", v.Cancel.ID))
	}
}

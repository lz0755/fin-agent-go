package compute

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

// ServeHTTP is registered only on the executor's private Unix socket.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	fail := func(status int, code string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
	}
	if r.URL.Path != "/v1/jobs" {
		fail(http.StatusNotFound, "NOT_FOUND")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		fail(http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || r.URL.RawQuery != "" {
		fail(http.StatusBadRequest, ErrRequest.Error())
		return
	}
	req, err := DecodeRequest(r.Body)
	if err == nil {
		var result Result
		result, err = s.Run(r.Context(), req)
		if err == nil {
			_ = json.NewEncoder(w).Encode(result)
			return
		}
	}
	// Never relay database errors, daemon addresses, host paths, or child stderr.
	for _, e := range []struct {
		code   error
		status int
	}{
		{ErrCleanup, 503}, {ErrDuplicate, 409}, {ErrQueue, 429}, {ErrDeadline, 408}, {context.Canceled, 408},
		{ErrRequest, 400}, {evidence.ErrMissing, 404}, {evidence.ErrCorrupt, 422}, {evidence.ErrScope, 422},
		{evidence.ErrInvalid, 422}, {ErrLimits, 503}, {ErrOutputLimit, 422}, {ErrStream, 422},
		{analysis.ErrIndicatorResult, 422}, {ErrExit, 422},
	} {
		if errors.Is(err, e.code) {
			fail(e.status, e.code.Error())
			return
		}
	}
	fail(http.StatusServiceUnavailable, "COMPUTE_UNAVAILABLE")
}

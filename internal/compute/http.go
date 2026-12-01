package compute

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/analysis"
	"github.com/lz0755/fin-agent-go/internal/config"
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
	if r.URL.RawQuery != "" {
		fail(400, ErrRequest.Error())
		return
	}
	if r.URL.Path != "/v1/jobs" {
		access, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		path := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		var data any
		var err error
		switch {
		case r.URL.Path == "/v1/quarantine" && r.Method == http.MethodGet:
			data, err = s.quarantine(access)
		case len(path) >= 3 && path[0] == "v1" && path[1] == "jobs" && config.ValidIdentifier(path[2]):
			job := path[2]
			switch {
			case len(path) == 3 && r.Method == http.MethodGet:
				data, err = s.status(access, job, "")
			case len(path) == 5 && path[3] == "attempts" && runPattern.MatchString(path[4]) && r.Method == http.MethodGet:
				data, err = s.status(access, job, path[4])
			case len(path) == 6 && path[3] == "attempts" && runPattern.MatchString(path[4]) && path[5] == "cancel" && r.Method == http.MethodPost:
				data, err = s.cancelJob(access, job, path[4])
			default:
				fail(404, "NOT_FOUND")
				return
			}
		default:
			fail(404, "NOT_FOUND")
			return
		}
		if err != nil {
			fail(jobError(err))
			return
		}
		_ = json.NewEncoder(w).Encode(data)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		fail(http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		fail(http.StatusBadRequest, ErrRequest.Error())
		return
	}
	req, err := DecodeRequest(r.Body)
	if err == nil {
		var result Result
		var run string
		result, run, err = s.submit(r.Context(), req)
		if run != "" {
			w.Header().Set("X-Compute-Run-ID", run)
		}
		if err == nil {
			_ = json.NewEncoder(w).Encode(result)
			return
		}
	}
	fail(jobError(err))
}

func jobError(err error) (int, string) {
	// Never relay database errors, daemon addresses, host paths, or child stderr.
	for _, e := range []struct {
		code   error
		status int
	}{
		{ErrCleanup, 503}, {ErrQuarantine, 503}, {ErrJobMissing, 404}, {ErrCancelled, 408}, {ErrDuplicate, 409}, {ErrQueue, 429}, {ErrDeadline, 408}, {context.Canceled, 408},
		{ErrRequest, 400}, {evidence.ErrMissing, 404}, {evidence.ErrCorrupt, 422}, {evidence.ErrScope, 422},
		{evidence.ErrInvalid, 422}, {ErrLimits, 503}, {ErrOutputLimit, 422}, {ErrStream, 422},
		{analysis.ErrIndicatorResult, 422}, {ErrMemory, 422}, {ErrExit, 422},
	} {
		if errors.Is(err, e.code) {
			return e.status, e.code.Error()
		}
	}
	return http.StatusServiceUnavailable, "COMPUTE_UNAVAILABLE"
}

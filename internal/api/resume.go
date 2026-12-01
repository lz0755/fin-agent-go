package api

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"net/http"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func readOperatorJSON(w http.ResponseWriter, r *http.Request, dest any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		respond(w, 415, map[string]string{"error": "JSON_REQUIRED"})
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2048))
	if err != nil || !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) || config.Decode(body, dest) != nil {
		problem(w, evidence.ErrInvalid)
		return false
	}
	return true
}

func resumeProblem(w http.ResponseWriter, err error) {
	var issue store.ResumeIssue
	if errors.As(err, &issue) {
		respond(w, 409, map[string]string{"error": issue.Error()})
		return
	}
	for _, known := range []error{store.ErrRecoveryRequired, store.ErrEpochPaused, store.ErrSenderOwned, store.ErrEpochReview} {
		if errors.Is(err, known) {
			respond(w, 409, map[string]string{"error": known.Error()})
			return
		}
	}
	problem(w, err)
}

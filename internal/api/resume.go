package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

// OperatorHandler is opt-in and has a distinct write credential. The caller binds the local
// account, owner, runtime directory and read-only venue before opening the listener.
func (s Server) OperatorHandler(readToken, operatorToken string, operator store.RiskResumer) (http.Handler, error) {
	readOnly, err := s.Handler(readToken)
	if err != nil {
		return nil, err
	}
	if operatorToken == readToken || len(operatorToken) < 32 {
		return nil, errors.New("FIN_OPERATOR_TOKEN requires a distinct token of at least 32 bytes")
	}
	if operator.Accounts.Mode != config.Replay || !config.ValidIdentifier(operator.Owner) || !config.ValidIdentifier(operator.Accounts.AccountID) || !filepath.IsAbs(operator.RuntimeDir) || operator.Reader == nil {
		return nil, evidence.ErrScope
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/account/resume/review", func(w http.ResponseWriter, r *http.Request) {
		var params struct{}
		if !readOperatorJSON(w, r, &params) {
			return
		}
		v, err := operator.Review(r.Context())
		if err != nil {
			resumeProblem(w, err)
			return
		}
		respond(w, 200, v)
	})
	mux.HandleFunc("POST /api/account/resume", func(w http.ResponseWriter, r *http.Request) {
		var params struct {
			Key  string `json:"request_key"`
			Hash string `json:"review_hash"`
		}
		if !readOperatorJSON(w, r, &params) {
			return
		}
		v, err := operator.Confirm(r.Context(), params.Key, params.Hash)
		if err != nil {
			resumeProblem(w, err)
			return
		}
		respond(w, 200, v)
	})
	mux.HandleFunc("GET /api/account/resume/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := operator.Status(r.Context(), r.PathValue("key"))
		if err != nil {
			resumeProblem(w, err)
			return
		}
		respond(w, 200, v)
	})
	guarded := http.NewCrossOriginProtection().Handler(mux)
	want := sha256.Sum256([]byte("Bearer " + operatorToken))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/account/resume" && !strings.HasPrefix(r.URL.Path, "/api/account/resume/") {
			readOnly.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			respond(w, 401, map[string]string{"error": "UNAUTHORIZED"})
			return
		}
		if r.URL.RawQuery != "" || strings.Contains(r.URL.EscapedPath(), "%") {
			problem(w, evidence.ErrInvalid)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		guarded.ServeHTTP(w, r.WithContext(ctx))
	}), nil
}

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

package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/store"
)

type Server struct {
	ResearchAction ResearchAction
	Archive        store.Archive
	Accounts       store.Accounts
	Logger         *slog.Logger
}

func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func problem(w http.ResponseWriter, err error) {
	status, code := 500, "INTERNAL_ERROR"
	for _, e := range []struct {
		err    error
		status int
	}{{evidence.ErrInvalid, 400}, {evidence.ErrStale, 409}, {evidence.ErrMissing, 404}, {evidence.ErrCorrupt, 409}, {evidence.ErrScope, 404}, {evidence.ErrConflict, 409}, {context.DeadlineExceeded, 503}} {
		if errors.Is(err, e.err) {
			status, code = e.status, e.err.Error()
			break
		}
	}
	respond(w, status, map[string]string{"error": code})
}

func (s Server) Handler(token string) (http.Handler, error) {
	if len(token) < 32 {
		return nil, errors.New("FIN_API_TOKEN must be at least 32 bytes")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		respond(w, 200, map[string]string{"status": "ok", "mode": string(s.Archive.Mode)})
	})
	for path, kind := range map[string]string{"datasets": "dataset", "evidence": "news"} {
		mux.HandleFunc("GET /api/"+path, func(w http.ResponseWriter, r *http.Request) {
			list, err := s.Archive.List(r.Context(), kind)
			if err != nil {
				problem(w, err)
				return
			}
			respond(w, 200, list)
		})
		mux.HandleFunc("GET /api/"+path+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			meta, raw, err := s.Archive.Read(r.Context(), kind, r.PathValue("id"))
			if err != nil {
				problem(w, err)
				return
			}
			response := map[string]any{"metadata": meta, "data": raw}
			if kind == "news" {
				var n evidence.News
				if err = json.Unmarshal(raw, &n); err != nil {
					problem(w, evidence.ErrCorrupt)
					return
				}
				items, err := s.Archive.NewsItems(r.Context(), n, n.FetchedAt)
				if err != nil {
					problem(w, err)
					return
				}
				response["items"] = items
			}
			respond(w, 200, response)
		})
	}
	mux.HandleFunc("GET /api/quotes/{symbol}", func(w http.ResponseWriter, r *http.Request) {
		q, err := s.Archive.Quote(r.Context(), r.PathValue("symbol"))
		if err != nil {
			problem(w, err)
			return
		}
		if s.Archive.Mode == config.Testnet {
			if _, err = q.Mid(s.Archive.Mode, time.Now().UnixMilli()); err != nil {
				problem(w, err)
				return
			}
		}
		respond(w, 200, q)
	})
	mux.HandleFunc("GET /api/account", func(w http.ResponseWriter, r *http.Request) {
		state, err := s.Accounts.Current(r.Context())
		if err != nil {
			problem(w, err)
			return
		}
		if s.Accounts.Mode == config.Testnet {
			if _, err = state.Snapshot.Value(s.Accounts.Mode, time.Now().UnixMilli()); err != nil {
				problem(w, err)
				return
			}
		}
		respond(w, 200, state)
	})
	mux.HandleFunc("GET /api/orders", func(w http.ResponseWriter, r *http.Request) {
		report, err := s.Accounts.Orders(r.Context())
		if err != nil {
			problem(w, err)
			return
		}
		respond(w, http.StatusOK, report)
	})
	mux.HandleFunc("GET /api/fills", func(w http.ResponseWriter, r *http.Request) {
		report, err := s.Accounts.Fills(r.Context())
		if err != nil {
			problem(w, err)
			return
		}
		respond(w, http.StatusOK, report)
	})
	mux.HandleFunc("GET /api/reconciliation", func(w http.ResponseWriter, r *http.Request) {
		report, err := s.Accounts.Reconciliation(r.Context())
		if err != nil {
			problem(w, err)
			return
		}
		respond(w, http.StatusOK, report)
	})
	if s.Archive.Mode == config.Replay && s.Accounts.Mode == config.Replay {
		mux.HandleFunc("GET /api/research-runs/{id}", s.researchStatus)
		mux.HandleFunc(researchEventsPattern, s.researchEvents)
	}
	want := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := rand.Text()
		started := time.Now()
		w.Header().Set("X-Request-ID", id)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		// Log only the mux template, never a user URL, query, token or body.
		_, pattern := mux.Handler(r)
		defer func() {
			if s.Logger != nil {
				s.Logger.Info("request", "request_id", id, "route", pattern, "elapsed_ms", time.Since(started).Milliseconds())
			}
		}()
		if r.URL.Path != "/healthz" {
			got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
			if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
				respond(w, 401, map[string]string{"error": "UNAUTHORIZED"})
				return
			}
		}
		if r.URL.RawQuery != "" || strings.Contains(r.URL.EscapedPath(), "%") {
			problem(w, evidence.ErrInvalid)
			return
		}
		timeout := 5 * time.Second
		if pattern == researchEventsPattern {
			timeout = 130 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	}), nil
}

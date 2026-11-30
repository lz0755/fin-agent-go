package api

import (
	"context"
	"crypto/sha256"
	"net/http"
	"strings"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

const operatorResearchEvents = "GET /api/operator/research-runs/{id}/events"

func (s Server) operatorResearch(mux *http.ServeMux, app *operatorWeb) {
	reader := s.researchReader()
	mux.HandleFunc("GET /api/operator/research-runs", func(w http.ResponseWriter, r *http.Request) {
		rows, err := reader.Recent(r.Context(), sessionFor(r).Binding.Epoch)
		operatorReply(w, rows, err)
	})
	mux.HandleFunc("GET /api/operator/research-runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := reader.CheckConsoleRun(r.Context(), sessionFor(r).Binding.Epoch, r.PathValue("id")); err != nil {
			researchError(w, err)
			return
		}
		s.researchStatus(w, r)
	})
	mux.HandleFunc(operatorResearchEvents, func(w http.ResponseWriter, r *http.Request) {
		session := sessionFor(r)
		cookie, err := r.Cookie(sessionCookie)
		if err != nil {
			operatorReply(w, nil, store.ErrConsoleEpoch)
			return
		}
		key := sha256.Sum256([]byte(cookie.Value))
		// EventSource can supply the snapshot cursor on its first connection. Its
		// Last-Event-ID header takes precedence after the browser reconnects.
		if r.URL.RawQuery != "" {
			raw, ok := strings.CutPrefix(r.URL.RawQuery, "after=")
			h := http.Header{}
			h.Set("Last-Event-ID", raw)
			if _, err := eventCursor(h); !ok || err != nil {
				researchError(w, evidence.ErrInvalid)
				return
			}
			if len(r.Header.Values("Last-Event-ID")) == 0 {
				r.Header.Set("Last-Event-ID", raw)
			}
		}
		serveResearchEvents(w, r, func(ctx context.Context, id string, after int64) (record.EventPage, error) {
			app.mu.Lock()
			active := app.sessions[key].Expires > time.Now().UnixMilli()
			app.mu.Unlock()
			if !active {
				return record.EventPage{}, store.ErrConsoleEpoch
			}
			if err := reader.CheckConsoleRun(ctx, session.Binding.Epoch, id); err != nil {
				return record.EventPage{}, err
			}
			return reader.Events(ctx, id, after)
		})
	})
}

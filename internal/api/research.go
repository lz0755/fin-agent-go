package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/store"
)

const researchEventsPattern = "GET /api/research-runs/{id}/events"

func researchError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrConsoleEpoch):
		operatorReply(w, nil, err)
	case errors.Is(err, record.ErrNotFound):
		respond(w, 404, map[string]string{"error": record.ErrNotFound.Error()})
	case errors.Is(err, record.ErrCursor):
		respond(w, 409, map[string]string{"error": record.ErrCursor.Error()})
	default:
		problem(w, err)
	}
}
func (s Server) researchReader() record.Reader {
	return record.Reader{Pool: s.Archive.Pool, Account: s.Accounts.AccountID}
}
func (s Server) researchStatus(w http.ResponseWriter, r *http.Request) {
	run, err := s.researchReader().Read(r.Context(), r.PathValue("id"))
	if err != nil {
		researchError(w, err)
		return
	}
	report, err := record.BuildReport(r.Context(), s.Archive, s.Accounts, run)
	if err != nil {
		researchError(w, err)
		return
	}
	respond(w, http.StatusOK, report)
}
func eventCursor(h http.Header) (int64, error) {
	values := h.Values("Last-Event-ID")
	if len(values) == 0 {
		return 0, nil
	}
	if len(values) != 1 || len(values[0]) == 0 || len(values[0]) > 19 {
		return 0, evidence.ErrInvalid
	}
	n, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil || n < 0 || strconv.FormatInt(n, 10) != values[0] {
		return 0, evidence.ErrInvalid
	}
	return n, nil
}

type researchPage func(context.Context, string, int64) (record.EventPage, error)

func eventPage(ctx context.Context, readPage researchPage, id string, after int64) (record.EventPage, error) {
	read, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return readPage(read, id, after)
}
func flushProgress(w http.ResponseWriter, ctrl *http.ResponseController, page record.EventPage) error {
	if err := ctrl.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	defer ctrl.SetWriteDeadline(time.Time{})
	if len(page.Events) == 0 {
		if _, err := fmt.Fprint(w, ": keep-alive\n\n"); err != nil {
			return err
		}
	}
	for _, ev := range page.Events {
		data, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, ev.Kind, data); err != nil {
			return err
		}
	}
	return ctrl.Flush()
}
func (s Server) researchEvents(w http.ResponseWriter, r *http.Request) {
	serveResearchEvents(w, r, s.researchReader().Events)
}
func serveResearchEvents(w http.ResponseWriter, r *http.Request, readPage researchPage) {
	after, err := eventCursor(r.Header)
	if err != nil {
		researchError(w, err)
		return
	}
	id := r.PathValue("id")
	page, err := eventPage(r.Context(), readPage, id, after)
	if err != nil {
		researchError(w, err)
		return
	}
	if page.Terminal && page.Latest == after {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("X-Accel-Buffering", "no")
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	ctrl := http.NewResponseController(w)
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	heartbeat := time.Time{}
	for {
		if len(page.Events) > 0 || time.Since(heartbeat) >= 10*time.Second {
			if err := flushProgress(w, ctrl, page); err != nil {
				return
			}
			heartbeat = time.Now()
			if n := len(page.Events); n > 0 {
				after = page.Events[n-1].Seq
			}
		}
		if after == page.Latest {
			if page.Terminal {
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-tick.C:
			}
		}
		page, err = eventPage(r.Context(), readPage, id, after)
		if err != nil {
			return
		}
	}
}

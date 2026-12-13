package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/lz0755/fin-agent-go/internal/proposal"
	"github.com/lz0755/fin-agent-go/internal/research/record"
	"github.com/lz0755/fin-agent-go/internal/risk"
	"github.com/lz0755/fin-agent-go/internal/store"
	consoleweb "github.com/lz0755/fin-agent-go/web"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const sessionCookie = "__Host-fin_operator"
const sessionLifetime = 30 * time.Minute

type operatorSession struct {
	Binding proposal.Binding `json:"binding"`
	CSRF    string           `json:"csrf_token"`
	Expires int64            `json:"expires_at"`
}
type operatorWeb struct {
	operator store.RiskResumer
	secret   [32]byte
	mu       sync.Mutex
	sessions map[[32]byte]operatorSession
}
type sessionContextKey struct{}

func sessionFor(r *http.Request) operatorSession {
	return r.Context().Value(sessionContextKey{}).(operatorSession)
}
func secretMatches(value string, want [32]byte) bool {
	got := sha256.Sum256([]byte(value))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1
}
func loopbackHost(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(strings.Trim(host, "[]"))
	return err == nil && addr.IsLoopback()
}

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
	if s.Accounts.AccountID != operator.Accounts.AccountID || s.Accounts.Mode != config.Replay || s.Archive.Mode != config.Replay || s.Accounts.Pool != operator.Accounts.Pool || s.Archive.Pool != s.Accounts.Pool {
		return nil, evidence.ErrScope
	}
	operator.ResearchCheck = record.ProposalResearchCheck(s.Archive)
	app := &operatorWeb{operator: operator, secret: sha256.Sum256([]byte(operatorToken)), sessions: make(map[[32]byte]operatorSession)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/operator/login", app.login)
	mux.HandleFunc("POST /api/operator/logout", app.logout)
	mux.HandleFunc("GET /api/operator/session", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, sessionFor(r)) })
	mux.HandleFunc("GET /api/operator/overview", func(w http.ResponseWriter, r *http.Request) {
		v, err := app.operator.ConsoleBoard(r.Context(), sessionFor(r).Binding)
		operatorReply(w, v, err)
	})
	mux.HandleFunc("GET /api/operator/receipts/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := app.operator.ConsoleReceipt(r.Context(), sessionFor(r).Binding, r.PathValue("key"))
		operatorReply(w, v, err)
	})
	mux.HandleFunc("GET /api/proposals/{id}", func(w http.ResponseWriter, r *http.Request) {
		b := sessionFor(r).Binding
		v, err := app.operator.ConsoleProposal(r.Context(), b, r.PathValue("id"))
		if err == nil && v.ResearchRunID != "" {
			v.ResearchAsOf = s.researchReader().ConsoleAsOf(r.Context(), b.Epoch, v.ResearchRunID)
		}
		operatorReply(w, v, err)
	})
	s.operatorResearch(mux, app)
	mux.HandleFunc("POST /api/operator/research-runs/{id}/proposal", func(w http.ResponseWriter, r *http.Request) { s.researchAction(w, r, true) })
	mux.HandleFunc("POST /api/proposals/{id}/research-resume", func(w http.ResponseWriter, r *http.Request) { s.researchAction(w, r, false) })
	mux.HandleFunc("GET /api/operator/research-runs/{id}/proposal", func(w http.ResponseWriter, r *http.Request) {
		v, err := app.operator.ResearchHandoff(r.Context(), sessionFor(r).Binding, r.PathValue("id"), true)
		operatorReply(w, v, err)
	})
	mux.HandleFunc("GET /api/proposals/{id}/research", func(w http.ResponseWriter, r *http.Request) {
		v, err := app.operator.ResearchHandoff(r.Context(), sessionFor(r).Binding, r.PathValue("id"), false)
		operatorReply(w, v, err)
	})
	for path, action := range map[string]string{"/api/proposals/fixed": "fixed", "/api/proposals/manual-reduction": "manual-reduction", "/api/proposals/{id}/revisions": "revise", "/api/proposals/{id}/approve": "approve", "/api/proposals/{id}/reject": "reject", "/api/orders/{id}/cancel": "cancel"} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) { app.action(w, r, action) })
	}
	mux.HandleFunc("POST /api/account/resume/review", func(w http.ResponseWriter, r *http.Request) {
		var empty struct{}
		if !readOperatorJSON(w, r, &empty) {
			return
		}
		op, err := app.boundRisk(r)
		if err != nil {
			operatorReply(w, nil, err)
			return
		}
		v, err := op.Review(r.Context())
		operatorReply(w, v, err)
	})
	mux.HandleFunc("POST /api/account/resume", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Key  string `json:"request_key"`
			Hash string `json:"review_hash"`
		}
		if !readOperatorJSON(w, r, &in) {
			return
		}
		op, err := app.boundRisk(r)
		if err != nil {
			operatorReply(w, nil, err)
			return
		}
		v, err := op.Confirm(r.Context(), in.Key, in.Hash)
		operatorReply(w, v, err)
	})
	mux.HandleFunc("GET /api/account/resume/{key}", func(w http.ResponseWriter, r *http.Request) {
		op, err := app.boundRisk(r)
		if err != nil {
			operatorReply(w, nil, err)
			return
		}
		v, err := op.Status(r.Context(), r.PathValue("key"))
		operatorReply(w, v, err)
	})
	tracer := s.tracer()
	guarded := http.NewCrossOriginProtection().Handler(app.authenticated(mux))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		isPage := p == "/console" || strings.HasPrefix(p, "/console/")
		isOperator := strings.HasPrefix(p, "/api/operator/") || strings.HasPrefix(p, "/api/proposals/") || strings.HasPrefix(p, "/api/orders/") || p == "/api/account/resume" || strings.HasPrefix(p, "/api/account/resume/")
		if !isPage && !isOperator {
			readOnly.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; font-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
		if !loopbackHost(r.Host) {
			respond(w, 403, map[string]string{"error": "LOOPBACK_REQUIRED"})
			return
		}
		_, pattern := mux.Handler(r)
		r, finish := beginRequest(tracer, w, r, pattern)
		defer finish()
		stream := pattern == operatorResearchEvents
		if (!stream && r.URL.RawQuery != "") || strings.Contains(r.URL.EscapedPath(), "%") {
			problem(w, evidence.ErrInvalid)
			return
		}
		if isPage {
			serveConsole(w, r)
			return
		}
		timeout := 5 * time.Second
		if stream {
			timeout = 130 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		guarded.ServeHTTP(w, r.WithContext(ctx))
	}), nil
}

func serveConsole(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "HEAD" {
		w.WriteHeader(405)
		return
	}
	name := "index.html"
	media := "text/html; charset=utf-8"
	switch r.URL.Path {
	case "/console":
		http.Redirect(w, r, "/console/", http.StatusTemporaryRedirect)
		return
	case "/console/":
	case "/console/assets/base.css":
		name, media = "assets/base.css", "text/css; charset=utf-8"
	case "/console/assets/console.js":
		name, media = "assets/console.js", "text/javascript; charset=utf-8"
	default:
		http.NotFound(w, r)
		return
	}
	data, err := fs.ReadFile(consoleweb.Files, name)
	if err != nil {
		respond(w, 503, map[string]string{"error": "CONSOLE_BUILD_REQUIRED"})
		return
	}
	w.Header().Set("Content-Type", media)
	if r.Method == "GET" {
		_, _ = w.Write(data)
	}
}

func (a *operatorWeb) boundRisk(r *http.Request) (store.RiskResumer, error) {
	s := sessionFor(r)
	if s.Binding.Epoch == 0 {
		return a.operator, nil
	} // Original bearer API binds the operator at the server.
	return a.operator.ForSession(s.Binding)
}
func (a *operatorWeb) authenticated(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/operator/login" {
			next.ServeHTTP(w, r)
			return
		}
		var s operatorSession
		if header := r.Header.Get("Authorization"); header != "" {
			// The existing bearer recovery API retains its original scope.
			if !strings.HasPrefix(r.URL.Path, "/api/account/resume") || !strings.HasPrefix(header, "Bearer ") || !secretMatches(strings.TrimPrefix(header, "Bearer "), a.secret) {
				respond(w, 401, map[string]string{"error": "UNAUTHORIZED"})
				return
			}
		} else {
			cookie, err := r.Cookie(sessionCookie)
			if err != nil {
				respond(w, 401, map[string]string{"error": "SESSION_REQUIRED"})
				return
			}
			key := sha256.Sum256([]byte(cookie.Value))
			a.mu.Lock()
			s = a.sessions[key]
			if s.Expires <= time.Now().UnixMilli() {
				delete(a.sessions, key)
				s = operatorSession{}
			}
			a.mu.Unlock()
			if s.CSRF == "" {
				respond(w, 401, map[string]string{"error": "SESSION_REQUIRED"})
				return
			}
			if r.Method != "GET" && r.Method != "HEAD" && !secretMatches(r.Header.Get("X-CSRF-Token"), sha256.Sum256([]byte(s.CSRF))) {
				respond(w, 403, map[string]string{"error": "CSRF_REQUIRED"})
				return
			}
			if r.URL.Path != "/api/operator/logout" {
				current, err := a.operator.ConsoleBinding(r.Context())
				if err != nil {
					operatorReply(w, nil, err)
					return
				}
				if current != s.Binding {
					a.mu.Lock()
					delete(a.sessions, key)
					a.mu.Unlock()
					operatorReply(w, nil, store.ErrConsoleEpoch)
					return
				}
			}
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), sessionContextKey{}, s)))
	})
}
func setSession(w http.ResponseWriter, value string, age int) {
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: value, Path: "/", MaxAge: age, HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode})
}
func (a *operatorWeb) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Token string `json:"token"`
	}
	if !readOperatorJSON(w, r, &in) {
		return
	}
	if !secretMatches(in.Token, a.secret) {
		respond(w, 401, map[string]string{"error": "LOGIN_FAILED"})
		return
	}
	b, err := a.operator.ConsoleBinding(r.Context())
	if err != nil {
		operatorReply(w, nil, err)
		return
	}
	now := time.Now()
	s := operatorSession{Binding: b, CSRF: rand.Text() + rand.Text(), Expires: now.Add(sessionLifetime).UnixMilli()}
	key := rand.Text() + rand.Text()
	a.mu.Lock()
	if old, err := r.Cookie(sessionCookie); err == nil {
		delete(a.sessions, sha256.Sum256([]byte(old.Value)))
	}
	var oldest [32]byte
	var oldestAt int64
	for k, entry := range a.sessions {
		if entry.Expires <= now.UnixMilli() {
			delete(a.sessions, k)
		} else if oldestAt == 0 || entry.Expires < oldestAt {
			oldest, oldestAt = k, entry.Expires
		}
	}
	if len(a.sessions) >= 32 {
		delete(a.sessions, oldest)
	}
	a.sessions[sha256.Sum256([]byte(key))] = s
	a.mu.Unlock()
	setSession(w, key, int(sessionLifetime.Seconds()))
	respond(w, 200, s)
}
func (a *operatorWeb) logout(w http.ResponseWriter, r *http.Request) {
	var empty struct{}
	if !readOperatorJSON(w, r, &empty) {
		return
	}
	if c, err := r.Cookie(sessionCookie); err == nil {
		a.mu.Lock()
		delete(a.sessions, sha256.Sum256([]byte(c.Value)))
		a.mu.Unlock()
	}
	setSession(w, "", -1)
	respond(w, 200, map[string]string{"status": "signed_out"})
}

func (a *operatorWeb) action(w http.ResponseWriter, r *http.Request, action string) {
	var in store.ConsoleAction
	if !readOperatorJSON(w, r, &in) {
		return
	}
	// Each route accepts only fields relevant to its operation.
	rest := in
	rest.Key = ""
	switch action {
	case "manual-reduction":
		rest.Symbol, rest.Price, rest.Quantity = "", "", ""
	case "revise":
		rest.Amount = ""
		fallthrough
	case "approve", "reject":
		rest.Number, rest.Hash = 0, ""
	case "cancel":
		rest.Expected = ""
	}
	if rest != (store.ConsoleAction{}) {
		problem(w, evidence.ErrInvalid)
		return
	}
	id := r.PathValue("id")
	var intent int64
	if action == "cancel" {
		var err error
		intent, err = strconv.ParseInt(id, 10, 64)
		if err != nil || intent < 1 {
			problem(w, evidence.ErrInvalid)
			return
		}
		id = ""
	}
	ctx, span := trace.SpanFromContext(r.Context()).TracerProvider().Tracer("fin-agent/operator").Start(r.Context(), "operator.write", trace.WithAttributes(attribute.String("action", action)))
	defer span.End()
	v, err := a.operator.ConsoleWrite(ctx, sessionFor(r).Binding, action, id, intent, in)
	recordDecision(span, v, err)
	if err == nil && v.Issue != "" {
		respond(w, 409, v)
		return
	}
	operatorReply(w, v, err)
}

func operatorReply(w http.ResponseWriter, value any, err error) {
	if err == nil {
		respond(w, 200, value)
		return
	}
	if errors.Is(err, store.ErrConsoleEpoch) {
		respond(w, 401, map[string]string{"error": store.ErrConsoleEpoch.Error()})
		return
	}
	var reason risk.Reason
	if errors.As(err, &reason) {
		respond(w, 409, map[string]string{"error": reason.Error()})
		return
	}
	for _, e := range []error{proposal.ErrTerms, proposal.ErrRules, proposal.ErrReference, proposal.ErrIntegrity, proposal.ErrExpired, proposal.ErrTime, store.ErrProposalDecided, store.ErrResearchIneligible, store.ErrOrderNotOpen, store.ErrCancelPending, store.ErrRiskReview, store.ErrRiskVersion} {
		if errors.Is(err, e) {
			respond(w, 409, map[string]string{"error": e.Error()})
			return
		}
	}
	resumeProblem(w, err)
}

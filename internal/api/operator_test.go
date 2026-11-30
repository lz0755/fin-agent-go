package api

import (
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOperatorSessionExpiry(t *testing.T) {
	token := "short-lived-local-session"
	key := sha256.Sum256([]byte(token))
	app := operatorWeb{sessions: map[[32]byte]operatorSession{key: {CSRF: "csrf", Expires: time.Now().Add(-time.Second).UnixMilli()}}}
	h := app.authenticated(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("expired session reached handler") }))
	req := httptest.NewRequest("GET", "http://localhost/api/operator/session", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookie, Value: token})
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	if resp.Code != 401 || len(app.sessions) != 0 {
		t.Fatal(resp.Code, len(app.sessions))
	}
}

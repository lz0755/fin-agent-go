package api

import (
	"crypto/sha256"
	"errors"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ResearchMCPHandler exposes a single immutable research scope on a local listener.
func ResearchMCPHandler(server *mcp.Server, token string) (http.Handler, error) {
	if len(token) < 32 {
		return nil, errors.New("FIN_MCP_TOKEN must be at least 32 bytes")
	}
	want := sha256.Sum256([]byte("Bearer " + token))
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, MaxRequestBodyBytes: 16 << 10, PropagateRequestCancellation: true,
	})
	protected := http.NewCrossOriginProtection().Handler(h)
	slots := make(chan struct{}, 8)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !loopbackHost(r.Host) {
			http.Error(w, "FORBIDDEN", http.StatusForbidden)
			return
		}
		if r.URL.Path != "/mcp" || r.URL.RawQuery != "" || strings.Contains(r.URL.EscapedPath(), "%") {
			http.NotFound(w, r)
			return
		}
		if !secretMatches(r.Header.Get("Authorization"), want) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="research-mcp"`)
			http.Error(w, "UNAUTHORIZED", http.StatusUnauthorized)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "TOOL_BUSY", http.StatusTooManyRequests)
			return
		}
		protected.ServeHTTP(w, r)
	}), nil
}

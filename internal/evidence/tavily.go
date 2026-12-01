package evidence

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/lz0755/fin-agent-go/internal/config"
)

// CaptureNews performs exactly one basic, bounded search for an explicit operator command.
func CaptureNews(ctx context.Context, apiKey, query string) (News, error) {
	if apiKey == "" || len(query) == 0 || len(query) > 256 {
		return News{}, errors.New("a search key and a 1–256 byte query are required")
	}
	b, _ := json.Marshal(map[string]any{"query": query, "topic": "news", "search_depth": "basic", "max_results": 3, "include_answer": false})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.tavily.com/search", bytes.NewReader(b))
	if err != nil {
		return News{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	client := &http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return News{}, errors.New("news provider unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return News{}, errors.New("news provider rejected request")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return News{}, ErrInvalid
	}
	now := time.Now().UnixMilli()
	n := News{Schema: "news/v1", Source: "tavily", Class: "recorded", Venue: config.Testnet.Venue(), FirstSeen: now, FetchedAt: now, Raw: raw}
	_, err = n.Items(config.Testnet, now)
	return n, err
}

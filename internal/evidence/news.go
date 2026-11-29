package evidence

import (
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"

	"github.com/lz0755/fin-agent-go/internal/config"
)

type News struct {
	Schema    string `json:"schema_version"`
	Source    string `json:"source"`
	Class     string `json:"provenance"`
	Venue     string `json:"venue"`
	FirstSeen int64  `json:"first_seen_at"`
	FetchedAt int64  `json:"fetched_at"`
	Raw       []byte `json:"raw_response"` // base64 in JSON preserves the exact provider bytes
}
type Article struct {
	URL         string `json:"url"`
	Title       string `json:"title"`
	Content     string `json:"content"`
	PublishedAt string `json:"published_date,omitempty"`
	UpdatedAt   string `json:"updated_at,omitempty"`
}
type Item struct {
	ID          string `json:"evidence_id"`
	Source      string `json:"source"`
	URL         string `json:"source_url"`
	Excerpt     string `json:"excerpt"`
	Hash        string `json:"content_hash"`
	PublishedAt string `json:"published_at,omitempty"`
	UpdatedAt   string `json:"updated_at,omitempty"`
	FirstSeen   int64  `json:"first_seen_at"`
	FetchedAt   int64  `json:"fetched_at"`
	Status      string `json:"extraction_status"`
}

func publicLink(s string) bool {
	u, err := url.Parse(s)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.Hostname() == "" || u.Port() != "" && u.Port() != "443" {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.IsGlobalUnicast() && !addr.IsPrivate() && !addr.IsLoopback()
	}
	return net.ParseIP(host) == nil && strings.Contains(host, ".") && !strings.HasSuffix(host, ".localhost") && !strings.HasSuffix(host, ".local")
}

// Items never fetches the quoted URLs. first_seen_at is the observation of this response.
func (n News) Items(mode config.Mode, asOf int64) ([]Item, error) {
	if n.Venue == "" || n.Venue != mode.Venue() {
		return nil, ErrScope
	}
	want := "recorded"
	if mode == config.Replay {
		want = "fixture"
	}
	if n.Class != want || n.Source != "tavily" || n.Schema != "news/v1" || !ValidTime(asOf) || !ValidTime(n.FirstSeen) || n.FirstSeen != n.FetchedAt || n.FetchedAt > asOf || len(n.Raw) > 1<<20 {
		return nil, ErrInvalid
	}
	var reply struct {
		Results *[]Article `json:"results"`
	}
	if err := json.Unmarshal(n.Raw, &reply); err != nil || reply.Results == nil || len(*reply.Results) > 20 {
		return nil, ErrInvalid
	}
	items := make([]Item, 0, len(*reply.Results))
	for _, a := range *reply.Results {
		if !publicLink(a.URL) || a.Content == "" {
			return nil, fmt.Errorf("%w: news result", ErrInvalid)
		}
		contentHash := Hash([]byte(a.Content))
		excerpt := []rune(a.Content)
		if len(excerpt) > 512 {
			excerpt = excerpt[:512]
		}
		id := Hash([]byte(n.Source + "\x00" + a.URL + "\x00" + contentHash))
		items = append(items, Item{ID: id, Source: n.Source, URL: a.URL, Excerpt: string(excerpt), Hash: contentHash, PublishedAt: a.PublishedAt, UpdatedAt: a.UpdatedAt, FirstSeen: n.FirstSeen, FetchedAt: n.FetchedAt, Status: "extracted"})
	}
	return items, nil
}

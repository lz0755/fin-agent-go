package evidence

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
)

func TestNewsRecordingCopyIntegrity(t *testing.T) {
	origin := News{Schema: "news/v1", Class: "recorded", Source: "tavily", Venue: config.Testnet.Venue(), FirstSeen: 1000, FetchedAt: 1000, Raw: []byte(`{"results":[{"url":"https://example.org/news","content":"recorded text"}]}`)}
	raw, err := json.Marshal(origin)
	if err != nil {
		t.Fatal(err)
	}
	copy, err := origin.RecordingCopy(Hash(raw))
	if err != nil {
		t.Fatal(err)
	}
	expected, err := origin.Items(config.Testnet, 1000)
	if err != nil {
		t.Fatal(err)
	}
	items, err := copy.Items(config.Replay, 1000)
	if err != nil || len(items) != 1 || items[0] != expected[0] {
		t.Fatal(items, err)
	}
	if _, err = origin.RecordingCopy(strings.Repeat("0", 64)); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	fixture := origin
	fixture.Venue, fixture.Class = config.Replay.Venue(), "fixture"
	if _, err = fixture.RecordingCopy(Hash(raw)); !errors.Is(err, ErrScope) {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*News)
	}{
		{"changed bytes", func(n *News) { n.Raw = []byte(`{"results":[]}`) }},
		{"changed capture time", func(n *News) { n.FetchedAt++; n.FirstSeen++ }},
		{"missing original", func(n *News) { n.OriginID = "" }},
		{"false original", func(n *News) { n.OriginID = strings.Repeat("0", 64) }},
		{"wrong venue", func(n *News) { n.Venue = config.Testnet.Venue() }},
		{"fixture relabeled", func(n *News) { n.Schema = "news/v1"; n.Class = "fixture" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := copy
			tc.edit(&bad)
			if _, err := bad.Items(config.Replay, 1100); err == nil {
				t.Fatal("invalid copy accepted")
			}
		})
	}
}

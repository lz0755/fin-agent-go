package evidence

import (
	"encoding/json"

	"github.com/lz0755/fin-agent-go/internal/config"
)

// RecordingCopy retains the original provider bytes and the ID of their
// verified capture. Its own archive ID belongs to the replay venue.
func (n News) RecordingCopy(id string) (News, error) {
	if n.Schema != "news/v1" || n.Class != "recorded" || n.Venue != config.Testnet.Venue() || n.OriginID != "" {
		return News{}, ErrScope
	}
	raw, err := json.Marshal(n)
	if err != nil || Hash(raw) != id {
		return News{}, ErrCorrupt
	}
	n.Schema, n.Class, n.Venue, n.OriginID = "news/v2", "recording_copy", config.Replay.Venue(), id
	return n, nil
}

func (n News) validOrigin(mode config.Mode) bool {
	if n.Schema == "news/v1" && n.OriginID == "" {
		return mode == config.Replay && n.Class == "fixture" || mode == config.Testnet && n.Class == "recorded"
	}
	if n.Schema != "news/v2" || n.Class != "recording_copy" || mode != config.Replay || !DigestPattern.MatchString(n.OriginID) {
		return false
	}
	original := n
	original.Schema, original.Class, original.Venue, original.OriginID = "news/v1", "recorded", config.Testnet.Venue(), ""
	b, err := json.Marshal(original)
	return err == nil && Hash(b) == n.OriginID
}

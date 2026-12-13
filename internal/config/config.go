// Package config binds the account and environment on the server.
package config

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"regexp"
	"strconv"
)

type Mode string

const Replay Mode = "replay"
const Testnet Mode = "integration_testnet"

func (m Mode) Venue() string {
	switch m {
	case Replay:
		return "fixture_spot"
	case Testnet:
		return "binance_spot_testnet"
	default:
		return ""
	}
}

var identifier = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

// ValidIdentifier reports whether s is a bounded server-side account, owner or proposal ID.
func ValidIdentifier(s string) bool { return identifier.MatchString(s) }

type Config struct {
	Mode        Mode   `json:"mode"`
	AccountID   string `json:"account_id"`
	OwnerID     string `json:"owner_id,omitempty"`
	Listen      string `json:"listen"`
	SnapshotDir string `json:"snapshot_dir"`
}

func Load(path string) (Config, error) {
	var c Config
	data, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	err = Decode(data, &c)
	if err != nil {
		return c, err
	}
	host, port, err := net.SplitHostPort(c.Listen)
	ip, ipErr := netip.ParseAddr(host)
	p, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || ipErr != nil || !ip.IsLoopback() || portErr != nil || p == 0 {
		return c, errors.New("listen must be a loopback IP and a nonzero port")
	}
	if c.OwnerID != "" && !ValidIdentifier(c.OwnerID) {
		return c, errors.New("invalid owner_id")
	}
	if c.Mode.Venue() == "" || !ValidIdentifier(c.AccountID) || c.SnapshotDir == "" {
		return c, errors.New("invalid mode, account_id or snapshot_dir")
	}
	return c, nil
}

func Decode(data []byte, v any) error {
	// v2 rejects duplicate names (including escaped aliases) and matches
	// struct fields case-sensitively. A request must have one interpretation.
	if err := jsonv2.Unmarshal(data, v, jsonv2.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return nil
}

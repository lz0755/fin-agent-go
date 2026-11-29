package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestConfigurationBoundaries(t *testing.T) {
	base := map[string]string{"valid": `{"mode":"replay","account_id":"local","listen":"127.0.0.1:8080","snapshot_dir":"var"}`,
		"external_listen": `{"mode":"replay","account_id":"local","listen":"0.0.0.0:8080","snapshot_dir":"var"}`,
		"broker_override": `{"mode":"replay","account_id":"local","listen":"127.0.0.1:8080","snapshot_dir":"var","broker_url":"https://example.org"}`,
		"live":            `{"mode":"live","account_id":"local","listen":"127.0.0.1:8080","snapshot_dir":"var"}`,
		"trailing":        `{"mode":"replay","account_id":"local","listen":"127.0.0.1:8080","snapshot_dir":"var"} {}`}
	for name, body := range base {
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(p, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := Load(p)
			if (err == nil) != (name == "valid") {
				t.Fatal(err)
			}
		})
	}
}

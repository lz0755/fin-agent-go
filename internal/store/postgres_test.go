package store

import (
	"strings"
	"testing"
)

func TestOfflineDatabaseDestinations(t *testing.T) {
	for _, dsn := range []string{"host=external.invalid dbname=fixture", "host=127.0.0.1,external.invalid dbname=fixture"} {
		_, err := Open(t.Context(), dsn, true)
		if err == nil || !strings.Contains(err.Error(), "requires local PostgreSQL") {
			t.Fatalf("nonlocal DSN accepted: %v", err)
		}
	}
}

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const fixture = "../../evals/fixtures/proposal-v1.json"

func TestFrozenProposalPreview(t *testing.T) {
	expected, err := os.ReadFile("../../evals/fixtures/proposal-v1.expected.json")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := previewProposal(fixture, &out); err != nil {
		t.Fatal(err)
	}
	// RawMessage preserves the exact field order, decimal spelling and compact bytes of both payloads.
	var got, want struct {
		Versions []struct {
			Payload       json.RawMessage `json:"payload"`
			PayloadHash   string          `json:"payload_hash"`
			GrossNotional string          `json:"gross_notional_usdt"`
		} `json:"versions"`
	}
	if err := json.Unmarshal(expected, &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(want.Versions) != 2 || !reflect.DeepEqual(got, want) {
		t.Fatalf("preview differs from independent frozen vectors\ngot %s\nwant %s", out.Bytes(), expected)
	}
}

func TestRejectInvalidPreviewFixture(t *testing.T) {
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, from, to string }{
		{"wrong mode", `"replay"`, `"integration_testnet"`},
		{"duplicate side", `"side": "BUY"`, `"side":"BUY","side":"SELL"`},
		{"escaped duplicate", `"side": "BUY"`, `"side":"BUY","s\u0069de":"SELL"`},
		{"case alias", `"side": "BUY"`, `"side":"BUY","SIDE":"SELL"`},
		{"wrong casing alone", `"side": "BUY"`, `"Side":"BUY"`},
		{"wrong rule source", `"fixture_spot"`, `"binance_spot_testnet"`},
		{"draft bound account", `"limit_price"`, `"account_id":"other","limit_price"`},
		{"injected hash", `"limit_price"`, `"payload_hash":"from-client","limit_price"`},
		{"research field", `"limit_price"`, `"stop_loss":"5","limit_price"`},
		{"revision changes price", `"quote_amount"`, `"limit_price":"9","quote_amount"`},
		{"expired revision", "1795168846000", "1795168921000"},
		{"trailing document", "\n  }\n}\n", "\n  }\n}\n{}\n"},
		{"oversized", `"manual-0001"`, strings.Repeat("x", 1<<20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(string(data), tc.from, tc.to, 1)
			if input == string(data) {
				t.Fatal("invalid test setup")
			}
			path := filepath.Join(t.TempDir(), "proposal.json")
			if err := os.WriteFile(path, []byte(input), 0600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := previewProposal(path, &out); err == nil || out.Len() != 0 {
				t.Fatal("expected an error and no partial terms", out.String(), err)
			}
		})
	}
}

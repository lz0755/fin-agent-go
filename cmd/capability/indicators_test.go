package main

import (
	"context"
	"testing"
)

func TestIndicatorProbeOutputLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := probeOutput{limit: 4, cancel: cancel}
	if n, err := b.Write([]byte("123")); n != 3 || err != nil || ctx.Err() != nil {
		t.Fatal(n, err)
	}
	if n, err := b.Write([]byte("456")); n != 1 || err == nil || !b.exceeded || b.data.String() != "1234" || ctx.Err() == nil {
		t.Fatal(n, err, b.data.String(), b.exceeded)
	}
}

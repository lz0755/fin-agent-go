package compute

import (
	"errors"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/analysis"
)

func TestIndicatorProbeOutputLimit(t *testing.T) {
	// The probe and formal jobs now share the SDK attach reader. A frame crossing
	// the cap aborts on its header, leaving even its first data byte unread.
	below := strings.Repeat("x", analysis.MaxResultBytes-1)
	got, err := readOutput(strings.NewReader(frame(1, uint32(len(below)), below)))
	if err != nil || string(got) != below {
		t.Fatal(len(got), err)
	}
	stream := strings.NewReader(frame(1, uint32(len(below)), below) + frame(1, 3, "456"))
	got, err = readOutput(stream)
	if !errors.Is(err, ErrOutputLimit) || got != nil || stream.Len() != 3 {
		t.Fatal(len(got), err, stream.Len())
	}
}

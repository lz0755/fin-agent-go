package compute

import (
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestResourceObservations(t *testing.T) {
	t.Run("partial frame counts actual bytes", func(t *testing.T) {
		var count outputCounts
		got, err := readOutput(strings.NewReader(frame(1, 2, "ok")+frame(2, 8, "four")), &count)
		if got != nil || !errors.Is(err, ErrStream) || count != (outputCounts{stdout: 2, stderr: 4}) {
			t.Fatal(got, err, count)
		}
	})
	t.Run("refused stderr frame stays unread", func(t *testing.T) {
		var count outputCounts
		s := strings.NewReader(frame(2, 1, "x") + frame(2, MaxStderrBytes, "unread"))
		got, err := readOutput(s, &count)
		if got != nil || !errors.Is(err, ErrOutputLimit) || count != (outputCounts{stderr: 1, limitStream: "stderr"}) || s.Len() != 6 {
			t.Fatal(got, err, count, s.Len())
		}
	})
	t.Run("high water and samples are independent", func(t *testing.T) {
		var m memoryObservation
		m.observe(container.MemoryStats{})
		if m.peak != nil || m.sampleMax != nil {
			t.Fatal(m)
		}
		m.observe(container.MemoryStats{Usage: 500})
		if m.peak != nil || m.sampleMax == nil || *m.sampleMax != 500 {
			t.Fatal(m)
		}
		m.observe(container.MemoryStats{Usage: 300, MaxUsage: 700})
		m.observe(container.MemoryStats{Usage: 400, MaxUsage: 600})
		if m.peak == nil || *m.peak != 700 || *m.sampleMax != 500 {
			t.Fatal(m)
		}
	})
}

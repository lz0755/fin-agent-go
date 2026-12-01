package compute

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

type memoryObservation struct {
	peak, sampleMax *uint64
}

func (m *memoryObservation) observe(v container.MemoryStats) {
	if v.MaxUsage > 0 && (m.peak == nil || v.MaxUsage > *m.peak) {
		m.peak = &v.MaxUsage
	}
	if v.Usage > 0 && (m.sampleMax == nil || v.Usage > *m.sampleMax) {
		m.sampleMax = &v.Usage
	}
}

func (e *Engine) sampleMemory(parent context.Context, id string, m *memoryObservation) {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	stats, err := e.docker.ContainerStats(ctx, id, client.ContainerStatsOptions{})
	if err != nil {
		return
	}
	defer stats.Body.Close()
	var data container.StatsResponse
	if json.NewDecoder(io.LimitReader(stats.Body, 1<<20)).Decode(&data) == nil {
		m.observe(data.MemoryStats)
	}
}

// Only the sampling goroutine owns the observation until stop joins it. Engines
// without a kernel high-water mark can still report the largest observed sample.
func (e *Engine) monitorMemory(parent context.Context, id string) func() memoryObservation {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan memoryObservation, 1)
	go func() {
		var m memoryObservation
		ticker := time.NewTicker(400 * time.Millisecond)
		defer ticker.Stop()
		for {
			e.sampleMemory(ctx, id, &m)
			select {
			case <-ctx.Done():
				done <- m
				return
			case <-ticker.C:
			}
		}
	}()
	return func() memoryObservation { cancel(); return <-done }
}

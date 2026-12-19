package placement_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/placement"
)

// Keep compute and transport out of the measurement. Each iteration recovers the same completed
// journal, with a fresh operation scope; the benchmark must not measure a cross-operation cache.
func BenchmarkMemoryResumeJournal(b *testing.B) {
	for _, turns := range []int{1000, 2000} {
		b.Run(fmt.Sprintf("turns=%d", turns), func(b *testing.B) {
			log := eventlog.New()
			fence := log.NewFence()
			zero := int64(0)
			for i := range turns {
				for _, ev := range []api.Event{
					{Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}},
					{Kind: api.EventOutput, Message: api.TextMessage("assistant", "a completed turn")},
					{Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}},
				} {
					ev.ExecutionID = fmt.Sprintf("turn-%d", i)
					if _, err := log.Append(log.Head(), fence, ev); err != nil {
						b.Fatal(err)
					}
				}
			}
			store := &resumeBenchmarkStore{Store: eventlog.AsStore(log)}
			backend := &routedBackend{desc: memDescriptor}
			p := placement.New(backend, nil, placement.WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				return memoryGateHarness{}, func() error { return nil }, nil
			}))
			r, err := placement.NewRegistry("memory", map[string]*placement.Placer{"memory": p})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := r.Resume(context.Background(), store, "s", "memory"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type resumeBenchmarkStore struct{ eventlog.Store }

func (s *resumeBenchmarkStore) Append(head, fence int64, ev api.Event) (eventlog.Record, error) {
	if ev.Kind != api.EventLifecycle || ev.Lifecycle.Kind != api.LifecycleResume {
		panic("benchmark unexpectedly ran a turn")
	}
	return eventlog.Record{Seq: head + 1, Fence: fence, Event: ev}, nil
}

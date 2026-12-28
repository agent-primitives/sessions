package placement_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/sqlitelog"
)

// Keep compute and transport out of the measurement. Each iteration recovers the same completed
// journal, with a fresh operation scope; the benchmark must not measure a cross-operation cache.
func BenchmarkMemoryResumeJournal(b *testing.B) {
	benchmarkResumeJournal(b, api.ResumabilityRequiresMemorySnapshot, "memory", false)
	benchmarkResumeJournal(b, api.ResumabilityRequiresMemorySnapshot, "memory", true)
}

func BenchmarkStatelessResumeJournal(b *testing.B) {
	benchmarkResumeJournal(b, api.ResumabilityStatelessReplay, "memory", false)
	benchmarkResumeJournal(b, api.ResumabilityStatelessReplay, "memory", true)
}

func BenchmarkTypedMemoryResumeJournal(b *testing.B) {
	benchmarkResumeJournal(b, api.ResumabilityRequiresMemorySnapshot, "typed", false)
}

func BenchmarkSQLiteResumeJournal(b *testing.B) {
	for _, tier := range []api.Resumability{api.ResumabilityStatelessReplay, api.ResumabilityRequiresMemorySnapshot} {
		b.Run(string(tier), func(b *testing.B) {
			benchmarkResumeJournal(b, tier, "sqlite", false)
			benchmarkResumeJournal(b, tier, "sqlite", true)
		})
	}
}

func benchmarkResumeJournal(b *testing.B, tier api.Resumability, storage string, suspended bool) {
	for _, turns := range []int{1000, 2000} {
		name := fmt.Sprintf("turns=%d", turns)
		if suspended {
			name += "/suspended"
		}
		b.Run(name, func(b *testing.B) {
			log := eventlog.New()
			fence := log.NewFence()
			zero := int64(0)
			for i := range turns {
				events := []api.Event{
					{Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}},
					{Kind: api.EventOutput, Message: api.TextMessage("assistant", "a completed turn")},
					{Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}},
				}
				if storage == "typed" {
					events = append(events[:2],
						api.Event{Kind: api.EventToolCall, ToolCall: &api.ToolCall{ID: "call", Tool: "read", Mediation: api.MediationControllerMediated, IdempotencyKey: "key", Args: map[string]any{"count": int(3)}}},
						api.Event{Kind: api.EventToolResult, Result: &api.ToolResult{ID: "call"}},
						api.Event{Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}})
				}
				for _, ev := range events {
					ev.ExecutionID = fmt.Sprintf("turn-%d", i)
					if _, err := log.Append(log.Head(), fence, ev); err != nil {
						b.Fatal(err)
					}
				}
			}
			if suspended {
				ref := api.SnapshotRef{Local: "s", ExternalURI: "snapshot"}
				if _, err := log.Append(log.Head(), fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleSuspend, Snapshot: &ref}}); err != nil {
					b.Fatal(err)
				}
			}
			journal := eventlog.AsStore(log)
			if storage == "sqlite" {
				db, err := sqlitelog.Open(filepath.Join(b.TempDir(), "journal.db"))
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = db.Close() })
				journal = db.Session("s")
				f, err := journal.NewFence()
				if err != nil {
					b.Fatal(err)
				}
				for _, r := range log.Read(1) {
					if _, err := journal.Append(r.Seq-1, f, r.Event); err != nil {
						b.Fatal(err)
					}
				}
			}
			store := &resumeBenchmarkStore{Store: journal}
			desc := memDescriptor
			desc.Capabilities.Resumability = tier
			backend := resumeBenchmarkBackend{&routedBackend{desc: desc}}
			p := placement.New(backend, nil, placement.WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				if tier == api.ResumabilityStatelessReplay {
					return placementGateHarness{}, func() error { return nil }, nil
				}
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

// resumeBenchmarkBackend names its compute instance, and the store below keeps the optional fence
// methods, so that suspended journals take the path that can suspend the compute again on a failure.
type resumeBenchmarkBackend struct{ *routedBackend }

func (b resumeBenchmarkBackend) Restore(ctx context.Context, ref api.SnapshotRef) (api.Incarnation, error) {
	in, err := b.routedBackend.Restore(ctx, ref)
	in.ComputeInstance = "instance"
	return in, err
}

type resumeBenchmarkStore struct{ eventlog.Store }

func (s *resumeBenchmarkStore) CurrentFence() (int64, error) { return fencesOf(s.Store).CurrentFence() }

func (s *resumeBenchmarkStore) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	return fencesOf(s.Store).NewFenceIfCurrent(expectedLastSeq, fence)
}

func (s *resumeBenchmarkStore) Append(head, fence int64, ev api.Event) (eventlog.Record, error) {
	if ev.Kind != api.EventLifecycle || ev.Lifecycle.Kind != api.LifecycleResume {
		panic("benchmark unexpectedly ran a turn")
	}
	return eventlog.Record{Seq: head + 1, Fence: fence, Event: ev}, nil
}

package placement_test

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/harness/counteragent"
	"github.com/agent-primitives/sessions/placement"
)

// Keep real private RAM across the failed turn and recovery, including over Harness.Connect.
type cutCounter struct {
	counteragent.Harness
	runs atomic.Int32
}

func (h *cutCounter) Run(ctx context.Context, start *api.Start, sink api.EventSink) error {
	h.runs.Add(1)
	if err := h.Harness.Run(ctx, start, sink); err != nil {
		return err
	}
	return errors.New("interrupted after counter output")
}

func TestMemoryResumeRefusesBeforeRestoreAndOnConnectedHarness(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(map[bool]string{false: "admission", true: "connected harness"}[late], func(t *testing.T) {
			h := &cutCounter{}
			hs := startHarnessServer(t, h)
			desc, err := h.Describe(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			backend := &routedBackend{address: hs.addr, desc: desc}
			b := &resumeRestoreProbe{Backend: backend}
			p := placement.New(b, nil)
			store := newSuspendStore(t)
			log := store.Session("counter")
			if _, err := p.Exec(t.Context(), log, "counter", nil, 0); err == nil {
				t.Fatal("expected interruption")
			}
			before := suspendRecords(t, log)
			if late {
				// Admission cannot authorize re-entry when the actual harness requires memory.
				backend.desc.Capabilities.Resumability = api.ResumabilityStatelessReplay
			}
			wrapped := &approvalFaultLog{Store: log}
			for range 2 {
				if err := p.Resume(t.Context(), wrapped, "counter"); !errors.Is(err, controller.ErrUnsafeMemoryResume) {
					t.Fatalf("Resume = %v", err)
				}
			}
			if h.runs.Load() != 1 || !reflect.DeepEqual(before, suspendRecords(t, log)) {
				t.Fatal("refusal re-entered counter or changed journal")
			}
			want := 0
			if late {
				want = 2
			}
			if b.restores != want || wrapped.fences != want {
				t.Fatalf("restores=%d fences=%d, want %d", b.restores, wrapped.fences, want)
			}
		})
	}
}

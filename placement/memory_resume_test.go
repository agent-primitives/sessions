package placement_test

import (
	"context"
	"errors"
	"math/big"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/counteragent"
	"github.com/agent-primitives/sessions/placement"
)

// Keep real private RAM across the failed turn and recovery, including over Harness.Connect.
type cutCounter struct {
	counteragent.Harness
	runs atomic.Int32
}

type resumeChangingJournal struct {
	eventlog.Store
	records []eventlog.Record
}

func (s *resumeChangingJournal) CurrentFence() (int64, error) {
	return fencesOf(s.Store).CurrentFence()
}

func (s *resumeChangingJournal) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	return fencesOf(s.Store).NewFenceIfCurrent(expectedLastSeq, fence)
}

func (s *resumeChangingJournal) Read(from int64) ([]eventlog.Record, error) {
	var records []eventlog.Record
	for _, record := range s.records {
		if record.Seq >= from {
			records = append(records, record)
		}
	}
	return records, nil
}

func TestMemoryResumeRevalidatesAfterRestore(t *testing.T) {
	for _, representation := range []string{"native", "int", "big.Int"} {
		for _, change := range []string{"append", "tamper", "truncate", "replace"} {
			t.Run(representation+"/"+change, func(t *testing.T) {
				base := eventlog.New()
				f := base.NewFence()
				zero := int64(0)
				events := []api.Event{
					{ExecutionID: "done", Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}},
					{ExecutionID: "done", Kind: api.EventOutput, Message: api.TextMessage("assistant", "original")},
					{ExecutionID: "done", Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}},
				}
				value := big.NewInt(3)
				if representation != "native" {
					var argument any = int(3)
					if representation == "big.Int" {
						argument = value
					}
					call := api.ToolCall{ID: "c", Tool: "read", Args: map[string]any{"count": argument}, Mediation: api.MediationControllerMediated, IdempotencyKey: "key"}
					events = append(events[:2], api.Event{ExecutionID: "done", Kind: api.EventToolCall, ToolCall: &call},
						api.Event{ExecutionID: "done", Kind: api.EventToolResult, Result: &api.ToolResult{ID: "c"}},
						api.Event{ExecutionID: "done", Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}})
				}
				for _, event := range events {
					if _, err := base.Append(base.Head(), f, event); err != nil {
						t.Fatal(err)
					}
				}
				journal := &resumeChangingJournal{Store: eventlog.AsStore(base), records: base.Read(1)}
				h := &cutCounter{}
				desc, err := h.Describe(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				backend := &resumeRestoreProbe{Backend: &routedBackend{desc: desc}}
				backend.beforeRestore = func() {
					switch change {
					case "append":
						if _, err := base.Append(base.Head(), f, api.Event{ExecutionID: "peer", Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}}); err != nil {
							t.Fatal(err)
						}
						journal.records = base.Read(1)
					case "tamper":
						if representation == "big.Int" {
							value.SetInt64(4)
						} else {
							journal.records[1].Event.Message.Parts[0].Text.Text = "changed"
						}
					case "truncate":
						journal.records = nil
					case "replace":
						replacement := eventlog.New()
						fence := replacement.NewFence()
						for _, rec := range base.Read(1) {
							if rec.Event.Message != nil {
								rec.Event.Message = api.TextMessage("assistant", "replacement")
							}
							if _, err := replacement.Append(replacement.Head(), fence, rec.Event); err != nil {
								t.Fatal(err)
							}
						}
						journal.records = replacement.Read(1)
					}
				}
				p := placement.New(backend, nil, placement.WithDialer(func(api.Incarnation) (api.Harness, func() error, error) { return h, func() error { return nil }, nil }))
				err = p.Resume(t.Context(), journal, "s")
				want := controller.ErrJournalTampered
				if change == "append" {
					want = controller.ErrUnsafeMemoryResume
				}
				if !errors.Is(err, want) || h.runs.Load() != 0 || backend.restores != 1 {
					t.Fatalf("Resume = %v, runs=%d restores=%d", err, h.runs.Load(), backend.restores)
				}
				if change != "append" && !placement.IsJournalVerificationFailure(err) {
					t.Fatalf("lost trusted verification classification: %v", err)
				}
			})
		}
	}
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

package controller

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/counteragent"
)

type interruptedCounter struct {
	counteragent.Harness
	values      []string
	afterOutput bool
}

type interruptedCounterSink struct {
	api.EventSink
	h *interruptedCounter
}

func (s interruptedCounterSink) Output(ctx context.Context, value string) error {
	s.h.values = append(s.h.values, value)
	if s.h.afterOutput {
		if err := s.EventSink.Output(ctx, value); err != nil {
			return err
		}
	}
	return errors.New("interrupted after RAM mutation")
}

func (h *interruptedCounter) Run(ctx context.Context, start *api.Start, sink api.EventSink) error {
	return h.Harness.Run(ctx, start, interruptedCounterSink{EventSink: sink, h: h})
}

func TestResumeDoesNotRepeatMemoryMutation(t *testing.T) {
	for _, afterOutput := range []bool{false, true} {
		t.Run(map[bool]string{false: "before output", true: "after output"}[afterOutput], func(t *testing.T) {
			log := eventlog.AsStore(eventlog.New())
			c, err := New(log, nil, WithSessionUID("counter"))
			if err != nil {
				t.Fatal(err)
			}
			h := &interruptedCounter{afterOutput: afterOutput}
			if err := c.Exec(t.Context(), h, nil, 0); err == nil {
				t.Fatal("expected interruption")
			}
			before, err := log.Read(1)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				resumed, err := c.Resume(t.Context(), h)
				if resumed || !errors.Is(err, ErrUnsafeMemoryResume) {
					t.Fatalf("Resume = %v, %v", resumed, err)
				}
			}
			after, err := log.Read(1)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(h.values, []string{"1"}) {
				t.Fatalf("refusal changed journal or RAM: values=%v", h.values)
			}
		})
	}
}

func TestValidateResumeStateMemoryBoundaries(t *testing.T) {
	zero, one := int64(0), int64(1)
	start := api.Event{ExecutionID: "e", Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}}
	input := api.Event{Kind: api.EventInput, Message: api.TextMessage("user", "hi")}
	for _, tc := range []struct {
		name   string
		events []api.Event
		want   error
	}{
		{name: "empty"},
		{name: "lifecycle", events: []api.Event{{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}}},
		{name: "zero inputs", events: []api.Event{start}, want: ErrUnsafeMemoryResume},
		{name: "modern error", events: []api.Event{start, {ExecutionID: "e", Kind: api.EventError, Err: &api.Error{Description: "failed"}}}, want: ErrUnsafeMemoryResume},
		{name: "completed", events: []api.Event{start, {ExecutionID: "e", Kind: api.EventEnd}}},
		{name: "partial inputs", events: []api.Event{{ExecutionID: "e", Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &one}}}, want: ErrIncompleteInvocation},
		{name: "legacy pending", events: []api.Event{input}, want: ErrUnsafeMemoryResume},
		{name: "legacy end", events: []api.Event{input, {Kind: api.EventEnd}}},
		{name: "legacy error", events: []api.Event{input, {Kind: api.EventError, Err: &api.Error{Description: "failed"}}}},
		{name: "approval call only", events: gateEvents()[:2]},
		{name: "approval pending", events: gateEvents()[:3]},
		{name: "approval decided", events: gateEvents()[:4]},
		{name: "approval receipted", events: gateEvents()[:5], want: ErrUnsafeMemoryResume},
		{name: "approval completed", events: gateEvents()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desc := api.Descriptor{Capabilities: api.Capabilities{Resumability: api.ResumabilityRequiresMemorySnapshot}}
			err := ValidateResumeState(checkpointRecords(t, tc.events...), desc)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

type resumeDescriptorHarness struct {
	desc      api.Descriptor
	err       error
	describes int
	runs      int
}

func (h *resumeDescriptorHarness) Describe(context.Context) (api.Descriptor, error) {
	h.describes++
	return h.desc, h.err
}

func (h *resumeDescriptorHarness) Run(context.Context, *api.Start, api.EventSink) error {
	h.runs++
	return nil
}

func TestLegacyResumeRequiresResumabilityEvidence(t *testing.T) {
	for _, class := range []api.HarnessClass{api.HarnessClassMediated, api.HarnessClassUnmediated} {
		for _, terminal := range []api.EventKind{"", api.EventEnd, api.EventError} {
			t.Run(string(class)+"/"+string(terminal), func(t *testing.T) {
				input := api.Event{Kind: api.EventInput, Message: api.TextMessage("user", "increment")}
				events := []api.Event{input}
				if terminal != "" {
					events = append(events, api.Event{Kind: terminal})
				}
				log := gateLog(t, events...)
				c := mtController(t, log)
				h := &resumeDescriptorHarness{desc: api.Descriptor{HarnessClass: class, Capabilities: api.Capabilities{Resumability: api.ResumabilityRequiresMemorySnapshot}}}
				before, _ := log.Read(1)
				resumed, err := c.Resume(t.Context(), h)
				if terminal == "" {
					if !errors.Is(err, ErrUnsafeMemoryResume) || h.describes != 1 {
						t.Fatalf("Resume = %v, describes=%d", err, h.describes)
					}
				} else if err != nil || h.describes != 0 {
					t.Fatalf("no-op described harness: %v", err)
				}
				after, _ := log.Read(1)
				if resumed || h.runs != 0 || !reflect.DeepEqual(before, after) {
					t.Fatal("refusal/no-op performed work")
				}
			})
		}
	}
	t.Run("describe unavailable", func(t *testing.T) {
		log := gateLog(t, api.Event{Kind: api.EventInput, Message: api.TextMessage("user", "increment")})
		h := &resumeDescriptorHarness{err: errors.New("unavailable")}
		resumed, err := mtController(t, log).Resume(t.Context(), h)
		if resumed || !errors.Is(err, ErrHarnessDescribeFailed) || h.runs != 0 {
			t.Fatalf("Resume = %v, %v", resumed, err)
		}
	})
}

func TestResumePreflightPreservesEvidenceFailures(t *testing.T) {
	desc := api.Descriptor{Capabilities: api.Capabilities{Resumability: api.ResumabilityRequiresMemorySnapshot}}
	t.Run("tampered", func(t *testing.T) {
		records := checkpointRecords(t, gateEvents()[:4]...)
		records[len(records)-1].Hash = "tampered"
		if err := ValidateResumeState(records, desc); !errors.Is(err, ErrJournalTampered) {
			t.Fatalf("preflight = %v", err)
		}
	})
	t.Run("inherited gate", func(t *testing.T) {
		parent, child := gateLog(t, gateEvents()[:4]...), gateLog(t)
		if err := Fork(parent, child, 4); err != nil {
			t.Fatal(err)
		}
		records, err := child.Read(1)
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateResumeState(records, desc); !errors.Is(err, ErrInheritedToolIntent) {
			t.Fatalf("preflight = %v", err)
		}
	})
	t.Run("effect after decided gate", func(t *testing.T) {
		events := append([]api.Event(nil), gateEvents()[:4]...)
		events = append(events, api.Event{ExecutionID: events[0].ExecutionID, Kind: api.EventOutput, Message: api.TextMessage("assistant", "unexpected")})
		if err := ValidateResumeState(checkpointRecords(t, events...), desc); !errors.Is(err, ErrInvalidExecutionLog) {
			t.Fatalf("preflight = %v", err)
		}
	})
}

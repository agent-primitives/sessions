package placement

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestFailedResumeSourceMatchesTypedJournalValues(t *testing.T) {
	log := eventlog.New()
	fence := log.NewFence()
	call := api.ToolCall{ID: "c", Tool: "read", Args: map[string]any{"count": int(3)}}
	events := []api.Event{
		{Kind: api.EventToolCall, ToolCall: &call},
		{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleSuspend,
			Snapshot: &api.SnapshotRef{Local: "s", ExternalURI: "snapshot"}}},
	}
	for _, event := range events {
		if _, err := log.Append(log.Head(), fence, event); err != nil {
			t.Fatal(err)
		}
	}
	records := log.Read(1)
	source, ok := failedResumeReconcileSource(records, "s", api.RuntimeCapabilities{MemorySnapshot: true})
	if !ok || !sourceHeadsMatch(records, source.sourceHead, source.expectedHead) {
		t.Fatal("typed JSON value disabled unchanged reconciliation evidence")
	}
	_, evidence, err := source.read(eventlog.AsStore(log))
	if err != nil {
		t.Fatal(err)
	}
	records[0].Event.ToolCall.Args["count"] = int(4)
	journal := &reconcileChangingStore{Store: eventlog.AsStore(log), records: records}
	if err := evidence.requireUnchanged(journal); err == nil {
		t.Fatal("full reconciliation verification accepted changed typed JSON value")
	}
}

type reconcileChangingStore struct {
	eventlog.Store
	records []eventlog.Record
}

func (s *reconcileChangingStore) Read(from int64) ([]eventlog.Record, error) {
	var records []eventlog.Record
	for _, record := range s.records {
		if record.Seq >= from {
			records = append(records, record)
		}
	}
	return records, nil
}

func TestFailedResumeOverrideDoesNotReconcileAnotherBackendCheckpoint(t *testing.T) {
	log := eventlog.AsStore(eventlog.New())
	fence, err := log.NewFence()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(0, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{
		Kind: api.LifecycleSuspend, Snapshot: &api.SnapshotRef{Local: "s"},
	}}); err != nil {
		t.Fatal(err)
	}
	trace := new([]string)
	backend := snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}
	cause := errors.New("injected override dial failure")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return nil, nil, cause
	}))
	err = p.Resume(t.Context(), log, "s", func(c *resumeConfig) { c.override = true })
	if !errors.Is(err, cause) || backend.allocationBackend.snapshots != 0 {
		t.Fatalf("Resume = %v snapshots=%d, want override failure without compensation", err, backend.allocationBackend.snapshots)
	}
	if want := []string{"restore"}; !reflect.DeepEqual(*trace, want) {
		t.Fatalf("runtime calls = %v, want %v", *trace, want)
	}
}

func TestFailedResumeReconcilesExactRestoredIncarnation(t *testing.T) {
	log := eventlog.AsStore(eventlog.New())
	fence, err := log.NewFence()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(0, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{
		Kind: api.LifecycleSuspend, Snapshot: &api.SnapshotRef{Local: "s"},
	}}); err != nil {
		t.Fatal(err)
	}
	trace := new([]string)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	cause := errors.New("injected dial failure")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return nil, nil, cause
	}))
	err = p.Resume(t.Context(), log, "s")
	if !errors.Is(err, cause) || errors.Is(err, ErrComputeLeftRunning) {
		t.Fatalf("Resume = %v, want original error after reconciliation", err)
	}
	if got := backend.allocationBackend.lastSnapshotID; got != "resource-s" {
		t.Fatalf("Snapshot incarnation = %q, want restored %q", got, "resource-s")
	}
}

func TestFailedResumeRefusesSnapshotOwnedByRestoredResource(t *testing.T) {
	log := eventlog.AsStore(eventlog.New())
	fence, err := log.NewFence()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(0, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{
		Kind: api.LifecycleSuspend, Snapshot: &api.SnapshotRef{Local: "s"},
	}}); err != nil {
		t.Fatal(err)
	}
	trace := new([]string)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace}}}
	cause := errors.New("injected dial failure")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return nil, nil, cause
	}))
	records, err := log.Read(1)
	if err != nil {
		t.Fatal(err)
	}
	err = p.Resume(t.Context(), log, "s")
	if !errors.Is(err, cause) || errors.Is(err, ErrComputeLeftRunning) {
		t.Fatalf("Resume = %v, want original error after refusing mismatched snapshot ref", err)
	}
	after, err := log.Read(1)
	if err != nil || !reflect.DeepEqual(after, records) {
		t.Fatalf("mismatched snapshot ref changed journal: records=%v err=%v", after, err)
	}
}

type sharedSnapshotBackend struct{ snapshotBackend }

func (*sharedSnapshotBackend) CleanupKey() string                           { return "test-shared" }
func (*sharedSnapshotBackend) ReleaseSession(context.Context, string) error { return nil }

func TestFailedResumeDedicatedBackendRequiresPhysicalIdentity(t *testing.T) {
	log := eventlog.AsStore(eventlog.New())
	fence, err := log.NewFence()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(0, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{
		Kind: api.LifecycleSuspend, Snapshot: &api.SnapshotRef{Local: "s"},
	}}); err != nil {
		t.Fatal(err)
	}
	trace := new([]string)
	backend := &ownedBackend{allocationBackend: &allocationBackend{trace: trace}, key: "dedicated"}
	cause := errors.New("injected dial failure")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return nil, nil, cause
	}))
	err = p.Resume(t.Context(), log, "s")
	if !errors.Is(err, cause) || backend.snapshots != 0 {
		t.Fatalf("Resume = %v snapshots=%d, want no compensation without physical identity", err, backend.snapshots)
	}
}

func TestUntrackedResumeRetainsFenceBeforeDialFailure(t *testing.T) {
	base := eventlog.New()
	log := eventlog.AsStore(base)
	fence := base.NewFence()
	if _, err := base.Append(0, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{
		Kind: api.LifecycleSuspend, Snapshot: &api.SnapshotRef{Local: "s"},
	}}); err != nil {
		t.Fatal(err)
	}
	trace := new([]string)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	peerFence := int64(0)
	cause := errors.New("injected dial failure")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		peerFence = base.NewFence()
		return nil, nil, cause
	}))
	err := p.Resume(t.Context(), log, "s")
	if !errors.Is(err, cause) || backend.snapshots != 1 {
		t.Fatalf("Resume = %v snapshots=%d, want one capture rejected by the retained fence", err, backend.snapshots)
	}
	head := base.Head()
	if head != 1 {
		t.Fatalf("stale compensation changed head to %d", head)
	}
	if _, err := base.Append(head, peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
		t.Fatalf("peer append lost its retained fence: %v", err)
	}
}

func TestFailedResumeSourceAllowsOwnedLocalOnlyCheckpoint(t *testing.T) {
	log := eventlog.New()
	fence := log.NewFence()
	if _, err := log.Append(0, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{
		Kind: api.LifecycleSuspend, Snapshot: &api.SnapshotRef{Local: "s"},
	}}); err != nil {
		t.Fatal(err)
	}
	source, bound := failedResumeReconcileSource(log.Read(1), "s", api.RuntimeCapabilities{})
	if !bound || !source.canReconcile() {
		t.Fatalf("source = %+v bound=%t, want local-only checkpoint eligible", source, bound)
	}
}

func TestVerifyProtoRecordsPreservesCanonicalizationError(t *testing.T) {
	value, err := structpb.NewValue(math.NaN())
	if err != nil {
		t.Fatal(err)
	}
	records := []*v1.LogRecord{{Seq: 1, Event: &v1.Event{Kind: v1.EventKind_EVENT_TOOL_CALL,
		Body: &v1.Event_Tool{Tool: &v1.ToolCall{Args: &structpb.Struct{Fields: map[string]*structpb.Value{"nan": value}}}}}}}
	err = verifyProtoRecords(records)
	if err == nil || errors.Is(err, eventlog.ErrTampered) {
		t.Fatalf("verifyProtoRecords = %v, want non-tampering canonicalization error", err)
	}
}

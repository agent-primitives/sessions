package placement

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/sqlitelog"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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
	verified, err := source.readUnchanged(eventlog.AsStore(log))
	if err != nil {
		t.Fatalf("unchanged typed journal = %v", err)
	}
	wire, err := verified.encode()
	if err != nil {
		t.Fatal(err)
	}
	records[0].Event.ToolCall.Args["count"] = int(4)
	journal := &reconcileChangingStore{Store: eventlog.AsStore(log), records: records}
	if err := requireSameJournal(journal, wire); !IsJournalVerificationFailure(err) {
		t.Fatalf("changed typed JSON value = %v, want trusted refusal", err)
	}
}

type reconcileChangingStore struct {
	eventlog.Store
	records []eventlog.Record
}

type exactChangingStore struct {
	eventlog.Store
	records []*v1.LogRecord
}

func (s *exactChangingStore) ReadProto(from int64) ([]*v1.LogRecord, error) {
	var records []*v1.LogRecord
	for _, record := range s.records {
		if record.GetSeq() >= from {
			records = append(records, proto.Clone(record).(*v1.LogRecord))
		}
	}
	return records, nil
}

type resumeReadProbe struct {
	eventlog.Store
	afterDial bool
	tampered  bool
	peer      func()
}

// The probes keep the optional fence methods so that a test expecting no Snapshot fails if only their
// absence would have prevented it.
func (s *resumeReadProbe) CurrentFence() (int64, error) { return s.Store.(fenceClaimer).CurrentFence() }

func (s *resumeReadProbe) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	return s.Store.(fenceClaimer).NewFenceIfCurrent(expectedLastSeq, fence)
}

func (s *resumeReadProbe) Read(from int64) ([]eventlog.Record, error) {
	if s.afterDial && from == 1 {
		if s.peer != nil {
			peer := s.peer
			s.peer = nil
			peer()
		}
		records, err := s.Store.Read(from)
		if err == nil && s.tampered && len(records) > 0 {
			records[0].Hash = "tampered"
			s.tampered = false
		}
		return records, err
	}
	return s.Store.Read(from)
}

type appendProbe struct {
	eventlog.Store
	errorErr error
}

func (s *appendProbe) CurrentFence() (int64, error) { return s.Store.(fenceClaimer).CurrentFence() }

func (s *appendProbe) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	return s.Store.(fenceClaimer).NewFenceIfCurrent(expectedLastSeq, fence)
}

func (s *appendProbe) Append(head, fence int64, event api.Event) (eventlog.Record, error) {
	record, err := s.Store.Append(head, fence, event)
	if event.Kind == api.EventError {
		s.errorErr = err
	}
	return record, err
}

type failingResumeHarness struct {
	echoagent.Harness
	cause error
	onRun func()
	runs  int
}

func (h *failingResumeHarness) Run(context.Context, *api.Start, api.EventSink) error {
	h.runs++
	if h.onRun != nil {
		h.onRun()
	}
	return h.cause
}

func TestFailedResumeVerificationFailureDoesNotReconcile(t *testing.T) {
	base := eventlog.New()
	store := &resumeReadProbe{Store: eventlog.AsStore(base)}
	seedGuardJournal(t, store, "cold", "echo", "")
	trace := new([]string)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		store.afterDial, store.tampered = true, true
		return echoagent.Harness{}, func() error { return nil }, nil
	}))
	err := p.Resume(t.Context(), store, "s")
	if !errors.Is(err, controller.ErrJournalTampered) || !IsJournalVerificationFailure(err) || backend.snapshots != 0 {
		t.Fatalf("Resume=%v snapshots=%d, want trusted refusal without reconciliation", err, backend.snapshots)
	}
}

func TestFailedResumeHiddenFencedErrorAppendDoesNotReconcile(t *testing.T) {
	base := eventlog.New()
	store := &appendProbe{Store: eventlog.AsStore(base)}
	seedGuardJournal(t, store, "pending", "echo", "")
	trace := new([]string)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	cause := errors.New("harness failed")
	harness := &failingResumeHarness{cause: cause, onRun: func() { base.NewFence() }}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return harness, func() error { return nil }, nil
	}))
	err := p.Resume(t.Context(), store, "s")
	if !errors.Is(err, cause) || !errors.Is(err, ErrComputeLeftRunning) || !errors.Is(store.errorErr, eventlog.ErrFenced) || backend.snapshots != 0 {
		t.Fatalf("Resume=%v hidden append=%v snapshots=%d", err, store.errorErr, backend.snapshots)
	}
}

// A recovery that journaled its own ERROR left the session LIVE, so reconciliation records SUSPEND
// even though the runtime returns the ref of the checkpoint the Resume started from.
func TestFailedResumeAfterRecoveryRecordsSuspendForSameRef(t *testing.T) {
	base := eventlog.New()
	log := eventlog.AsStore(base)
	seedGuardJournal(t, log, "pending", "echo", "")
	before := base.Head()
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
	cause := errors.New("harness failed")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return &failingResumeHarness{cause: cause}, func() error { return nil }, nil
	}))
	if err := p.Resume(t.Context(), log, "s"); !errors.Is(err, cause) {
		t.Fatalf("Resume = %v, want the harness failure", err)
	}
	added := base.Read(before + 1)
	if len(added) != 2 || added[0].Event.Kind != api.EventError || !reflect.DeepEqual(added[1].Event, suspendEvent) {
		t.Fatalf("records after the failed Resume = %+v, want ERROR then SUSPEND", added)
	}
	if state := ownershipState(base.Read(1)); state != api.ComputeCold {
		t.Fatalf("journal records %v, want COLD", state)
	}
}

func TestFailedResumeControllerReadRejectsPeerMovementBeforeEffects(t *testing.T) {
	base := eventlog.New()
	store := &resumeReadProbe{Store: eventlog.AsStore(base)}
	seedGuardJournal(t, store, "cold", "echo", "")
	appendGuardEvents(t, store, turnStart("pending", "echo"))
	records, err := store.Read(1)
	if err != nil {
		t.Fatal(err)
	}
	source, bound := failedResumeReconcileSource(records, "s", api.RuntimeCapabilities{})
	if !bound || source.canReconcile() {
		t.Fatalf("source bound=%t reconcile=%t, want bound but compensation-ineligible", bound, source.canReconcile())
	}
	trace := new([]string)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	harness := &failingResumeHarness{}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		store.afterDial = true
		store.peer = func() {
			fence := base.NewFence()
			_, _ = base.Append(base.Head(), fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}})
		}
		return harness, func() error { return nil }, nil
	}))
	err = p.Resume(t.Context(), store, "s")
	if !errors.Is(err, eventlog.ErrConflict) || harness.runs != 0 || backend.snapshots != 0 {
		t.Fatalf("Resume=%v runs=%d snapshots=%d, want pre-effect conflict", err, harness.runs, backend.snapshots)
	}
}

// content_hash covers neither a record's fence nor its unknown protobuf fields. A fence changed since
// the source was read refuses the capture; either one changed during the capture refuses publication.
func TestFailedResumeEvidenceDetectsEnvelopeMutation(t *testing.T) {
	base := eventlog.New()
	seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
	records := base.Read(1)
	store := &exactChangingStore{Store: eventlog.AsStore(base)}
	for _, record := range records {
		store.records = append(store.records, eventlog.RecordToProto(record))
	}
	source, _ := failedResumeReconcileSource(records, "s", api.RuntimeCapabilities{})
	verified, err := source.readUnchanged(store)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := verified.encode()
	if err != nil {
		t.Fatal(err)
	}
	original := store.records[0]
	changeFence := func(record *v1.LogRecord) { record.Fence++ }
	addUnknown := func(record *v1.LogRecord) {
		unknown := protowire.AppendTag(nil, 99, protowire.VarintType)
		record.ProtoReflect().SetUnknown(protowire.AppendVarint(unknown, 1))
	}
	for name, mutate := range map[string]func(*v1.LogRecord){"fence": changeFence, "unknown field": addUnknown} {
		store.records[0] = proto.Clone(original).(*v1.LogRecord)
		mutate(store.records[0])
		if err := requireSameJournal(store, wire); !IsJournalVerificationFailure(err) {
			t.Fatalf("%s changed during capture = %v, want trusted refusal", name, err)
		}
	}
	store.records[0] = proto.Clone(original).(*v1.LogRecord)
	changeFence(store.records[0])
	if _, err := source.readUnchanged(store); !IsJournalVerificationFailure(err) {
		t.Fatalf("fence changed since the source read = %v, want trusted refusal", err)
	}

	store.records[0] = original
	if _, err := base.Append(base.Head(), base.NewFence(), suspendEvent); err != nil {
		t.Fatal(err)
	}
	store.records = append(store.records, eventlog.RecordToProto(base.Read(base.Head())[0]))
	if err := requireSameJournal(store, wire); !errors.Is(err, eventlog.ErrConflict) || IsJournalVerificationFailure(err) {
		t.Fatalf("peer append during capture = %v, want ordinary conflict", err)
	}
}

func TestFailedResumeSourceClassifiesSameSequenceHashChange(t *testing.T) {
	base := eventlog.New()
	seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
	records := base.Read(1)
	source, bound := failedResumeReconcileSource(records, "s", api.RuntimeCapabilities{})
	if !bound {
		t.Fatal("cold source was not bound")
	}
	changed := append([]eventlog.Record(nil), records...)
	changed[len(changed)-1].Hash = "changed"
	journal := &reconcileChangingStore{Store: eventlog.AsStore(base), records: changed}
	if err := source.bind(journal, changed); !IsJournalVerificationFailure(err) {
		t.Fatalf("bind = %v, want trusted journal-verification failure", err)
	}
	if err := source.requireUnchanged(journal); !IsJournalVerificationFailure(err) {
		t.Fatalf("requireUnchanged = %v, want trusted journal-verification failure", err)
	}

	fence := base.NewFence()
	if _, err := base.Append(base.Head(), fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
		t.Fatal(err)
	}
	if err := source.requireUnchanged(eventlog.AsStore(base)); !errors.Is(err, eventlog.ErrConflict) || IsJournalVerificationFailure(err) {
		t.Fatalf("advanced source = %v, want ordinary conflict", err)
	}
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
	if !errors.Is(err, cause) || backend.snapshots != 0 {
		t.Fatalf("Resume = %v snapshots=%d, want override failure without compensation", err, backend.snapshots)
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
	if got := backend.lastSnapshotID; got != "resource-s" {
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

func (*sharedSnapshotBackend) CleanupKey() string { return "test-shared" }
func (b *sharedSnapshotBackend) ReleaseSession(context.Context, string) error {
	*b.trace = append(*b.trace, "release")
	return nil
}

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
	if !errors.Is(err, cause) || backend.snapshots != 0 {
		t.Fatalf("Resume = %v snapshots=%d, want no capture once a peer has fenced", err, backend.snapshots)
	}
	head := base.Head()
	if head != 1 {
		t.Fatalf("stale compensation changed head to %d", head)
	}
	if _, err := base.Append(head, peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
		t.Fatalf("peer append lost its retained fence: %v", err)
	}
}

// Closing a parked approval leaves the stored compute_state LIVE (SES-8) although no compute ran. A
// failed Resume that suspends the compute again must record SUSPEND then, even for a repeated ref, and
// only then have nothing to add on the next failure.
func TestFailedResumeAfterClosedApprovalRecordsCold(t *testing.T) {
	store, err := sqlitelog.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	log := store.Session("s")
	cause := errors.New("injected dial failure")
	parked := false
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		if parked {
			return nil, nil, cause
		}
		return approvalHarness{}, func() error { return nil }, nil
	}))
	var park *api.ApprovalParkedError
	if _, err := p.Exec(t.Context(), log, "s", []api.Message{*api.TextMessage("user", "hi")}, 0); !errors.As(err, &park) {
		t.Fatalf("Exec = %v, want a park", err)
	}
	parked = true
	if _, _, err := controller.CloseApproval(log, park.Ref, api.CallerIdentity{}); err != nil {
		t.Fatal(err)
	}
	stored := func() (api.ComputeState, int64) {
		info, err := store.SessionInfo("s")
		if err != nil {
			t.Fatal(err)
		}
		return info.ComputeState, info.LastSeq
	}
	state, before := stored()
	if state != api.ComputeLive {
		t.Fatalf("compute_state after the close = %v, want the LIVE this test starts from", state)
	}
	for attempt := range 2 {
		snapshots := backend.snapshots
		if err := p.Resume(t.Context(), log, "s"); !errors.Is(err, cause) || backend.snapshots != snapshots+1 {
			t.Fatalf("Resume %d = %v snapshots=%d, want the dial failure after a capture", attempt, err, backend.snapshots-snapshots)
		}
		if state, head := stored(); state != api.ComputeCold || head != before+1 {
			t.Fatalf("after Resume %d compute_state=%v head=%d, want COLD with one SUSPEND after %d", attempt, state, head, before)
		}
	}
}

type snapshotHookBackend struct {
	sharedSnapshotBackend
	onSnapshot func()
}

func (b *snapshotHookBackend) Snapshot(ctx context.Context, inc api.Incarnation, kind api.SnapshotKind) (api.SnapshotRef, error) {
	ref, err := b.sharedSnapshotBackend.Snapshot(ctx, inc, kind)
	b.onSnapshot()
	return ref, err
}

// A runtime that repeats its ref needs no new SUSPEND only if nothing changed during the capture. A
// peer that wrote or fenced meanwhile leaves cold compute the journal does not describe, which must be
// logged as unreconciled although there was no append to refuse.
func TestFailedResumeRepeatedRefStillChecksPeerDuringCapture(t *testing.T) {
	for name, tc := range map[string]struct {
		peer func(*eventlog.Log) error
		warn bool
	}{
		"unchanged": {peer: func(*eventlog.Log) error { return nil }},
		"peer fence": {warn: true, peer: func(log *eventlog.Log) error {
			log.NewFence()
			return nil
		}},
		"peer resume": {warn: true, peer: func(log *eventlog.Log) error {
			_, err := log.Append(log.Head(), log.NewFence(), api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}})
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			base := eventlog.New()
			seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
			var want []eventlog.Record
			backend := &snapshotHookBackend{
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}},
				onSnapshot: func() {
					if err := tc.peer(base); err != nil {
						t.Error(err)
					}
					want = base.Read(1)
				},
			}
			cause := errors.New("injected dial failure")
			var logs bytes.Buffer
			p := New(backend, echoagent.Model, WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
				WithDialer(func(api.Incarnation) (api.Harness, func() error, error) { return nil, nil, cause }))
			if err := p.Resume(t.Context(), eventlog.AsStore(base), "s"); !errors.Is(err, cause) || backend.snapshots != 1 {
				t.Fatalf("Resume = %v snapshots=%d, want the dial failure after one capture", err, backend.snapshots)
			}
			if got := strings.Contains(logs.String(), "could not record SUSPEND"); got != tc.warn {
				t.Fatalf("unreconciled warning = %t, want %t; logs:\n%s", got, tc.warn, logs.String())
			}
			if got := base.Read(1); !reflect.DeepEqual(got, want) {
				t.Fatalf("reconciliation changed the journal: %+v", got)
			}
		})
	}
}

// A Store without the optional fence methods cannot show who holds the compute, so a failed Resume
// captures nothing. It must not mint for a capture it will not take either: a peer would be fenced out.
func TestFailedResumeUnverifiableFenceDoesNotReconcile(t *testing.T) {
	base := eventlog.New()
	log := struct{ eventlog.Store }{eventlog.AsStore(base)}
	seedGuardJournal(t, log, "cold", "echo", "")
	before := base.Read(1)
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
	cause := errors.New("injected dial failure")
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return nil, nil, cause
	}))
	if err := p.Resume(t.Context(), log, "s"); !errors.Is(err, cause) || backend.snapshots != 0 || !reflect.DeepEqual(base.Read(1), before) {
		t.Fatalf("Resume = %v snapshots=%d, want the failure alone", err, backend.snapshots)
	}
	if next, want := base.NewFence(), before[len(before)-1].Fence+1; next != want {
		t.Fatalf("next fence = %d, want %d: the failed dial minted one", next, want)
	}
}

type restoreHookBackend struct {
	sharedSnapshotBackend
	onRestore func()
}

func (b *restoreHookBackend) Restore(ctx context.Context, ref api.SnapshotRef) (api.Incarnation, error) {
	in, err := b.sharedSnapshotBackend.Restore(ctx, ref)
	b.onRestore()
	return in, err
}

// A peer that fences while this Resume restores may own the compute, so a later failure captures
// nothing. If this Resume never reaches its turn, the peer's fence stays current too.
func TestFailedResumeDoesNotReconcileAfterPeerFenceDuringRestore(t *testing.T) {
	for name, tc := range map[string]struct {
		live, checked, runs bool
		peerFence           bool
		want                int
	}{
		"no peer":                            {want: 1},
		"dial fails":                         {peerFence: true},
		"dial fails, checked":                {peerFence: true, checked: true},
		"turn fails":                         {peerFence: true, runs: true},
		"turn fails, checked":                {peerFence: true, runs: true, checked: true},
		"turn fails, live harness":           {peerFence: true, runs: true, live: true},
		"turn fails, live harness, no peer":  {runs: true, live: true, want: 1},
		"dial fails after an unused fence":   {want: 1},
		"checked dial fails without a peer":  {checked: true, want: 1},
		"checked turn fails without a peer":  {checked: true, runs: true, want: 1},
		"checked live turn fails, with peer": {peerFence: true, checked: true, runs: true, live: true},
	} {
		t.Run(name, func(t *testing.T) {
			base := eventlog.New()
			log := eventlog.AsStore(base)
			state := "cold"
			if tc.runs {
				state = "pending"
			}
			seedGuardJournal(t, log, state, "echo", "")
			if name == "dial fails after an unused fence" {
				base.NewFence()
			}
			head := base.Head()
			peerFence := int64(0)
			backend := &restoreHookBackend{
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s", live: tc.live}}},
				onRestore: func() {
					if tc.peerFence {
						peerFence = base.NewFence()
					}
				},
			}
			cause := errors.New("injected failure")
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				if tc.runs {
					return &failingResumeHarness{cause: cause}, func() error { return nil }, nil
				}
				return nil, nil, cause
			}))
			var opts []ResumeOption
			if tc.checked {
				opts = append(opts, func(c *resumeConfig) { c.expectedLastSeq = &head })
			}
			if err := p.Resume(t.Context(), log, "s", opts...); !errors.Is(err, cause) || backend.snapshots != tc.want {
				t.Fatalf("Resume = %v snapshots=%d, want the injected failure and %d", err, backend.snapshots, tc.want)
			}
			if tc.peerFence && !tc.runs {
				if _, err := base.Append(head, peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
					t.Fatalf("peer append after the failed dial = %v, want its fence still current", err)
				}
			}
		})
	}
}

// A Resume that gave up its claim to a peer's fence still supersedes that peer once it reaches its own
// turn, as any later Resume does, and commits.
func TestResumeCommitsAfterPeerFenceDuringRestore(t *testing.T) {
	for name, tc := range map[string]struct{ live, checked bool }{
		"ordinary": {}, "checked": {checked: true}, "live harness": {live: true}, "checked live harness": {live: true, checked: true},
	} {
		t.Run(name, func(t *testing.T) {
			base := eventlog.New()
			seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
			head := base.Head()
			peerFence := int64(0)
			backend := &restoreHookBackend{
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s", live: tc.live}}},
				onRestore:             func() { peerFence = base.NewFence() },
			}
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				return echoagent.Harness{}, func() error { return nil }, nil
			}))
			var opts []ResumeOption
			if tc.checked {
				opts = append(opts, func(c *resumeConfig) { c.expectedLastSeq = &head })
			}
			if err := p.Resume(t.Context(), eventlog.AsStore(base), "s", opts...); err != nil || backend.snapshots != 0 {
				t.Fatalf("Resume = %v snapshots=%d, want success", err, backend.snapshots)
			}
			added := base.Read(head + 1)
			if len(added) != 1 || added[0].Event.Kind != api.EventLifecycle || added[0].Event.Lifecycle.Kind != api.LifecycleResume || added[0].Fence <= peerFence {
				t.Fatalf("records = %+v, want RESUME under a fence newer than the peer's %d", added, peerFence)
			}
		})
	}
}

type writableHook struct {
	fenceHookStore
	onCheck func()
}

func (s *writableHook) CheckWritable() error {
	if hook := s.onCheck; hook != nil {
		s.onCheck = nil
		hook()
	}
	return nil
}

// A peer that fences while this Resume dials, or while it then checks its source, has superseded the
// fence claimed after Restore. This one must stop before recovery: a turn cut after its MODEL_CALL
// calls the model again without appending first, for a result that can then not be recorded.
func TestResumeSupersededAfterClaimCallsNoModel(t *testing.T) {
	for _, when := range []string{"never", "during the dial", "during the source check"} {
		t.Run("peer fences "+when, func(t *testing.T) {
			peerFences := when != "never"
			modelCalls, peerFence := 0, int64(0)
			backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
			var onDial func()
			p := New(backend, func(ctx context.Context, req api.ModelRequest) (api.ModelResponse, error) {
				modelCalls++
				return echoagent.Model(ctx, req)
			}, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				if onDial != nil {
					onDial()
				}
				return echoagent.Harness{}, func() error { return nil }, nil
			}))
			whole, base := eventlog.New(), eventlog.New()
			if _, err := p.Exec(t.Context(), eventlog.AsStore(whole), "s", []api.Message{*api.TextMessage("user", "hi")}, 0); err != nil {
				t.Fatal(err)
			}
			cut := whole.Read(1)[:3]
			if cut[2].Event.Kind != api.EventModelCall {
				t.Fatalf("record 3 = %v, want MODEL_CALL", cut[2].Event.Kind)
			}
			fence := base.NewFence()
			for _, event := range []api.Event{cut[0].Event, cut[1].Event, cut[2].Event, suspendEvent} {
				if _, err := base.Append(base.Head(), fence, event); err != nil {
					t.Fatal(err)
				}
			}
			before := base.Read(1)
			modelCalls = 0
			log := &writableHook{fenceHookStore: fenceHookStore{Store: eventlog.AsStore(base)}}
			fencePeer := func() { peerFence = base.NewFence() }
			switch when {
			case "during the dial":
				onDial = fencePeer
			case "during the source check":
				onDial = func() { log.onCheck = fencePeer }
			}
			err := p.Resume(t.Context(), log, "s")
			if !peerFences {
				if err != nil || modelCalls != 1 {
					t.Fatalf("Resume = %v model calls=%d, want the cut call re-driven once", err, modelCalls)
				}
				return
			}
			if !errors.Is(err, eventlog.ErrFenced) || modelCalls != 0 || backend.snapshots != 0 {
				t.Fatalf("Resume = %v model calls=%d snapshots=%d, want ErrFenced alone", err, modelCalls, backend.snapshots)
			}
			if !reflect.DeepEqual(base.Read(1), before) {
				t.Fatal("superseded Resume changed the journal")
			}
			if _, err := base.Append(base.Head(), peerFence, suspendEvent); err != nil {
				t.Fatalf("peer append = %v, want its fence still current", err)
			}
		})
	}
}

// A peer that fences and writes while this Resume checks its claim is reported as the conflict it is,
// not as a bare fence.
func TestResumeReportsPeerWriteBeforePeerFence(t *testing.T) {
	base := eventlog.New()
	seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
	head, reads := base.Head(), 0
	log := &fenceHookStore{Store: eventlog.AsStore(base), beforeRead: func() {
		if reads++; reads != 2 { // the first read is before Restore, the second checks the claim after the dial
			return
		}
		if _, err := base.Append(head, base.NewFence(), suspendEvent); err != nil {
			t.Error(err)
		}
	}}
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return echoagent.Harness{}, func() error { return nil }, nil
	}))
	err := p.Resume(t.Context(), log, "s")
	if !errors.Is(err, eventlog.ErrConflict) || errors.Is(err, eventlog.ErrFenced) || reads != 2 || backend.snapshots != 0 {
		t.Fatalf("Resume = %v fence reads=%d snapshots=%d, want ErrConflict alone", err, reads, backend.snapshots)
	}
}

type sourceFaultStore struct {
	fenceHookStore
	readErr, writableErr error // readErr fails only the next Read
	changeHash           bool  // the next Read returns another hash for the last record
	corrupt              bool  // every Read returns other content for record 2, under its stored hash
}

func (s *sourceFaultStore) Read(from int64) ([]eventlog.Record, error) {
	if err := s.readErr; err != nil {
		s.readErr = nil
		return nil, err
	}
	records, err := s.fenceHookStore.Read(from)
	if s.changeHash && len(records) > 0 {
		s.changeHash = false
		records[len(records)-1].Hash = "changed"
	}
	if s.corrupt && from <= 2 {
		records[2-from].Event.Message = api.TextMessage("user", "corrupted")
	}
	return records, err
}

func (s *sourceFaultStore) CheckWritable() error { return s.writableErr }

// Once a peer's fence is seen, a source check that fails to read does not hide it, a deletion is
// reported instead, and so is a source that fails verification. Every outcome keeps the compute from
// being released, since the peer may be using it.
func TestResumeReportsPeerFenceWithSourceFault(t *testing.T) {
	for name, tc := range map[string]struct {
		fault        func(*sourceFaultStore)
		want         error
		verification bool
	}{
		"read fails":             {want: eventlog.ErrFenced, fault: func(s *sourceFaultStore) { s.readErr = errors.New("injected read failure") }},
		"older record corrupted": {want: controller.ErrJournalTampered, verification: true, fault: func(s *sourceFaultStore) { s.corrupt = true }},
		"source changed":         {want: controller.ErrJournalTampered, verification: true, fault: func(s *sourceFaultStore) { s.changeHash = true }},
		"session deleted":        {want: eventlog.ErrDeleted, fault: func(s *sourceFaultStore) { s.writableErr = eventlog.ErrDeleted }},
	} {
		t.Run(name, func(t *testing.T) {
			base := eventlog.New()
			seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
			reads, log := 0, &sourceFaultStore{fenceHookStore: fenceHookStore{Store: eventlog.AsStore(base)}}
			log.beforeRead = func() {
				if reads++; reads == 2 { // the check after the dial
					base.NewFence()
					tc.fault(log)
				}
			}
			backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				return echoagent.Harness{}, func() error { return nil }, nil
			}))
			err := p.Resume(t.Context(), log, "s")
			if !errors.Is(err, tc.want) || !errors.Is(err, ErrComputeLeftRunning) || IsJournalVerificationFailure(err) != tc.verification {
				t.Fatalf("Resume = %v, want %v (verification failure %t) with the compute reported, not released", err, tc.want, tc.verification)
			}
		})
	}
}

// deletedInRecheckLog is a SQLite journal whose session is deleted between the recheck's writable check
// and its read, once a peer's fence has been seen.
type deletedInRecheckLog struct {
	*sqlitelog.Log
	fenceReads           int
	fencePeer, deleteNow func()
	beforeRead           func()
}

func (l *deletedInRecheckLog) CurrentFence() (int64, error) {
	if l.fenceReads++; l.fenceReads == 2 { // the check after the dial
		l.fencePeer()
		l.beforeRead = l.deleteNow
	}
	return l.Log.CurrentFence()
}

func (l *deletedInRecheckLog) ReadProto(from int64) ([]*v1.LogRecord, error) {
	if hook := l.beforeRead; hook != nil {
		l.beforeRead = nil
		hook()
	}
	return l.Log.ReadProto(from)
}

// A deletion advances the head too, so the recheck that meets one halfway sees a moved journal. It must
// still report the deletion, which is final, and not a conflict the caller would retry.
func TestResumeReportsDeletionDuringLostFenceRecheck(t *testing.T) {
	store, err := sqlitelog.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	base := store.Session("s")
	seedGuardJournal(t, base, "cold", "echo", "")
	deleted := false
	log := &deletedInRecheckLog{Log: base,
		fencePeer: func() {
			if _, err := base.NewFence(); err != nil {
				t.Error(err)
			}
		},
		deleteNow: func() {
			deleted = true
			if _, err := store.DeleteSession(t.Context(), "s"); err != nil {
				t.Error(err)
			}
		}}
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return echoagent.Harness{}, func() error { return nil }, nil
	}))
	err = p.Resume(t.Context(), log, "s")
	if !deleted || !errors.Is(err, eventlog.ErrDeleted) || errors.Is(err, eventlog.ErrConflict) || !errors.Is(err, ErrComputeLeftRunning) {
		t.Fatalf("Resume = %v deleted=%t, want ErrDeleted with the compute reported", err, deleted)
	}
}

// fenceFaultStore fails one numbered fence read, or all of them from there on, one numbered fence
// mint, the RESUME append, or the head read once a peer has fenced during the dial.
type fenceFaultStore struct {
	eventlog.Store
	failRead, failReadsFrom, failMint int
	failResume, failHead              bool
	reads, mints                      int
	headErr, err                      error
	onFailedMint                      func()
}

func (s *fenceFaultStore) CurrentFence() (int64, error) {
	if s.reads++; s.reads == s.failRead || s.failReadsFrom > 0 && s.reads >= s.failReadsFrom {
		return 0, s.err
	}
	return s.Store.(fenceClaimer).CurrentFence()
}

func (s *fenceFaultStore) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	if s.mints++; s.mints == s.failMint {
		if s.onFailedMint != nil {
			s.onFailedMint()
		}
		return fence + 1, s.err // the token it proposed, as a store whose commit failed can return
	}
	return s.Store.(fenceClaimer).NewFenceIfCurrent(expectedLastSeq, fence)
}

func (s *fenceFaultStore) Head() (int64, error) {
	if s.headErr != nil {
		return 0, s.headErr
	}
	return s.Store.Head()
}

func (s *fenceFaultStore) Append(head, fence int64, event api.Event) (eventlog.Record, error) {
	if s.failResume && event.Kind == api.EventLifecycle && event.Lifecycle.Kind == api.LifecycleResume {
		return eventlog.Record{}, s.err
	}
	return s.Store.Append(head, fence, event)
}

// The compute guard releases compute nobody owns. A peer that has only fenced shows in no record, so
// the guard first rereads the fence: unless it is still the last one this Resume read or minted, the
// compute is reported instead, whatever error the Resume itself failed with.
func TestFailedResumeRereadsFenceBeforeRelease(t *testing.T) {
	storage, dial, turn := errors.New("injected storage failure"), errors.New("injected dial failure"), errors.New("injected turn failure")
	const fenced, unknown = "another writer fenced the session", "the session's fence could not be read"
	for name, tc := range map[string]struct {
		live, override, unbound                   bool
		peerRestore, peerDial, peerMint, peerTurn bool
		dialFails, snapshotFails                  bool
		log                                       fenceFaultStore
		cause                                     error
		cleanup                                   string // "" when the compute is released
	}{
		"claim refused, then the dial fails":         {peerRestore: true, dialFails: true, cause: dial, cleanup: fenced},
		"live harness, then the dial fails":          {live: true, peerRestore: true, dialFails: true, cause: dial, cleanup: fenced},
		"peer fences during a dial that fails":       {peerDial: true, dialFails: true, cause: dial, cleanup: fenced},
		"peer fenced, then the fence check fails":    {peerDial: true, log: fenceFaultStore{failRead: 2}, cause: storage, cleanup: fenced},
		"peer fenced, then the source check fails":   {peerDial: true, log: fenceFaultStore{failHead: true}, cause: storage, cleanup: fenced},
		"peer fences during a turn that hides it":    {peerTurn: true, cause: turn, cleanup: fenced},
		"fence unreadable since the check":           {log: fenceFaultStore{failReadsFrom: 2}, cause: storage, cleanup: unknown},
		"fence unreadable since the dial failed":     {dialFails: true, log: fenceFaultStore{failReadsFrom: 2}, cause: dial, cleanup: unknown},
		"claim fails and the fence stays unreadable": {log: fenceFaultStore{failMint: 1, failReadsFrom: 2}, cause: storage, cleanup: unknown},

		"override, then the dial fails":           {override: true, peerRestore: true, dialFails: true, cause: dial, cleanup: fenced},
		"override, peer fences as the mint fails": {override: true, peerMint: true, log: fenceFaultStore{failMint: 1}, cause: storage, cleanup: fenced},
		"no checkpoint, then the dial fails":      {unbound: true, peerRestore: true, dialFails: true, cause: dial, cleanup: fenced},

		"override mint fails without a peer":       {override: true, log: fenceFaultStore{failMint: 1}, cause: storage},
		"no checkpoint, dial fails without a peer": {unbound: true, dialFails: true, cause: dial},
		"one fence check fails without a peer":     {log: fenceFaultStore{failRead: 2}, cause: storage},
		"claim fails without a peer":               {log: fenceFaultStore{failMint: 1}, cause: storage},
		"capture fails under its own fence":        {dialFails: true, snapshotFails: true, cause: dial},
		"append fails after superseding the peer":  {peerRestore: true, log: fenceFaultStore{failResume: true}, cause: storage},
	} {
		t.Run(name, func(t *testing.T) {
			base := eventlog.New()
			state := "cold"
			if tc.peerTurn {
				state = "pending"
			}
			if tc.unbound {
				state = "none"
			}
			seedGuardJournal(t, eventlog.AsStore(base), state, "echo", "")
			log := tc.log
			log.Store, log.err = eventlog.AsStore(base), storage
			if tc.peerMint {
				log.onFailedMint = func() { base.NewFence() }
			}
			trace := new([]string)
			backend := &restoreHookBackend{
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s", live: tc.live}}},
				onRestore: func() {
					if tc.peerRestore {
						base.NewFence()
					}
				},
			}
			var runtime Backend = backend
			if tc.snapshotFails {
				runtime = snapshotFailBackend{backend}
			}
			p := New(runtime, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				if tc.peerDial {
					base.NewFence()
				}
				if tc.log.failHead {
					log.headErr = storage
				}
				switch {
				case tc.dialFails:
					return nil, nil, dial
				case tc.peerTurn:
					return &failingResumeHarness{cause: turn, onRun: func() { base.NewFence() }}, func() error { return nil }, nil
				}
				return echoagent.Harness{}, func() error { return nil }, nil
			}))
			err := p.Resume(t.Context(), &log, "s", func(c *resumeConfig) { c.override = tc.override })
			if !errors.Is(err, tc.cause) || errors.Is(err, eventlog.ErrFenced) {
				t.Fatalf("Resume = %v, want its own failure %v", err, tc.cause)
			}
			released := slices.Contains(*trace, "release")
			var left *ComputeLeftRunningError
			if tc.cleanup == "" {
				if !released || errors.As(err, &left) {
					t.Fatalf("Resume = %v released=%t, want the compute released", err, released)
				}
				return
			}
			if released || !errors.As(err, &left) || !strings.Contains(left.Cleanup.Error(), tc.cleanup) {
				t.Fatalf("Resume = %v released=%t, want the compute reported: %s", err, released, tc.cleanup)
			}
		})
	}
}

// The fence read before Restore admits the Resume: when it fails there is no compute to release or
// report, with or without an owned checkpoint.
func TestResumeFailedFenceReadBeforeRestoreRestoresNothing(t *testing.T) {
	for _, state := range []string{"none", "cold"} {
		t.Run(state, func(t *testing.T) {
			storage, trace := errors.New("injected storage failure"), new([]string)
			log := &fenceFaultStore{Store: eventlog.AsStore(eventlog.New()), failRead: 1, err: storage}
			seedGuardJournal(t, log, state, "echo", "")
			backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
			err := New(backend, echoagent.Model).Resume(t.Context(), log, "s")
			if !errors.Is(err, storage) || errors.Is(err, ErrComputeLeftRunning) || len(*trace) != 0 {
				t.Fatalf("Resume = %v runtime calls=%v, want the read's error alone", err, *trace)
			}
		})
	}
}

// A peer that restored and fenced before this Resume started, and has written nothing yet, is not
// superseded until this one mints. If it fails before that, the unchanged fence is still the peer's, so
// the compute is reported, not released. A fence whose holder wrote the last record is no such sign.
func TestFailedResumeKeepsComputeOfPeerThatFencedBefore(t *testing.T) {
	injected := errors.New("injected failure")
	for name, tc := range map[string]struct {
		state                   string
		live, override, checked bool
		appendFails             bool // the dial succeeds and the RESUME append fails
		peer, released          bool
	}{
		"no checkpoint":                  {state: "none", peer: true},
		"override":                       {state: "cold", override: true, peer: true},
		"live harness":                   {state: "cold", live: true, peer: true},
		"superseded by the early fence":  {state: "none", checked: true, peer: true, released: true},
		"superseded by the turn's fence": {state: "none", appendFails: true, peer: true, released: true},
		"superseded by the claim":        {state: "cold", peer: true, released: true},

		"no checkpoint, no peer": {state: "none", released: true},
		"override, no peer":      {state: "cold", override: true, released: true},
		"live harness, no peer":  {state: "cold", live: true, released: true},
	} {
		t.Run(name, func(t *testing.T) {
			base, trace := eventlog.New(), new([]string)
			seedGuardJournal(t, eventlog.AsStore(base), tc.state, "echo", "")
			head, peerFence := base.Head(), int64(0)
			if tc.peer {
				peerFence = base.NewFence()
			}
			// Snapshot fails, so that a Resume that could suspend the compute again falls back to the guard.
			backend := snapshotFailBackend{&restoreHookBackend{onRestore: func() {},
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s", live: tc.live}}}}}
			log := &fenceFaultStore{Store: eventlog.AsStore(base), failResume: tc.appendFails, err: injected}
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				if tc.appendFails {
					return echoagent.Harness{}, func() error { return nil }, nil
				}
				return nil, nil, injected
			}))
			err := p.Resume(t.Context(), log, "s", func(c *resumeConfig) {
				c.override = tc.override
				if tc.checked {
					c.expectedLastSeq = &head
				}
			})
			if released := slices.Contains(*trace, "release"); !errors.Is(err, injected) || released != tc.released || errors.Is(err, ErrComputeLeftRunning) == tc.released {
				t.Fatalf("Resume = %v released=%t, want the injected failure and released=%t", err, released, tc.released)
			}
			if tc.peer && !tc.released {
				if _, err := base.Append(head, peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
					t.Fatalf("peer append = %v, want it to finish on the compute it kept", err)
				}
			}
		})
	}
}

// refencedStore returns another fence for the last record on one numbered whole-journal read. The chain
// does not cover fences, so such a journal still verifies.
type refencedStore struct {
	fenceHookStore
	reads, at int
	fence     int64
}

func (s *refencedStore) Read(from int64) ([]eventlog.Record, error) {
	records, err := s.fenceHookStore.Read(from)
	if from != 1 || len(records) == 0 {
		return records, err
	}
	if s.reads++; s.at == 0 || s.reads <= s.at {
		records[len(records)-1].Fence = s.fence
	}
	return records, err
}

// Whether a fence was written under is read from the last record. If that record's fence differs between
// the read before Restore and the one after the failure, neither proves that the holder is done.
func TestFailedResumeKeepsComputeWhenRecordFenceChanges(t *testing.T) {
	base, trace := eventlog.New(), new([]string)
	seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
	log := &refencedStore{fenceHookStore: fenceHookStore{Store: eventlog.AsStore(base)}, fence: base.NewFence()}
	injected := errors.New("injected dial failure")
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		log.at = log.reads // later reads return the stored fence again
		return nil, nil, injected
	}))
	err := p.Resume(t.Context(), log, "s", func(c *resumeConfig) { c.override = true })
	if !errors.Is(err, injected) || !errors.Is(err, ErrComputeLeftRunning) || slices.Contains(*trace, "release") {
		t.Fatalf("Resume = %v runtime calls=%v, want the compute reported, not released", err, *trace)
	}
}

type mintThenHeadFaultStore struct {
	fenceFaultStore
	mints int
}

func (s *mintThenHeadFaultStore) NewFence() (int64, error) {
	fence, err := s.Store.NewFence()
	if s.mints++; s.mints == 2 { // the turn's own fence; the first is the early one before Restore
		s.headErr = s.err
	}
	return fence, err
}

// A cursor-checked Resume that mints the turn's fence and then cannot read the head still knows that
// fence as its own, so its compute is released.
func TestFailedResumeKnowsItsOwnFenceAfterFailedHeadRead(t *testing.T) {
	storage, trace, zero := errors.New("injected head failure"), new([]string), int64(0)
	log := &mintThenHeadFaultStore{fenceFaultStore: fenceFaultStore{Store: eventlog.AsStore(eventlog.New()), err: storage}}
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: trace, snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return echoagent.Harness{}, func() error { return nil }, nil
	}))
	err := p.Resume(t.Context(), log, "s", func(c *resumeConfig) { c.expectedLastSeq = &zero })
	if !errors.Is(err, storage) || errors.Is(err, ErrComputeLeftRunning) || log.mints != 2 || !slices.Contains(*trace, "release") {
		t.Fatalf("Resume = %v mints=%d trace=%v, want the head failure and the compute released", err, log.mints, *trace)
	}
}

type snapshotFailBackend struct{ *restoreHookBackend }

func (snapshotFailBackend) Snapshot(context.Context, api.Incarnation, api.SnapshotKind) (api.SnapshotRef, error) {
	return api.SnapshotRef{}, errors.New("injected snapshot failure")
}

type resumeAppendHook struct {
	fenceHookStore
	beforeResume func()
}

func (s *resumeAppendHook) Append(head, fence int64, event api.Event) (eventlog.Record, error) {
	if event.Kind == api.EventLifecycle && event.Lifecycle.Kind == api.LifecycleResume {
		s.beforeResume()
	}
	return s.fenceHookStore.Append(head, fence, event)
}

// A peer that commits after the last source check is refused by the RESUME append itself.
func TestResumeAppendRefusesPeerAfterSourceCheck(t *testing.T) {
	base := eventlog.New()
	seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
	head := base.Head()
	log := &resumeAppendHook{fenceHookStore: fenceHookStore{Store: eventlog.AsStore(base)}, beforeResume: func() {
		if _, err := base.Append(head, base.NewFence(), suspendEvent); err != nil {
			t.Error(err)
		}
	}}
	backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
	p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		return echoagent.Harness{}, func() error { return nil }, nil
	}))
	if err := p.Resume(t.Context(), log, "s"); !errors.Is(err, eventlog.ErrConflict) || backend.snapshots != 0 || base.Head() != head+1 {
		t.Fatalf("Resume = %v snapshots=%d head=%d, want ErrConflict and only the peer's record", err, backend.snapshots, base.Head())
	}
}

// Every path that restored this session's own checkpoint refuses a moved journal before it mints the
// turn's fence, whether or not it could have claimed one after Restore.
func TestRefusedResumeLeavesPeerFenceCurrent(t *testing.T) {
	for name, tc := range map[string]struct{ live, checked, plain, override bool }{
		"ordinary":                   {},
		"checked":                    {checked: true},
		"live harness":               {live: true},
		"checked live harness":       {live: true, checked: true},
		"no conditional mint":        {plain: true},
		"checked, no conditional":    {plain: true, checked: true},
		"override":                   {override: true},
		"live, no conditional mint":  {live: true, plain: true},
		"checked override":           {override: true, checked: true},
		"checked live, no condition": {live: true, checked: true, plain: true},
	} {
		t.Run(name, func(t *testing.T) {
			base := eventlog.New()
			log := eventlog.AsStore(base)
			seedGuardJournal(t, log, "cold", "echo", "")
			if tc.plain {
				log = struct{ eventlog.Store }{log}
			}
			head, peerFence := base.Head(), int64(0)
			backend := &restoreHookBackend{
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s", live: tc.live}}},
				onRestore: func() {
					peerFence = base.NewFence()
					if _, err := base.Append(head, peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
						t.Error(err)
					}
				},
			}
			harness := &failingResumeHarness{cause: errors.New("must not run")}
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				return harness, func() error { return nil }, nil
			}))
			opts := []ResumeOption{func(c *resumeConfig) {
				c.override = tc.override
				if tc.checked {
					c.expectedLastSeq = &head
				}
			}}
			err := p.Resume(t.Context(), log, "s", opts...)
			if !errors.Is(err, eventlog.ErrConflict) || harness.runs != 0 || backend.snapshots != 0 {
				t.Fatalf("Resume = %v runs=%d snapshots=%d, want ErrConflict alone", err, harness.runs, backend.snapshots)
			}
			if tc.checked && !strings.Contains(err.Error(), "expected_last_seq") {
				t.Fatalf("checked Resume = %v, want both cursor values", err)
			}
			if _, err := base.Append(head+1, peerFence, suspendEvent); err != nil {
				t.Fatalf("peer append after the refused Resume = %v, want its fence still current", err)
			}
		})
	}
}

// Between the source check and the fallback mint, a peer that commits still refuses this Resume without
// being fenced out, and one that only fences is superseded.
func TestResumeFallbackMintIsBoundToSource(t *testing.T) {
	for _, commits := range []bool{true, false} {
		t.Run(map[bool]string{true: "peer commits", false: "peer only fences"}[commits], func(t *testing.T) {
			base := eventlog.New()
			seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
			head, peerFence, mints := base.Head(), int64(0), 0
			log := &fenceHookStore{Store: eventlog.AsStore(base), beforeMint: func() {
				if mints++; mints != 2 { // the first is the claim after Restore, refused by the peer's fence
					return
				}
				if !commits {
					peerFence = base.NewFence()
				} else if _, err := base.Append(head, peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
					t.Error(err)
				}
			}}
			backend := &restoreHookBackend{
				sharedSnapshotBackend: sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}},
				onRestore:             func() { peerFence = base.NewFence() },
			}
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				return echoagent.Harness{}, func() error { return nil }, nil
			}))
			err := p.Resume(t.Context(), log, "s")
			if mints < 2 {
				t.Fatalf("conditional mints = %d, want the claim and the fallback", mints)
			}
			if !commits {
				last := base.Read(base.Head())[0]
				if err != nil || last.Event.Kind != api.EventLifecycle || last.Event.Lifecycle.Kind != api.LifecycleResume || last.Fence <= peerFence {
					t.Fatalf("Resume = %v last=%+v, want RESUME over the peer's fence %d", err, last, peerFence)
				}
				return
			}
			if !errors.Is(err, eventlog.ErrConflict) {
				t.Fatalf("Resume = %v, want ErrConflict", err)
			}
			if _, err := base.Append(base.Head(), peerFence, suspendEvent); err != nil {
				t.Fatalf("peer append after the refused Resume = %v, want its fence still current", err)
			}
		})
	}
}

type fenceHookStore struct {
	eventlog.Store
	beforeRead, beforeMint func()
}

func (s *fenceHookStore) CurrentFence() (int64, error) {
	if s.beforeRead != nil {
		s.beforeRead()
	}
	return s.Store.(fenceClaimer).CurrentFence()
}

func (s *fenceHookStore) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	if s.beforeMint != nil {
		s.beforeMint()
	}
	return s.Store.(fenceClaimer).NewFenceIfCurrent(expectedLastSeq, fence)
}

// A peer can hold the very fence this Resume starts from. If it commits before this Resume mints, the
// moved head is all that shows it, and a failed dial must leave its fence current.
func TestFailedResumeDoesNotFenceOutPeerThatCommitted(t *testing.T) {
	for _, when := range []string{"before the fence read", "just before the mint"} {
		t.Run(when, func(t *testing.T) {
			base := eventlog.New()
			seedGuardJournal(t, eventlog.AsStore(base), "cold", "echo", "")
			peerFence := base.NewFence()
			commit := func() {
				if _, err := base.Append(base.Head(), peerFence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
					t.Error(err)
				}
			}
			log := &fenceHookStore{Store: eventlog.AsStore(base)}
			if when == "before the fence read" {
				log.beforeRead = commit
			} else {
				log.beforeMint = commit
			}
			backend := &sharedSnapshotBackend{snapshotBackend{allocationBackend: &allocationBackend{trace: new([]string), snapshotLocal: "s"}}}
			cause := errors.New("injected dial failure")
			p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
				return nil, nil, cause
			}))
			if err := p.Resume(t.Context(), log, "s"); !errors.Is(err, cause) || backend.snapshots != 0 {
				t.Fatalf("Resume = %v snapshots=%d, want the dial failure alone", err, backend.snapshots)
			}
			if _, err := base.Append(base.Head(), peerFence, suspendEvent); err != nil {
				t.Fatalf("peer append after the failed dial = %v, want its fence still current", err)
			}
		})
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

package placement_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/runtime/local"
	"github.com/agent-primitives/sessions/runtime/substrate"
	"github.com/agent-primitives/sessions/sqlitelog"
)

type resumeHeadProbe struct {
	eventlog.Store
	onHead func()
}

func (s resumeHeadProbe) Head() (int64, error) {
	s.onHead()
	return s.Store.Head()
}

func TestResumeCursorCheckHoldsRegistryGuard(t *testing.T) {
	log := newSuspendStore(t).Session("s")
	seedPlacementApproval(t, log, "gate", api.EventExecutionStart)
	p := newLocalPlacer(t, placementGateHarness{run: func(context.Context, *api.Start, api.EventSink) error { return nil }})
	other := newLocalPlacer(t, placementGateHarness{})
	r, err := placement.NewRegistry("gate", map[string]*placement.Placer{"gate": p, "other": other})
	if err != nil {
		t.Fatal(err)
	}
	checks := 0
	probe := resumeHeadProbe{Store: log, onHead: func() {
		checks++
		if _, err := other.Exec(t.Context(), log, "s", nil, 1); !errors.Is(err, placement.ErrSessionBusy) {
			t.Errorf("Exec from Head = %v, want ErrSessionBusy", err)
		}
	}}
	if err := r.Resume(t.Context(), probe, "s", "gate", placement.WithResumeExpectedLastSeq(0)); !errors.Is(err, eventlog.ErrConflict) {
		t.Fatalf("stale Resume = %v, want ErrConflict", err)
	}
	if checks != 1 {
		t.Fatalf("Head checks=%d, want one entry check", checks)
	}
	if err := r.Resume(t.Context(), log, "s", "gate", placement.WithResumeExpectedLastSeq(1)); err != nil {
		t.Fatalf("retry after refusal retained the guard: %v", err)
	}
}

func TestResumeCursorRechecksAfterFenceBeforeEffects(t *testing.T) {
	for _, cut := range []api.EventKind{api.EventExecutionStart, api.EventToolCall} {
		t.Run(string(cut), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "shared.db")
			store, err := sqlitelog.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			peer, err := sqlitelog.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = peer.Close() })
			log, peerLog := store.Session("s"), peer.Session("s")
			seedPlacementApproval(t, log, "gate", cut)
			before := suspendRecords(t, log)
			expected, oldFence := int64(len(before)), before[len(before)-1].Fence
			runs := 0
			backend := local.New(placementGateHarness{run: func(context.Context, *api.Start, api.EventSink) error {
				runs++
				return nil
			}})
			t.Cleanup(func() { _ = backend.Close() })
			b := &approvalBackend{Backend: backend}
			r, err := placement.NewRegistry("gate", map[string]*placement.Placer{"gate": placement.New(b, nil)})
			if err != nil {
				t.Fatal(err)
			}
			var committed []eventlog.Record
			wrapped := &checkpointApprovalLog{Store: log, beforeFence: func() {
				// A different connection commits under the old fence after the entry check.
				ev := api.Event{Kind: api.EventExecutionStart, ExecutionID: "peer", ExecutionStart: &api.ExecutionStart{Harness: "gate", HarnessVersion: "v1", InputCount: proto.Int64(0)}}
				if _, err := peerLog.Append(expected, oldFence, ev); err != nil {
					t.Fatal(err)
				}
				committed = suspendRecords(t, peerLog)
			}}
			err = r.Resume(t.Context(), wrapped, "s", "gate", placement.WithResumeExpectedLastSeq(expected))
			values := fmt.Sprintf("expected_last_seq %d, head %d", expected, expected+1)
			if !errors.Is(err, eventlog.ErrConflict) || !strings.Contains(err.Error(), values) {
				t.Fatalf("Resume = %v, want ErrConflict with %q", err, values)
			}
			if wrapped.fences != 1 || runs != 0 || b.creates+b.restores+b.snapshots+b.stops != 0 {
				t.Fatalf("refusal effects: fences=%d runs=%d runtime=%+v", wrapped.fences, runs, b)
			}
			if !reflect.DeepEqual(committed, suspendRecords(t, log)) {
				t.Fatal("Resume changed records beyond the peer's committed write")
			}
			if _, err := peerLog.Append(expected+1, oldFence, api.Event{Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}}); !errors.Is(err, eventlog.ErrFenced) {
				t.Fatalf("old writer after Resume fence = %v, want ErrFenced", err)
			}
		})
	}
}

func TestCheckedResumeFenceExcludesStatefulFork(t *testing.T) {
	store := newSuspendStore(t)
	log := store.Session("s")
	seedPlacementApproval(t, log, "gate", api.EventExecutionStart)
	backend := local.New(placementGateHarness{run: func(context.Context, *api.Start, api.EventSink) error { return nil }})
	t.Cleanup(func() { _ = backend.Close() })
	b := &approvalBackend{Backend: backend}
	memoryBackend := &routedBackend{desc: memDescriptor}
	memory := placement.New(memoryBackend, nil)
	r, err := placement.NewRegistry("gate", map[string]*placement.Placer{"gate": placement.New(b, nil), "memory": memory})
	if err != nil {
		t.Fatal(err)
	}
	fork := func(head int64) error {
		return memory.Fork(t.Context(), log, "s", []placement.ForkChild{{UID: "child", Log: store.Session("child")}}, head)
	}
	checked := false
	wrapped := &checkpointApprovalLog{Store: log, beforeFence: func() {
		if checked {
			return // the regular post-Restore mint is covered by the Restore/Fork regression
		}
		if b.restores != 0 {
			t.Error("Restore preceded the checked fence")
			return // avoid a nested checkpoint waiting on this old-style late mint
		}
		checked = true
		if err := fork(1); !errors.Is(err, placement.ErrCheckpointing) {
			t.Errorf("Fork during checked fence = %v, want ErrCheckpointing", err)
		}
		if memoryBackend.snapshots != 0 {
			t.Error("Fork snapshotted before the checked fence completed")
		}
	}}
	if err := r.Resume(t.Context(), wrapped, "s", "gate", placement.WithResumeExpectedLastSeq(1)); err != nil {
		t.Fatal(err)
	}
	if !checked || wrapped.fences != 2 {
		t.Fatalf("checked=%v fences=%d, want early and regular checked fences", checked, wrapped.fences)
	}
	head, err := log.Head()
	if err != nil {
		t.Fatal(err)
	}
	if err := fork(head); err != nil {
		t.Fatalf("checked Resume leaked its checkpoint mark: %v", err)
	}
}

func TestMemoryResumeMovedHeadPrecedesUnsafeTurn(t *testing.T) {
	for _, checked := range []bool{false, true} {
		t.Run(fmt.Sprintf("checked=%t", checked), func(t *testing.T) {
			store := newSuspendStore(t)
			log, peer := store.Session("s"), store.Session("s")
			fence, err := peer.NewFence()
			if err != nil {
				t.Fatal(err)
			}
			b := &approvalBackend{Backend: &routedBackend{desc: memDescriptor}}
			var committed []eventlog.Record
			b.beforeDescribe = func(context.Context) {
				// Admission happens after the registry's cursor check and before the source read.
				if _, err := peer.Append(0, fence, api.Event{Kind: api.EventExecutionStart, ExecutionID: "peer", ExecutionStart: &api.ExecutionStart{InputCount: proto.Int64(0)}}); err != nil {
					t.Fatal(err)
				}
				committed = suspendRecords(t, peer)
			}
			r, err := placement.NewRegistry("memory", map[string]*placement.Placer{"memory": placement.New(b, nil)})
			if err != nil {
				t.Fatal(err)
			}
			wrapped := &checkpointApprovalLog{Store: log}
			var opts []placement.RegistryResumeOption
			want := controller.ErrUnsafeMemoryResume
			if checked {
				opts = append(opts, placement.WithResumeExpectedLastSeq(0))
				want = eventlog.ErrConflict
			}
			err = r.Resume(t.Context(), wrapped, "s", "memory", opts...)
			if !errors.Is(err, want) || checked && errors.Is(err, controller.ErrUnsafeMemoryResume) {
				t.Fatalf("Resume = %v, want %v", err, want)
			}
			if checked && !strings.Contains(err.Error(), "expected_last_seq 0, head 1") {
				t.Fatalf("missing cursor evidence: %v", err)
			}
			if wrapped.fences != 0 || b.creates+b.restores+b.snapshots+b.stops != 0 || !reflect.DeepEqual(committed, suspendRecords(t, log)) {
				t.Fatal("refusal fenced, changed compute, or wrote beyond the peer's append")
			}
			// No fence was minted: the peer can still complete its turn under the same token.
			if _, err := peer.Append(1, fence, api.Event{Kind: api.EventEnd, ExecutionID: "peer", End: &api.HarnessEnd{State: "COMPLETED"}}); err != nil {
				t.Fatalf("peer could not finish: %v", err)
			}
		})
	}
}

type resumeRestoreProbe struct {
	placement.Backend
	beforeRestore func()
	afterRestore  func()
	restores      int
}

func (b *resumeRestoreProbe) Restore(ctx context.Context, ref api.SnapshotRef) (api.Incarnation, error) {
	b.restores++
	if b.beforeRestore != nil {
		b.beforeRestore()
	}
	inc, err := b.Backend.Restore(ctx, ref)
	if b.afterRestore != nil {
		b.afterRestore()
	}
	return inc, err
}

// A head that moves after Restore is refused at the next cursor check, right after the post-Restore
// fence or once the harness client is open, and the restored actor is not suspended again.
func TestCheckedResumeRejectsPostRestoreJournalMovement(t *testing.T) {
	for name, wantDials := range map[string]int{"during restore": 0, "during dial": 1} {
		t.Run(name, func(t *testing.T) { testCheckedResumePostRestoreMovement(t, wantDials) })
	}
}

func testCheckedResumePostRestoreMovement(t *testing.T, wantDials int) {
	ctx := t.Context()
	ctl := newSuspendControl()
	owner, _ := newSuspendPlacer(t, ctl, true)
	store := newSuspendStore(t)
	log, peer := store.Session("session"), store.Session("session")
	execSuspendTurn(t, owner, log, "session", "first")
	if _, err := owner.Suspend(ctx, log, "session"); err != nil {
		t.Fatal(err)
	}
	expected, err := log.Head()
	if err != nil {
		t.Fatal(err)
	}
	desc, err := (echoagent.Harness{}).Describe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	desc.Capabilities.Resumability = api.ResumabilityRequiresMemorySnapshot
	backend := substrate.New(ctl, "space", substrate.ObjectRef{Name: "echo"}, desc)
	probe := &resumeRestoreProbe{Backend: backend}
	dials := 0
	move := func() {
		fence, err := peer.NewFence()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := peer.Append(expected, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
			t.Fatal(err)
		}
	}
	host := placement.New(probe, echoagent.Model, placement.WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
		if dials++; wantDials == 1 {
			move()
		}
		return echoagent.Harness{}, func() error { return nil }, nil
	}))
	r, err := placement.NewRegistry("echo", map[string]*placement.Placer{"echo": host})
	if err != nil {
		t.Fatal(err)
	}
	if wantDials == 0 {
		probe.afterRestore = move
	}
	ctl.calls = nil
	err = r.Resume(ctx, log, "session", "echo", placement.WithResumeExpectedLastSeq(expected))
	if !errors.Is(err, eventlog.ErrConflict) || probe.restores != 1 || dials != wantDials {
		t.Fatalf("Resume=%v restores=%d dials=%d, want post-Restore conflict", err, probe.restores, dials)
	}
	if want := []string{"resume:session"}; !reflect.DeepEqual(ctl.calls, want) {
		t.Fatalf("runtime calls=%v, want %v", ctl.calls, want)
	}
	if head, err := log.Head(); err != nil || head != expected+1 {
		t.Fatalf("head=%d err=%v, want only the peer's record after %d", head, err, expected)
	}
}

// Two hosts resume one session over two SQLite handles, and this one's dial fails. Minting a fence
// writes no record, so the journal does not show the peer. A peer that fenced after this Resume read
// the session's fence keeps the actor and commits its RESUME: this one must neither suspend the actor
// nor supersede the peer. A peer that fenced earlier is superseded, as by any later Resume, and what
// must hold then is that the journal and the actor still agree.
func TestFailedResumeLeavesPeersActorRunning(t *testing.T) {
	for _, tc := range []struct {
		name       string
		startPeer  string // the peer restores and fences here, then waits in its dial for this Resume to fail
		superseded bool
	}{
		{name: "peer fences during dial", startPeer: "dial"},
		{name: "peer fences during restore", startPeer: "restore"},
		{name: "peer fenced before", startPeer: "before", superseded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "shared.db")
			open := func() *sqlitelog.Log {
				store, err := sqlitelog.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })
				return store.Session("session")
			}
			log, peerLog := open(), open()
			ctl := newSuspendControl()
			owner, _ := newSuspendPlacer(t, ctl, true)
			execSuspendTurn(t, owner, log, "session", "first")
			if _, err := owner.Suspend(ctx, log, "session"); err != nil {
				t.Fatal(err)
			}
			desc, err := (echoagent.Harness{}).Describe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			desc.Capabilities.Resumability = api.ResumabilityRequiresMemorySnapshot
			actor := substrate.ActorRef{Atespace: "space", Name: "session"}
			newHost := func(dial func() error) *placement.Registry {
				backend := substrate.New(ctl, "space", substrate.ObjectRef{Name: "echo"}, desc)
				host := placement.New(backend, echoagent.Model, placement.WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
					if err := dial(); err != nil {
						return nil, nil, err
					}
					return suspendHarness{ctl: ctl, ref: actor, desc: desc}, func() error { return nil }, nil
				}))
				r, err := placement.NewRegistry("echo", map[string]*placement.Placer{"echo": host})
				if err != nil {
					t.Fatal(err)
				}
				return r
			}

			peerDialing, hostFailed := make(chan struct{}), make(chan struct{})
			dials := 0
			peer := newHost(func() error {
				if dials++; dials == 1 {
					close(peerDialing)
					<-hostFailed
				}
				return nil
			})
			peerDone := make(chan error, 1)
			startPeer := func() {
				go func() { peerDone <- peer.Resume(ctx, peerLog, "session", "echo") }()
				select {
				case <-peerDialing:
				case err := <-peerDone:
					t.Errorf("peer Resume ended before its dial: %v", err)
					peerDone <- err
				}
			}
			cause := errors.New("injected dial failure")
			host := newHost(func() error {
				if tc.startPeer == "dial" {
					startPeer()
				}
				return cause
			})
			ctl.calls = nil
			switch tc.startPeer {
			case "restore":
				ctl.afterResume = startPeer
			case "before":
				startPeer()
			}
			err = host.Resume(ctx, log, "session", "echo")
			close(hostFailed)
			peerErr := <-peerDone
			if !errors.Is(err, cause) {
				t.Fatalf("failed Resume = %v, want its own failure", err)
			}
			records := suspendRecords(t, log)
			last := records[len(records)-1].Event
			if tc.superseded {
				if !errors.Is(peerErr, eventlog.ErrConflict) && !errors.Is(peerErr, eventlog.ErrFenced) {
					t.Fatalf("superseded peer = %v, want a retryable conflict", peerErr)
				}
				if last.Kind != api.EventLifecycle || last.Lifecycle.Kind != api.LifecycleSuspend || ctl.actors[actor].status != substrate.StatusSuspended {
					t.Fatalf("last record %+v with actor %v, want SUSPEND and a suspended actor", last, ctl.actors[actor].status)
				}
			} else {
				if slices.Contains(ctl.calls, "suspend:session") || ctl.actors[actor].status != substrate.StatusRunning {
					t.Fatalf("calls=%v status=%v, want the peer's actor left running", ctl.calls, ctl.actors[actor].status)
				}
				if peerErr != nil {
					t.Fatalf("peer Resume = %v, want success", peerErr)
				}
				if !errors.Is(err, placement.ErrComputeLeftRunning) {
					t.Fatalf("failed Resume = %v, want the compute reported", err)
				}
				if last.Kind != api.EventLifecycle || last.Lifecycle.Kind != api.LifecycleResume {
					t.Fatalf("last record = %+v, want the peer's RESUME", last)
				}
			}
			// The session stays usable: its journal and its actor agree.
			if err := peer.Resume(ctx, peerLog, "session", "echo"); err != nil {
				t.Fatalf("next Resume = %v", err)
			}
			ref, err := peer.Suspend(ctx, peerLog, "session", "echo")
			if err != nil {
				t.Fatalf("next Suspend = %v", err)
			}
			assertSuspendRef(t, log, ref)
		})
	}
}

// gatedHarness announces that its turn runs, then waits for proceed. A nil gate only counts the run.
type gatedHarness struct {
	suspendHarness
	runs    *atomic.Int32
	started chan<- struct{}
	proceed <-chan struct{}
}

func (h gatedHarness) Run(ctx context.Context, start *api.Start, sink api.EventSink) error {
	h.runs.Add(1)
	if h.started != nil {
		close(h.started)
		<-h.proceed
	}
	return h.suspendHarness.Run(ctx, start, sink)
}

// Another host starts a turn while this Resume restores or dials. The moved journal refuses the Resume
// before it runs anything, so it must not have fenced that turn out on the way: one of the two finishes.
func TestRefusedResumeLeavesPeersTurnRunning(t *testing.T) {
	for _, memory := range []bool{true, false} {
		for _, when := range []string{"restore", "dial"} {
			t.Run(fmt.Sprintf("memory=%t/peer writes during %s", memory, when), func(t *testing.T) {
				ctx := t.Context()
				path := filepath.Join(t.TempDir(), "shared.db")
				open := func() *sqlitelog.Log {
					store, err := sqlitelog.Open(path)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = store.Close() })
					return store.Session("session")
				}
				log, peerLog := open(), open()
				ctl := newSuspendControl()
				owner, _ := newSuspendPlacer(t, ctl, memory)
				execSuspendTurn(t, owner, log, "session", "first")
				if _, err := owner.Suspend(ctx, log, "session"); err != nil {
					t.Fatal(err)
				}
				head, err := log.Head()
				if err != nil {
					t.Fatal(err)
				}
				desc, err := (echoagent.Harness{}).Describe(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if memory {
					desc.Capabilities.Resumability = api.ResumabilityRequiresMemorySnapshot
				}
				newHost := func(har gatedHarness, onDial func()) *placement.Placer {
					har.suspendHarness = suspendHarness{ctl: ctl, ref: substrate.ActorRef{Atespace: "space", Name: "session"}, desc: desc}
					backend := substrate.New(ctl, "space", substrate.ObjectRef{Name: "echo"}, desc)
					return placement.New(backend, echoagent.Model, placement.WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
						onDial()
						return har, func() error { return nil }, nil
					}))
				}
				var runs, peerRuns atomic.Int32
				started, proceed := make(chan struct{}), make(chan struct{})
				peer := newHost(gatedHarness{runs: &peerRuns, started: started, proceed: proceed}, func() {})
				peerDone := make(chan error, 1)
				startPeer := func() {
					go func() {
						_, err := peer.Exec(ctx, peerLog, "session", []api.Message{*api.TextMessage("user", "second")}, head)
						peerDone <- err
					}()
					select {
					case <-started:
					case err := <-peerDone:
						t.Errorf("peer Exec ended before its turn: %v", err)
						peerDone <- err
					}
				}
				host := newHost(gatedHarness{runs: &runs}, func() {
					if when == "dial" {
						startPeer()
					}
				})
				if when == "restore" {
					ctl.afterResume = startPeer
				}
				err = host.Resume(ctx, log, "session")
				close(proceed)
				peerErr := <-peerDone
				if !errors.Is(err, eventlog.ErrConflict) || runs.Load() != 0 {
					t.Fatalf("Resume = %v runs=%d, want ErrConflict without a run", err, runs.Load())
				}
				if peerErr != nil {
					t.Fatalf("peer Exec = %v, want its turn to finish", peerErr)
				}
				records := suspendRecords(t, log)
				if last := records[len(records)-1].Event; last.Kind != api.EventEnd {
					t.Fatalf("last record = %+v, want the peer's END", last)
				}
			})
		}
	}
}

func TestCheckedResumeRestoreRefusesConcurrentMemoryFork(t *testing.T) {
	store := newSuspendStore(t)
	log := store.Session("s")
	seedPlacementApproval(t, log, "mem", api.EventApprovalResult)
	call := placementGateCall()
	expected := int64(4)
	desc := memDescriptor
	desc.Version = "v1"
	var runs, effects atomic.Int32
	h := describeBoundaryHarness{Harness: placementGateHarness{run: func(ctx context.Context, _ *api.Start, sink api.EventSink) error {
		runs.Add(1)
		_, err := sink.ToolCall(ctx, call)
		return err
	}}, describe: func(context.Context) (api.Descriptor, error) { return desc, nil }}
	hs := startHarnessServer(t, h)
	backend := &routedBackend{address: hs.addr, desc: desc}
	b := &resumeRestoreProbe{Backend: backend}
	p := placement.New(b, nil, dedupAllTools, placement.WithToolExecutor(func(_ context.Context, _ controller.ToolCallContext, call api.ToolCall) (api.ToolResult, error) {
		effects.Add(1)
		return api.ToolResult{ID: call.ID}, nil
	}))
	r, err := placement.NewRegistry("mem", map[string]*placement.Placer{"mem": p})
	if err != nil {
		t.Fatal(err)
	}
	beforeFork := suspendRecords(t, log)
	var forkErr error
	b.beforeRestore = func() {
		// Restore already holds operation admission, so the concurrent fork is refused as session busy
		// before it reaches durable checkpoint validation, a fence, a snapshot or a child write.
		forkErr = p.Fork(t.Context(), log, "s", []placement.ForkChild{{UID: "child", Log: store.Session("child")}}, expected)
	}
	wrapped := &checkpointApprovalLog{Store: log}
	err = r.Resume(t.Context(), wrapped, "s", "mem", placement.WithResumeExpectedLastSeq(expected))
	if forkErr == nil || !errors.Is(forkErr, placement.ErrSessionBusy) {
		t.Fatalf("Fork during Restore = %v, want ErrSessionBusy", forkErr)
	}
	if err != nil {
		t.Fatalf("Resume = %v", err)
	}
	if wrapped.fences != 2 || b.restores != 1 || runs.Load() != 1 || effects.Load() != 1 || backend.snapshots != 0 {
		t.Fatalf("fences=%d restores=%d runs=%d tools=%d snapshots=%d", wrapped.fences, b.restores, runs.Load(), effects.Load(), backend.snapshots)
	}
	after := suspendRecords(t, log)
	if len(after) <= len(beforeFork) || after[len(after)-1].Event.Kind != api.EventLifecycle || after[len(after)-1].Event.Lifecycle.Kind != api.LifecycleResume {
		t.Fatalf("successful Resume records=%v", after)
	}
	child, childErr := store.Session("child").Read(1)
	if childErr != nil || len(child) != 0 {
		t.Fatalf("refused Fork child records=%v err=%v", child, childErr)
	}
	if err := log.Verify(); err != nil {
		t.Fatal(err)
	}
}

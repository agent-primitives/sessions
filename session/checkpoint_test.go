package session_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/runtime/local"
	"github.com/agent-primitives/sessions/sqlitelog"
	"github.com/agent-primitives/sessions/wire"
)

// memoryBackend presents the local backend as memory-capable and its harness as
// REQUIRES_MEMORY_SNAPSHOT, so a Fork of an idle session checkpoints the parent. onSnapshot runs
// inside Snapshot, standing in for a runtime checkpoint in progress. forkErr, when set, fails every
// Fork.
type memoryBackend struct {
	*local.Backend
	onSnapshot  func()
	onFork      func()
	snapshotErr error
	forkErr     error
	describeErr error
	descriptor  *api.Descriptor
}

func (b *memoryBackend) Fork(ctx context.Context, ref api.SnapshotRef, opts api.ForkOpts) (api.Incarnation, error) {
	if b.onFork != nil {
		b.onFork()
	}
	if b.forkErr != nil {
		return api.Incarnation{}, b.forkErr
	}
	return b.Backend.Fork(ctx, ref, opts)
}

func (b *memoryBackend) Describe(ctx context.Context) (api.Descriptor, error) {
	if b.describeErr != nil {
		return api.Descriptor{}, b.describeErr
	}
	if b.descriptor != nil {
		return *b.descriptor, nil
	}
	desc, err := b.Backend.Describe(ctx)
	desc.Capabilities.Resumability = api.ResumabilityRequiresMemorySnapshot
	return desc, err
}

func TestMemorySuspendAdmissionErrors(t *testing.T) {
	const privateDiagnostic = "https://private.invalid/?token=suspend-describe-secret"
	spoofedTamper := fmt.Errorf("%s: %w", privateDiagnostic, eventlog.ErrTampered)
	spoofedUnservable := fmt.Errorf("%s: %w", privateDiagnostic, placement.ErrHarnessUnservable)
	for _, tc := range []struct {
		name       string
		cause      error
		desc       *api.Descriptor
		option     placement.Option
		code       codes.Code
		reason     string
		diagnostic string
	}{
		{name: "unavailable", cause: status.Error(codes.Unavailable, privateDiagnostic), code: codes.Unavailable,
			reason: "HARNESS_UNAVAILABLE", diagnostic: privateDiagnostic},
		{name: "untrusted typed sentinel", cause: spoofedTamper, code: codes.Internal, diagnostic: privateDiagnostic},
		{name: "untrusted route sentinel", cause: spoofedUnservable, code: codes.Internal, diagnostic: privateDiagnostic},
		{name: "descriptor mismatch", option: placement.WithDescriptorID("other"), code: codes.FailedPrecondition},
		{name: "invalid class", desc: &api.Descriptor{ID: "memory", HarnessClass: api.HarnessClassUnmediated,
			Capabilities: api.Capabilities{Resumability: api.ResumabilityStatelessReplay}}, code: codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			snapshots := 0
			backend := &memoryBackend{Backend: inner, describeErr: tc.cause, descriptor: tc.desc, onSnapshot: func() { snapshots++ }}
			opts := []placement.Option{}
			if tc.option != nil {
				opts = append(opts, tc.option)
			}
			store, err := sqlitelog.Open(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			if err := store.PutSession(sqlitelog.SessionMeta{UID: "s", Harness: "echo"}); err != nil {
				t.Fatal(err)
			}
			r, err := placement.NewRegistry("echo", map[string]*placement.Placer{"echo": placement.New(backend, echoagent.Model, opts...)})
			if err != nil {
				t.Fatal(err)
			}
			client := serveRegistry(t, store, r)

			_, err = client.Suspend(t.Context(), &v1.SuspendRequest{Session: "s"})
			if status.Code(err) != tc.code {
				t.Fatalf("Suspend = %v, want %s", err, tc.code)
			}
			if tc.reason != "" {
				details := status.Convert(err).Details()
				if len(details) != 1 {
					t.Fatalf("Suspend details=%v, want %s", details, tc.reason)
				}
				info, ok := details[0].(*errdetails.ErrorInfo)
				if !ok || info.Domain != "agentsessions" || info.Reason != tc.reason {
					t.Fatalf("Suspend details=%v, want agentsessions/%s", details, tc.reason)
				}
			}
			if tc.diagnostic != "" && strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("Suspend exposed the harness Describe diagnostic: %v", err)
			}
			if tc.cause == spoofedTamper && status.Code(err) == codes.DataLoss {
				t.Fatalf("Suspend trusted a typed sentinel from Describe: %v", err)
			}
			if snapshots != 0 {
				t.Fatalf("refused Suspend reached Snapshot %d time(s)", snapshots)
			}
			if head, headErr := store.Session("s").Head(); headErr != nil || head != 0 {
				t.Fatalf("refused Suspend head=%d err=%v", head, headErr)
			}
		})
	}
}

func (b *memoryBackend) Capabilities() api.RuntimeCapabilities {
	return api.RuntimeCapabilities{MemorySnapshot: true}
}

func (b *memoryBackend) Snapshot(ctx context.Context, in api.Incarnation, kind api.SnapshotKind) (api.SnapshotRef, error) {
	if b.onSnapshot != nil {
		b.onSnapshot()
	}
	if b.snapshotErr != nil {
		return api.SnapshotRef{}, b.snapshotErr
	}
	ref, err := b.Backend.Snapshot(ctx, in, kind)
	ref.ExternalURI, ref.Memory = "snap-"+in.ID, true
	return ref, err
}

func TestMemorySuspendDoesNotTrustRuntimeTamperSentinel(t *testing.T) {
	const private = "https://private.invalid/?token=snapshot-secret"
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	backend := &memoryBackend{Backend: inner, snapshotErr: fmt.Errorf("%s: %w", private, eventlog.ErrTampered)}
	c := checkpointClient(t, backend, &parkingModel{called: make(chan struct{})})
	uid := mustCreate(t, c)

	_, err := c.Suspend(t.Context(), &v1.SuspendRequest{Session: uid})
	if status.Code(err) != codes.Internal || strings.Contains(err.Error(), private) || status.Code(err) == codes.DataLoss {
		t.Fatalf("Suspend trusted Runtime tamper sentinel or exposed diagnostic: %v", err)
	}
}

func TestCheckpointRuntimeControllerSentinelDiagnosticsAreNotPublic(t *testing.T) {
	const private = "https://private.invalid/?token=checkpoint-controller-secret"
	for _, tc := range []struct {
		name       string
		snapshot   error
		fork       error
		operation  func(v1.SessionsClient, string) error
		wantReason string
	}{
		{
			name: "suspend snapshot invalid execution", snapshot: fmt.Errorf("%s: %w", private, controller.ErrInvalidExecutionLog),
			operation: func(c v1.SessionsClient, uid string) error {
				_, err := c.Suspend(t.Context(), &v1.SuspendRequest{Session: uid})
				return err
			},
		},
		{
			name: "fork snapshot incomplete turn", snapshot: fmt.Errorf("%s: %w", private, controller.ErrCheckpointIncompleteTurn),
			operation: forkParent, wantReason: "CHECKPOINT_INCOMPLETE_TURN",
		},
		{
			name: "fork clone replay divergence", fork: fmt.Errorf("%s: %w", private, controller.ErrReplayDiverged),
			operation: forkParent,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			backend := &memoryBackend{Backend: inner, snapshotErr: tc.snapshot, forkErr: tc.fork}
			client := checkpointClient(t, backend, &parkingModel{called: make(chan struct{})})
			uid := mustCreate(t, client)
			err := tc.operation(client, uid)
			if status.Code(err) != codes.FailedPrecondition || strings.Contains(err.Error(), private) {
				t.Fatalf("operation exposed Runtime diagnostic or lost code: %v", err)
			}
			details := status.Convert(err).Details()
			if tc.wantReason == "" {
				if len(details) != 0 {
					t.Fatalf("details = %v, want none", details)
				}
				return
			}
			if len(details) != 1 {
				t.Fatalf("details = %v, want %s", details, tc.wantReason)
			}
			info, ok := details[0].(*errdetails.ErrorInfo)
			if !ok || info.GetDomain() != "agentsessions" || info.GetReason() != tc.wantReason {
				t.Fatalf("details = %v, want agentsessions/%s", details, tc.wantReason)
			}
		})
	}
}

// parkingModel parks the first model call until its turn is cancelled and answers the rest.
type parkingModel struct {
	once   sync.Once
	called chan struct{}
}

func (m *parkingModel) model(ctx context.Context, req api.ModelRequest) (api.ModelResponse, error) {
	first := false
	m.once.Do(func() { first = true; close(m.called) })
	if !first {
		return echoagent.Model(ctx, req)
	}
	<-ctx.Done()
	return api.ModelResponse{}, ctx.Err()
}

func checkpointClient(t *testing.T, backend placement.Backend, model *parkingModel) v1.SessionsClient {
	t.Helper()
	client, _ := checkpointHost(t, backend, model)
	return client
}

func checkpointHost(t *testing.T, backend placement.Backend, model *parkingModel) (v1.SessionsClient, *sqlitelog.Store) {
	t.Helper()
	store, err := sqlitelog.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	r, err := placement.NewRegistry("echo", map[string]*placement.Placer{"echo": placement.New(backend, model.model)})
	if err != nil {
		t.Fatal(err)
	}
	return serveRegistry(t, store, r), store
}

func execHi(c v1.SessionsClient, sess string) error {
	return execHiContext(context.Background(), c, sess)
}

func execHiContext(ctx context.Context, c v1.SessionsClient, sess string) error {
	stream, err := c.Exec(ctx, &v1.ExecRequest{
		Session: sess,
		Inputs:  []*v1.Message{wire.MessageToProto(api.TextMessage("user", "hi"))},
	})
	if err != nil {
		return err
	}
	return drainExec(stream)
}

func forkParent(c v1.SessionsClient, sess string) error {
	_, err := c.Fork(context.Background(), &v1.ForkRequest{Session: sess})
	return err
}

// A stateful fork must refuse an incomplete memory-tier turn without ending that turn. The journal
// cannot prove whether the harness changed RAM after its last record, so snapshotting it would let
// recovery apply the mutation twice.
func TestStatefulForkRefusesAnIncompleteTurn(t *testing.T) {
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	model := &parkingModel{called: make(chan struct{})}
	c := checkpointClient(t, &memoryBackend{Backend: inner}, model)
	sess := mustCreate(t, c)

	execErr := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { execErr <- execHiContext(ctx, c, sess) }()
	select {
	case <-model.called:
	case <-time.After(10 * time.Second):
		t.Fatal("turn never reached the model call")
	}
	if err := forkParent(c, sess); status.Code(err) != codes.Aborted {
		t.Fatalf("fork: want Aborted, got %v", err)
	}
	select {
	case err := <-execErr:
		t.Fatalf("refused Fork ended Exec: %v", err)
	default:
	}
	cancel()
	select {
	case <-execErr:
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled Exec never returned")
	}
}

// A historical memory fork can never succeed, so that permanent precondition takes precedence over
// a live turn's retryable session-busy refusal.
func TestHistoricalStatefulForkDuringLiveExecIsFailedPrecondition(t *testing.T) {
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	model := &parkingModel{called: make(chan struct{})}
	var snapshots atomic.Int32
	c := checkpointClient(t, &memoryBackend{Backend: inner, onSnapshot: func() { snapshots.Add(1) }}, model)
	sess := mustCreate(t, c)

	execErr := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { execErr <- execHiContext(ctx, c, sess) }()
	select {
	case <-model.called:
	case <-time.After(10 * time.Second):
		t.Fatal("turn never reached the model call")
	}
	_, err := c.Fork(t.Context(), &v1.ForkRequest{Session: sess, AtSeq: 1})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("historical Fork during Exec = %v, want FailedPrecondition", err)
	}
	if details := status.Convert(err).Details(); len(details) != 0 {
		t.Fatalf("historical Fork details = %v, want no retryable or incomplete-turn reason", details)
	}
	if got := snapshots.Load(); got != 0 {
		t.Fatalf("historical Fork took %d snapshot(s)", got)
	}
	select {
	case err := <-execErr:
		t.Fatalf("historical Fork ended Exec: %v", err)
	default:
	}
	cancel()
	select {
	case <-execErr:
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled Exec never returned")
	}
}

// The same permanent refusal wins while another checkpoint owns the mark. Retrying the identical
// historical request after either checkpoint returns cannot make it valid.
func TestHistoricalStatefulForkDuringCheckpointIsFailedPrecondition(t *testing.T) {
	for _, tc := range []struct {
		name        string
		checkpoint  func(v1.SessionsClient, string) error
		outerFences int64
		outerForks  int32
	}{
		{name: "stateful fork", checkpoint: forkParent, outerFences: 2, outerForks: 1},
		{name: "memory suspend", checkpoint: suspendSession, outerFences: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			model := &parkingModel{called: make(chan struct{})}
			// This test needs a completed turn; consume the model's one-shot parking behavior.
			model.once.Do(func() {})
			backend := &memoryBackend{Backend: inner}
			c, store := checkpointHost(t, backend, model)
			sess := mustCreate(t, c)
			if err := execHi(c, sess); err != nil {
				t.Fatal(err)
			}
			current, err := c.GetSession(t.Context(), &v1.GetSessionRequest{Uid: sess})
			if err != nil {
				t.Fatal(err)
			}
			if current.GetLastSeq() <= 1 {
				t.Fatalf("completed turn ended at seq %d, want a historical seq 1", current.GetLastSeq())
			}
			log := store.Session(sess)
			beforeHead, err := log.Head()
			if err != nil {
				t.Fatal(err)
			}
			beforeFence, err := log.NewFence()
			if err != nil {
				t.Fatal(err)
			}

			var nestedErr error
			var snapshots, forks atomic.Int32
			backend.onSnapshot = func() {
				if snapshots.Add(1) != 1 {
					return
				}
				_, nestedErr = c.Fork(t.Context(), &v1.ForkRequest{Session: sess, AtSeq: 1})
			}
			backend.onFork = func() { forks.Add(1) }
			if err := tc.checkpoint(c, sess); err != nil {
				t.Fatalf("checkpoint holding the mark: %v", err)
			}
			if status.Code(nestedErr) != codes.FailedPrecondition {
				t.Fatalf("historical Fork during %s = %v, want FailedPrecondition", tc.name, nestedErr)
			}
			if details := status.Convert(nestedErr).Details(); len(details) != 0 {
				t.Fatalf("historical Fork during %s details = %v, want no retryable reason", tc.name, details)
			}
			if got := snapshots.Load(); got != 1 {
				t.Fatalf("%s and refused Fork took %d snapshots, want only the outer checkpoint", tc.name, got)
			}
			if got := forks.Load(); got != tc.outerForks {
				t.Fatalf("%s and refused Fork made %d runtime Fork calls, want %d from the outer call",
					tc.name, got, tc.outerForks)
			}
			if afterHead, headErr := log.Head(); headErr != nil || afterHead != beforeHead+1 {
				t.Fatalf("%s and refused Fork moved parent head %d -> %d, %v; want one outer SUSPEND",
					tc.name, beforeHead, afterHead, headErr)
			}
			if next, fenceErr := log.NewFence(); fenceErr != nil || next != beforeFence+tc.outerFences+1 {
				t.Fatalf("%s and refused Fork used an unexpected fence: next = %d, %v, want %d",
					tc.name, next, fenceErr, beforeFence+tc.outerFences+1)
			}
		})
	}
}

// An incomplete memory turn that is not locally active has a stable public reason on both
// checkpoint APIs, and neither refusal reaches the runtime or changes the journal.
func TestIncompleteMemoryCheckpointHasPublicReason(t *testing.T) {
	for _, operation := range []string{"Suspend", "Fork"} {
		t.Run(operation, func(t *testing.T) {
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			var snapshots atomic.Int32
			backend := &memoryBackend{Backend: inner, onSnapshot: func() { snapshots.Add(1) }}
			store, err := sqlitelog.Open(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			if err := store.PutSession(sqlitelog.SessionMeta{UID: "s", Harness: "echo"}); err != nil {
				t.Fatal(err)
			}
			r, err := placement.NewRegistry("echo", map[string]*placement.Placer{
				"echo": placement.New(backend, echoagent.Model),
			})
			if err != nil {
				t.Fatal(err)
			}
			client := serveRegistry(t, store, r)
			log := store.Session("s")
			fence, err := log.NewFence()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := log.Append(0, fence, api.Event{ExecutionID: "incomplete", Kind: api.EventExecutionStart,
				ExecutionStart: &api.ExecutionStart{Harness: "echo", InputCount: proto.Int64(0)}}); err != nil {
				t.Fatal(err)
			}

			if operation == "Suspend" {
				_, err = client.Suspend(t.Context(), &v1.SuspendRequest{Session: "s"})
			} else {
				_, err = client.Fork(t.Context(), &v1.ForkRequest{Session: "s"})
			}
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("%s = %v, want FailedPrecondition", operation, err)
			}
			details := status.Convert(err).Details()
			if len(details) != 1 {
				t.Fatalf("%s details = %v, want CHECKPOINT_INCOMPLETE_TURN", operation, details)
			}
			info, ok := details[0].(*errdetails.ErrorInfo)
			if !ok || info.Domain != "agentsessions" || info.Reason != "CHECKPOINT_INCOMPLETE_TURN" {
				t.Fatalf("%s details = %v, want agentsessions/CHECKPOINT_INCOMPLETE_TURN", operation, details)
			}
			if got := snapshots.Load(); got != 0 {
				t.Fatalf("refused %s took %d snapshot(s)", operation, got)
			}
			if head, headErr := log.Head(); headErr != nil || head != 1 {
				t.Fatalf("refused %s head = %d, %v, want unchanged head 1", operation, head, headErr)
			}
			if next, fenceErr := log.NewFence(); fenceErr != nil || next != fence+1 {
				t.Fatalf("refused %s advanced the fence: next = %d, %v, want %d", operation, next, fenceErr, fence+1)
			}
		})
	}
}

// A turn that arrives while the session is being checkpointed is refused, retryably: by the session
// guard during a Suspend, by the checkpoint mark during a stateful fork.
func TestExecDuringACheckpointIsAborted(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint func(v1.SessionsClient, string) error
	}{
		{"suspend", func(c v1.SessionsClient, sess string) error {
			_, err := c.Suspend(context.Background(), &v1.SuspendRequest{Session: sess})
			return err
		}},
		{"fork", forkParent},
	} {
		name, checkpoint := tc.name, tc.checkpoint
		t.Run(name, func(t *testing.T) {
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			backend := &memoryBackend{Backend: inner}
			model := &parkingModel{called: make(chan struct{})}
			c := checkpointClient(t, backend, model)
			sess := mustCreate(t, c)

			var execErr error
			backend.onSnapshot = func() { execErr = execHi(c, sess) }
			if err := checkpoint(c, sess); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if status.Code(execErr) != codes.Aborted {
				t.Fatalf("Exec during the checkpoint: want Aborted, got %v", execErr)
			}
		})
	}
}

// A stateful fork that arrives while another one is checkpointing the same parent is refused with no
// side effects. The caller retries once the first fork returns, so it surfaces as Aborted.
func TestForkDuringAnotherForksCheckpointIsAborted(t *testing.T) {
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	backend := &memoryBackend{Backend: inner}
	path := filepath.Join(t.TempDir(), "journal.db")
	store := openStore(t, path)
	db := deletionSQL(t, path)
	c := serveRegistry(t, store, echoRegistry(t, backend))
	sess := mustCreate(t, c)

	var nestedErr error
	ran := false
	backend.onSnapshot = func() {
		if ran {
			return // a nested fork that is not refused re-enters this hook
		}
		ran = true
		before := journalTableCounts(t, db)
		nestedErr = forkParent(c, sess)
		if after := journalTableCounts(t, db); after != before {
			t.Errorf("checkpoint refusal changed [sessions, events] counts %v -> %v", before, after)
		}
	}
	if err := forkParent(c, sess); err != nil {
		t.Fatalf("fork: %v", err)
	}
	if status.Code(nestedErr) != codes.Aborted {
		t.Fatalf("Fork during another fork's checkpoint: want Aborted, got %v", nestedErr)
	}
}

func suspendSession(c v1.SessionsClient, sess string) error {
	_, err := c.Suspend(context.Background(), &v1.SuspendRequest{Session: sess})
	return err
}

// A Suspend and a stateful Fork of one session share the checkpoint mark. A Suspend that arrives
// during a fork's checkpoint used to snapshot the parent again and mint a fence, so the fork's
// SUSPEND record then failed with Aborted after the parent was already cold. Now whichever arrives
// second is refused, retryably, before it touches compute or the journal, and the first completes.
func TestSuspendAndForkDuringTheOthersCheckpointIsAborted(t *testing.T) {
	for _, tc := range []struct {
		name         string
		outer, inner func(v1.SessionsClient, string) error
	}{
		{"suspend during a fork's checkpoint", forkParent, suspendSession},
		{"fork during a suspend", suspendSession, forkParent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			backend := &memoryBackend{Backend: inner}
			c := checkpointClient(t, backend, &parkingModel{called: make(chan struct{})})
			sess := mustCreate(t, c)

			var innerErr error
			ran := false
			backend.onSnapshot = func() {
				if ran {
					return // an inner call that is not refused re-enters this hook
				}
				ran = true
				innerErr = tc.inner(c, sess)
			}
			if err := tc.outer(c, sess); err != nil {
				t.Fatalf("the call that held the checkpoint: %v", err)
			}
			if status.Code(innerErr) != codes.Aborted {
				t.Fatalf("%s: want Aborted, got %v", tc.name, innerErr)
			}
			backend.onSnapshot = nil
			if err := tc.inner(c, sess); err != nil {
				t.Fatalf("retry once the checkpoint returned: %v", err)
			}
		})
	}
}

// A runtime that finds the fork's source snapshot superseded (the parent moved on between the
// checkpoint and the clone) has lost a race the caller can retry at the parent's new head. It must
// surface as Aborted, not Internal.
func TestForkWithASupersededSnapshotIsAborted(t *testing.T) {
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	backend := &memoryBackend{Backend: inner, forkErr: fmt.Errorf("runtime: tag parent: %w", api.ErrSnapshotSuperseded)}
	c := checkpointClient(t, backend, &parkingModel{called: make(chan struct{})})
	sess := mustCreate(t, c)

	if err := forkParent(c, sess); status.Code(err) != codes.Aborted {
		t.Fatalf("fork with a superseded snapshot: want Aborted, got %v", err)
	}
}

// liveBackend describes the harness without dialing it but reports a live harness, so every turn
// checks the harness again on its own connection before it mints a fence (placement.LiveDescriber).
type liveBackend struct{ *memoryBackend }

func (liveBackend) Describe(ctx context.Context) (api.Descriptor, error) {
	desc, err := echoagent.Harness{}.Describe(ctx)
	desc.Capabilities.Resumability = api.ResumabilityRequiresMemorySnapshot
	return desc, err
}

func (liveBackend) DescribesLiveHarness() bool { return true }

// parkedDescribe is a harness whose Describe, which only the turn's re-check calls here, waits until
// the call is cancelled.
type parkedDescribe struct {
	echoagent.Harness
	once   sync.Once
	parked chan struct{}
}

func (h *parkedDescribe) Describe(ctx context.Context) (api.Descriptor, error) {
	h.once.Do(func() { close(h.parked) })
	<-ctx.Done()
	return api.Descriptor{}, ctx.Err()
}

// A stateful fork is refused while the turn is still checking the harness on its connection. It
// must not cancel that Describe or turn.
func TestForkDuringTheHarnessCheckIsAbortedWithoutEndingExec(t *testing.T) {
	h := &parkedDescribe{parked: make(chan struct{})}
	inner := local.New(h)
	t.Cleanup(func() { _ = inner.Close() })
	c := checkpointClient(t, liveBackend{&memoryBackend{Backend: inner}}, &parkingModel{called: make(chan struct{})})
	sess := mustCreate(t, c)

	execErr := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { execErr <- execHiContext(ctx, c, sess) }()
	select {
	case <-h.parked:
	case err := <-execErr:
		t.Fatalf("turn returned before checking the harness: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("turn never checked the harness on its connection")
	}
	if err := forkParent(c, sess); status.Code(err) != codes.Aborted {
		t.Fatalf("fork: want Aborted, got %v", err)
	}
	select {
	case err := <-execErr:
		t.Fatalf("refused Fork ended Exec: %v", err)
	default:
	}
	cancel()
	select {
	case <-execErr:
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled Exec never returned")
	}
}

// controllerParkedDescribe parks only the second Describe. On a backend that is not a live
// describer the first is the turn's admission check and the second the controller's own check of
// the connected harness before it records the turn; later ones (the fork's admission) answer.
type controllerParkedDescribe struct {
	echoagent.Harness
	calls  atomic.Int32
	parked chan struct{}
}

func (h *controllerParkedDescribe) Describe(ctx context.Context) (api.Descriptor, error) {
	if h.calls.Add(1) != 2 {
		return h.Harness.Describe(ctx)
	}
	close(h.parked)
	<-ctx.Done()
	return api.Descriptor{}, ctx.Err()
}

// The same refusal applies while the controller is describing the connected harness.
func TestForkDuringTheControllersHarnessDescribeIsAbortedWithoutEndingExec(t *testing.T) {
	h := &controllerParkedDescribe{parked: make(chan struct{})}
	inner := local.New(h)
	t.Cleanup(func() { _ = inner.Close() })
	c := checkpointClient(t, &memoryBackend{Backend: inner}, &parkingModel{called: make(chan struct{})})
	sess := mustCreate(t, c)

	execErr := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { execErr <- execHiContext(ctx, c, sess) }()
	select {
	case <-h.parked:
	case err := <-execErr:
		t.Fatalf("turn returned before the controller described the harness: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the controller never described the harness")
	}
	if err := forkParent(c, sess); status.Code(err) != codes.Aborted {
		t.Fatalf("fork: want Aborted, got %v", err)
	}
	select {
	case err := <-execErr:
		t.Fatalf("refused Fork ended Exec: %v", err)
	default:
	}
	cancel()
	select {
	case <-execErr:
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled Exec never returned")
	}
}

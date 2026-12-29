package session_test

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/runtime/local"
	"github.com/agent-primitives/sessions/session"
	"github.com/agent-primitives/sessions/sqlitelog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Pause at the first post-fan-out store call in the service, not inside Runtime.Fork,
// which still holds the parent's shared deletion admission.
type fencedPublicationStore struct {
	*sqlitelog.Store
	beforePublication func() error
}

func (s *fencedPublicationStore) PublishFork(ctx context.Context, batch string, prepare func([]sqlitelog.SessionInfo) error) error {
	if s.beforePublication != nil {
		before := s.beforePublication
		s.beforePublication = nil
		if err := before(); err != nil {
			return err
		}
	}
	return s.Store.PublishFork(ctx, batch, prepare)
}

func TestForkPublicationAfterParentDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	store := &fencedPublicationStore{Store: openStore(t, path)}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	backend := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = backend.Close() })
	svc := session.NewService(store, echoRegistry(t, backend))
	client := serveSessions(t, svc)
	parent, err := svc.CreateSession(t.Context(), &v1.CreateSessionRequest{Session: &v1.Session{Model: "chosen"}})
	if err != nil {
		t.Fatal(err)
	}
	uid := parent.GetMetadata().GetUid()
	var called bool
	store.beforePublication = func() error {
		called = true
		if _, err := svc.DeleteSession(t.Context(), &v1.DeleteSessionRequest{Uid: uid}); err != nil {
			return err
		}
		for _, name := range []string{"one", "two"} {
			var childUID string
			if err := db.QueryRow(`SELECT session FROM sessions WHERE parent_uid=? AND name=?`, uid, name).Scan(&childUID); err != nil {
				return err
			}
			if head, err := store.Session(childUID).Head(); err != nil || head == 0 {
				t.Errorf("before publication: child %s journal head = %d, %v; want committed records", name, head, err)
			}
			assertForkChildUnknown(t, client, childUID)
		}
		page, err := client.ListSessions(t.Context(), &v1.ListSessionsRequest{PageSize: 1})
		if err != nil {
			return err
		}
		if len(page.GetSessions()) != 0 || page.GetNextPageToken() != "" {
			t.Errorf("after parent Delete but before publication, List = %v; want no sessions or continuation", page)
		}
		return nil
	}
	fork, err := svc.Fork(t.Context(), &v1.ForkRequest{Session: uid, Count: 2, ChildNames: []string{"one", "two"}})
	if err != nil || !called || len(fork.GetChildren()) != 2 {
		t.Fatalf("Fork after Delete committed: children=%v, barrier=%t, error=%v", fork, called, err)
	}
	page, err := svc.ListSessions(t.Context(), &v1.ListSessionsRequest{})
	if err != nil || len(page.GetSessions()) != 2 {
		t.Fatalf("after publication: List = %v, %v; want both children", page, err)
	}
	if err := store.RecoverForks(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i, child := range fork.GetChildren() {
		childUID := child.GetMetadata().GetUid()
		got, err := svc.GetSession(t.Context(), &v1.GetSessionRequest{Uid: childUID})
		if err != nil || got.GetParentUid() != uid || got.GetModel() != "chosen" || got.GetMetadata().GetName() != []string{"one", "two"}[i] {
			t.Errorf("published child %d missing inherited metadata: %v, %v", i, got, err)
		}
		if replay, err := client.Replay(t.Context(), &v1.ReplayRequest{Session: childUID}); err != nil {
			t.Errorf("published child %d Replay: %v", i, err)
		} else if _, err := replay.Recv(); err != nil {
			t.Errorf("published child %d missing Replay records: %v", i, err)
		}
		if _, err := svc.Resume(t.Context(), &v1.ResumeRequest{Session: childUID}); err != nil {
			t.Errorf("published child %d cannot Resume after parent deletion: %v", i, err)
		}
	}
}

func TestForkCanceledAtPublication(t *testing.T) {
	store := &fencedPublicationStore{Store: openStore(t, ":memory:")}
	backend := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = backend.Close() })
	svc := session.NewService(store, echoRegistry(t, backend))
	parent, err := svc.CreateSession(t.Context(), &v1.CreateSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// End the request at the publication boundary; the real PublishFork receives the canceled
	// context, not a synthetic error. Call through the embedded service, not the gRPC transport.
	store.beforePublication = func() error { cancel(); return nil }
	resp, err := svc.Fork(ctx, &v1.ForkRequest{Session: parent.GetMetadata().GetUid(), Count: 2})
	if resp != nil || status.Code(err) != codes.Canceled || !errors.Is(err, context.Canceled) {
		t.Errorf("Fork = %v, %v; want Canceled retaining context.Canceled", resp, err)
	}
	if page, err := svc.ListSessions(t.Context(), &v1.ListSessionsRequest{}); err != nil || len(page.GetSessions()) != 1 {
		t.Errorf("List after canceled publication = %v, %v; want only the parent", page, err)
	}
}

func TestForkPublicationFaultLeavesNoVisibleChildren(t *testing.T) {
	for name, fault := range map[string]string{
		"prepare": `UPDATE sessions SET annotations='invalid JSON' WHERE name='two'`,
		"commit": `CREATE TRIGGER fail_second_child BEFORE UPDATE OF fork_batch ON sessions
			WHEN OLD.name='two' AND NEW.fork_batch='' BEGIN SELECT RAISE(FAIL, 'publish fault'); END`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal.db")
			store := &fencedPublicationStore{Store: openStore(t, path)}
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			store.beforePublication = func() error {
				_, err := db.Exec(fault)
				return err
			}
			backend := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = backend.Close() })
			svc := session.NewService(store, echoRegistry(t, backend))
			parent, err := svc.CreateSession(t.Context(), &v1.CreateSessionRequest{})
			if err != nil {
				t.Fatal(err)
			}
			uid := parent.GetMetadata().GetUid()
			if _, err := svc.Fork(t.Context(), &v1.ForkRequest{Session: uid, Count: 2, ChildNames: []string{"one", "two"}}); status.Code(err) != codes.Internal {
				t.Errorf("Fork = %v, want Internal", err)
			}
			if page, err := svc.ListSessions(t.Context(), &v1.ListSessionsRequest{}); err != nil || len(page.GetSessions()) != 1 || page.GetSessions()[0].GetMetadata().GetUid() != uid {
				t.Errorf("List after failed publication = %v, %v; want only the parent", page, err)
			}
			for _, child := range []string{"one", "two"} {
				var id string
				if err := db.QueryRow(`SELECT session FROM sessions WHERE parent_uid=? AND name=?`, uid, child).Scan(&id); err != nil {
					t.Fatal(err)
				}
				assertForkTombstone(t, store.Store, id)
			}
		})
	}
}

func TestForkLostReplyLeavesPublishedBatch(t *testing.T) {
	store := openStore(t, filepath.Join(t.TempDir(), "journal.db"))
	backend := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = backend.Close() })
	var dropped atomic.Bool
	client := serveSessions(t, session.NewService(store, echoRegistry(t, backend)), grpc.UnaryInterceptor(
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			resp, err := next(ctx, req)
			if err == nil && info.FullMethod == v1.Sessions_Fork_FullMethodName && dropped.CompareAndSwap(false, true) {
				return nil, status.Error(codes.Unavailable, "injected loss after publication")
			}
			return resp, err
		}))
	parent, err := client.CreateSession(t.Context(), &v1.CreateSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	uid := parent.GetMetadata().GetUid()
	req := &v1.ForkRequest{Session: uid, Count: 2}
	if _, err := client.Fork(t.Context(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("first Fork = %v, want lost reply", err)
	}
	page, err := client.ListSessions(t.Context(), &v1.ListSessionsRequest{})
	if err != nil || len(page.GetSessions()) != 3 {
		t.Fatalf("after lost reply: List = %v, %v; want parent and both children", page, err)
	}
	for _, s := range page.GetSessions() {
		if s.GetMetadata().GetUid() != uid && s.GetParentUid() != uid {
			t.Fatalf("unexpected child: %v", s)
		}
	}
	if retry, err := client.Fork(t.Context(), req); err != nil || len(retry.GetChildren()) != 2 {
		t.Fatalf("retry: Fork = %v, %v; want a new batch", retry, err)
	}
	if page, err := client.ListSessions(t.Context(), &v1.ListSessionsRequest{}); err != nil || len(page.GetSessions()) != 5 {
		t.Errorf("after retry: List = %v, %v; want parent and four children", page, err)
	}
}

type busyPublicationRuntime struct {
	*local.Backend
	forks    int
	busyAt   int
	failure  error
	evidence bool
	worker   string
}

func (b *busyPublicationRuntime) CleanupResources(_ api.CleanupOperation, uid string) []api.CleanupResource {
	return []api.CleanupResource{{Reference: "tag/" + uid, Borrower: "actor/" + uid}, {Reference: "actor/" + uid}}
}

func (b *busyPublicationRuntime) Fork(ctx context.Context, ref api.SnapshotRef, opts api.ForkOpts) (api.Incarnation, error) {
	b.forks++
	if b.forks%b.busyAt == 0 {
		inc := api.Incarnation{Worker: b.worker}
		if b.evidence {
			var err error
			inc.Cleanup, err = api.NewCleanupEvidence([]api.CleanupResource{{Reference: "actor/" + opts.ChildSessionUID, UID: "actor-uid"}})
			if err != nil {
				return api.Incarnation{}, err
			}
		}
		return inc, b.failure
	}
	return b.Backend.Fork(ctx, ref, opts)
}

func TestRefusedForkRetriesLeaveNoChildRows(t *testing.T) {
	busy := &api.ForkBusyNoEffect{Err: api.ErrComputeBusy}
	for _, tc := range []struct {
		name        string
		busyAt      int
		failure     error
		evidence    bool
		worker      string
		failDiscard bool
		want        [6]int // sessions, events, attempts, resources, borrower edges, proven UIDs
	}{
		{name: "no effect on first child", busyAt: 1, failure: busy},
		{name: "unmarked busy without evidence", busyAt: 1, failure: api.ErrComputeBusy, want: [6]int{50, 50, 10, 20, 10, 0}},
		{name: "unmarked busy with evidence", busyAt: 1, failure: api.ErrComputeBusy, evidence: true, want: [6]int{50, 50, 10, 20, 10, 10}},
		{name: "marker with contradictory evidence", busyAt: 1, failure: busy, evidence: true, want: [6]int{50, 50, 10, 20, 10, 10}},
		{name: "marker with contradictory worker", busyAt: 1, failure: busy, worker: "worker-1", want: [6]int{50, 50, 10, 20, 10, 0}},
		{name: "nested marker is not an attestation", busyAt: 1, failure: errors.Join(api.ErrComputeBusy, busy), want: [6]int{50, 50, 10, 20, 10, 0}},
		{name: "failed discard rolls back and tombstones", busyAt: 1, failure: busy, failDiscard: true, want: [6]int{50, 50, 10, 20, 10, 0}},
		{name: "no effect after an earlier success", busyAt: 2, failure: busy, want: [6]int{50, 60, 20, 20, 10, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal.db")
			store := openStore(t, path)
			db := deletionSQL(t, path)
			backend := &busyPublicationRuntime{Backend: local.New(echoagent.Harness{}), busyAt: tc.busyAt, failure: tc.failure, evidence: tc.evidence, worker: tc.worker}
			t.Cleanup(func() { _ = backend.Close() })
			svc := session.NewService(store, echoRegistry(t, backend))
			parent, err := svc.CreateSession(t.Context(), &v1.CreateSessionRequest{})
			if err != nil {
				t.Fatal(err)
			}
			counts := func() (n [6]int) {
				t.Helper()
				if err := db.QueryRow(`SELECT (SELECT count(*) FROM sessions), (SELECT count(*) FROM events),
					(SELECT count(*) FROM allocations), (SELECT count(*) FROM allocation_resources),
					(SELECT count(*) FROM allocation_borrowers), (SELECT count(*) FROM allocation_resources WHERE uid != '')`).
					Scan(&n[0], &n[1], &n[2], &n[3], &n[4], &n[5]); err != nil {
					t.Fatal(err)
				}
				return n
			}
			before := counts()
			if tc.failDiscard {
				// The session DELETE is last: the transaction must restore the plan rows.
				if _, err := db.Exec(`CREATE TRIGGER refuse_fork_discard BEFORE DELETE ON sessions
					WHEN OLD.fork_batch != '' BEGIN SELECT RAISE(ABORT, 'injected discard fault'); END`); err != nil {
					t.Fatal(err)
				}
			}
			for range 10 {
				resp, err := svc.Fork(t.Context(), &v1.ForkRequest{Session: parent.GetMetadata().GetUid(), Count: 5})
				if resp != nil || status.Code(err) != codes.Aborted || !errors.Is(err, api.ErrComputeBusy) {
					t.Fatalf("Fork = %v, %v; want Aborted preserving ErrComputeBusy", resp, err)
				}
			}
			if backend.forks != 10*tc.busyAt {
				t.Errorf("runtime Fork calls = %d; want %d", backend.forks, 10*tc.busyAt)
			}
			after := counts()
			var delta [6]int
			for i := range delta {
				delta[i] = after[i] - before[i]
			}
			if delta != tc.want {
				t.Errorf("refused Fork retries: table counts %v -> %v, want delta %v", before, after, tc.want)
			}
		})
	}
}

// The second runtime call simulates an actor create whose result the caller never
// learned. Only the first child returns ownership evidence.
type partialForkResources struct {
	*local.Backend
	children []string
	releases []api.CleanupResource
	stops    []string
	crash    bool
}

var errLostForkReply = errors.New("lost child create reply")

func (*partialForkResources) CleanupKey() string { return "fork-backend" }
func (*partialForkResources) CleanupResources(_ api.CleanupOperation, uid string) []api.CleanupResource {
	return []api.CleanupResource{{Reference: "tag:" + uid, Borrower: "actor:" + uid}, {Reference: "actor:" + uid}}
}

func (b *partialForkResources) Fork(_ context.Context, _ api.SnapshotRef, opts api.ForkOpts) (api.Incarnation, error) {
	uid := opts.ChildSessionUID
	b.children = append(b.children, uid)
	if len(b.children) == 2 {
		if b.crash {
			// No Go defers, SQLite Close, or successful allocation reply.
			os.Exit(91)
		}
		return api.Incarnation{}, errLostForkReply
	}
	evidence, err := api.NewCleanupEvidence([]api.CleanupResource{
		{Reference: "tag:" + uid, Borrower: "actor:" + uid, UID: "tag-uid"},
		{Reference: "actor:" + uid, UID: "actor-uid"},
	})
	return api.Incarnation{ID: uid, Cleanup: evidence}, err
}

func (b *partialForkResources) ReleaseResource(_ context.Context, key string, resource api.CleanupResource) error {
	if key != b.CleanupKey() {
		return api.ErrCleanupResource
	}
	b.releases = append(b.releases, resource)
	return nil
}

func (b *partialForkResources) Stop(_ context.Context, inc api.Incarnation) error {
	b.stops = append(b.stops, inc.ID)
	return nil
}

func TestForkFailureRetainsHiddenTombstonesAndOwnershipOnReopen(t *testing.T) {
	if path := os.Getenv("SESSIONS_TEST_FORK_PROCESS_JOURNAL"); path != "" {
		forkPublicationChildProcess(t, path, os.Getenv("SESSIONS_TEST_FORK_PROCESS_EXIT") == "crash")
		return
	}
	for _, mode := range []string{"after-failure", "crash"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal.db")
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestForkFailureRetainsHiddenTombstonesAndOwnershipOnReopen$")
			cmd.Env = append(os.Environ(), "SESSIONS_TEST_FORK_PROCESS_JOURNAL="+path, "SESSIONS_TEST_FORK_PROCESS_EXIT="+mode)
			out, err := cmd.CombinedOutput()
			if mode == "crash" {
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 91 {
					t.Fatalf("expected process exit inside second Fork: %v\n%s", err, out)
				}
			} else if err != nil {
				// Inspect the reopened state even if the child's exact-release assertion failed.
				t.Errorf("fork process: %v\n%s", err, out)
			}
			assertReopenedFork(t, path, mode == "crash")
		})
	}
}

const forkTestParent = "fork-test-parent"

func forkPublicationChildProcess(t *testing.T, path string, crash bool) {
	t.Helper()
	store := openStore(t, path)
	if err := store.PutSession(sqlitelog.SessionMeta{UID: forkTestParent, Harness: "echo", ModelPolicyEligible: true}); err != nil {
		t.Fatal(err)
	}
	backend := &partialForkResources{Backend: local.New(echoagent.Harness{}), crash: crash}
	t.Cleanup(func() { _ = backend.Close() })
	svc := session.NewService(store, echoRegistry(t, backend))
	if _, err := svc.Fork(t.Context(), &v1.ForkRequest{Session: forkTestParent, Count: 3, ChildNames: []string{"one", "two", "three"}}); !errors.Is(err, errLostForkReply) {
		t.Fatalf("Fork = %v, want original runtime failure", err)
	}
	if len(backend.children) != 2 {
		t.Fatalf("runtime Fork reached %v; want two attempts", backend.children)
	}
	uid := backend.children[0]
	want := []api.CleanupResource{{Reference: "actor:" + uid, UID: "actor-uid"}, {Reference: "tag:" + uid, Borrower: "actor:" + uid, UID: "tag-uid"}}
	if !slices.Equal(backend.releases, want) || len(backend.stops) != 0 {
		t.Errorf("releases=%v want %v; legacy Stop=%v want none", backend.releases, want, backend.stops)
	}
}

func assertReopenedFork(t *testing.T, path string, crashed bool) {
	t.Helper()
	store := openStore(t, path)
	backend := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = backend.Close() })
	client := serveRegistry(t, store, echoRegistry(t, backend))
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var children [3]string
	for i, name := range []string{"one", "two", "three"} {
		if err := db.QueryRow(`SELECT session FROM sessions WHERE parent_uid=? AND name=?`, forkTestParent, name).Scan(&children[i]); err != nil {
			t.Errorf("reserved child %q missing after reopen: %v", name, err)
		}
	}
	if page, err := client.ListSessions(t.Context(), &v1.ListSessionsRequest{}); err != nil || len(page.GetSessions()) != 1 || page.GetSessions()[0].GetMetadata().GetUid() != forkTestParent {
		t.Errorf("List after reopen = %v, %v; want only the parent", page, err)
	}
	for _, uid := range children {
		if uid == "" {
			continue
		}
		assertForkChildUnknown(t, client, uid)
		if !crashed {
			assertForkTombstone(t, store, uid)
		}
	}
	for range 2 { // Recovery and each DELETE are idempotent.
		if err := store.RecoverForks(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for i, uid := range children {
		if uid == "" {
			continue
		}
		assertForkTombstone(t, store, uid)
		assertForkChildUnknown(t, client, uid)
		assertForkOwnership(t, store, db, uid, i)
	}
}

func assertUnprovisionedChildTombstone(t *testing.T, store *sqlitelog.Store, child string) {
	t.Helper()
	recs, err := store.Session(child).Read(1)
	if err != nil || len(recs) != 1 || recs[0].Event.Lifecycle == nil || recs[0].Event.Lifecycle.Kind != api.LifecycleDelete {
		t.Errorf("unprovisioned child %q must record DELETE only: %v, %v", child, recs, err)
	}
}

func assertForkTombstone(t *testing.T, store *sqlitelog.Store, uid string) {
	t.Helper()
	if err := store.Session(uid).Verify(); err != nil {
		t.Error(err)
	}
	records, err := store.Session(uid).Read(1)
	if err != nil || len(records) == 0 || records[len(records)-1].Event.Lifecycle == nil || records[len(records)-1].Event.Lifecycle.Kind != api.LifecycleDelete {
		t.Errorf("child %s missing durable DELETE: %d records, %v", uid, len(records), err)
	}
	var deletes int
	for _, r := range records {
		if r.Event.Lifecycle != nil && r.Event.Lifecycle.Kind == api.LifecycleDelete {
			deletes++
		}
	}
	if deletes != 1 {
		t.Errorf("child %s has %d DELETE records, want exactly one", uid, deletes)
	}
}

func assertForkOwnership(t *testing.T, store *sqlitelog.Store, db *sql.DB, uid string, i int) {
	t.Helper()
	attempts, err := store.Allocations(t.Context(), uid)
	switch {
	case err != nil, i == 2 && len(attempts) != 0:
		t.Errorf("child %d ownership after reopen = %+v, %v", i, attempts, err)
	case i != 2:
		if len(attempts) != 1 || attempts[0].Operation != "fork" || attempts[0].Confirmed != (i == 0) || attempts[0].ResourceID != "" {
			t.Errorf("child %d ownership after reopen = %+v", i, attempts)
			return
		}
		for _, kind := range []string{"actor", "tag"} {
			var got string
			want := ""
			if i == 0 {
				want = kind + "-uid"
			}
			if err := db.QueryRow(`SELECT uid FROM allocation_resources WHERE allocation_id=? AND reference=?`,
				attempts[0].ID, kind+":"+uid).Scan(&got); err != nil || got != want {
				t.Errorf("child %d %s UID = %q, %v; want %q", i, kind, got, err, want)
			}
		}
	}
}

func assertForkChildUnknown(t *testing.T, client v1.SessionsClient, uid string) {
	t.Helper()
	if replay, err := client.Replay(t.Context(), &v1.ReplayRequest{Session: uid}); err != nil {
		t.Errorf("hidden child Replay: %v", err)
	} else if _, err := replay.Recv(); !errors.Is(err, io.EOF) {
		t.Errorf("hidden child Replay = %v; want no records", err)
	}
	if _, err := client.DeleteSession(t.Context(), &v1.DeleteSessionRequest{Uid: uid}); status.Code(err) != codes.NotFound {
		t.Errorf("hidden child Delete = %v, want NotFound", err)
	}
	if _, err := client.GetSession(t.Context(), &v1.GetSessionRequest{Uid: uid}); status.Code(err) != codes.NotFound {
		t.Errorf("hidden child %s: Get = %v, want NotFound", uid, err)
	}
	if updates, err := collectPublicExec(client, &v1.ExecRequest{Session: uid}); status.Code(err) != codes.NotFound || len(updates) != 0 {
		t.Errorf("hidden child %s: Exec = %d updates, %v, want NotFound before any frame", uid, len(updates), err)
	}
	if _, err := client.Resume(t.Context(), &v1.ResumeRequest{Session: uid}); status.Code(err) != codes.NotFound {
		t.Errorf("hidden child %s: Resume = %v, want NotFound", uid, err)
	}
	if _, err := client.Fork(t.Context(), &v1.ForkRequest{Session: uid}); status.Code(err) != codes.NotFound {
		t.Errorf("hidden child %s: Fork = %v, want NotFound", uid, err)
	}
}

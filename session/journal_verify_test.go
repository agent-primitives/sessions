package session_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/runtime/local"
	"github.com/agent-primitives/sessions/wire"
)

// A journal whose hash chain fails verification is DATA_LOSS on Exec, Resume, Suspend and
// Fork (CHAIN-12), and none of them calls the model or writes the journal.
func TestTamperedJournalIsDataLoss(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	store := openStore(t, path)
	db := deletionSQL(t, path)
	var models atomic.Int32
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	var snapshots atomic.Int32
	backend := &memoryBackend{Backend: inner, onSnapshot: func() { snapshots.Add(1) }}
	registry, err := placement.NewRegistry("echo", map[string]*placement.Placer{"echo": placement.New(backend,
		func(ctx context.Context, req api.ModelRequest) (api.ModelResponse, error) {
			models.Add(1)
			return echoagent.Model(ctx, req)
		})})
	if err != nil {
		t.Fatal(err)
	}
	client := serveRegistry(t, store, registry)
	created, err := client.CreateSession(t.Context(), &v1.CreateSessionRequest{Session: &v1.Session{}})
	if err != nil {
		t.Fatal(err)
	}
	uid := created.GetMetadata().GetUid()
	exec := func() error {
		stream, err := client.Exec(t.Context(), &v1.ExecRequest{Session: uid, Inputs: []*v1.Message{wire.MessageToProto(api.TextMessage("user", "hi"))}})
		if err == nil {
			err = drainExec(stream)
		}
		return err
	}
	if err := exec(); err != nil {
		t.Fatal(err)
	}

	// The record before END is the turn's OUTPUT.
	head, err := store.Session(uid).Head()
	if err != nil {
		t.Fatal(err)
	}
	tamperEvent(t, db, uid, head-1, func(ev *api.Event) {
		if ev.Kind != api.EventOutput {
			t.Fatalf("seq %d is %v, want OUTPUT", head-1, ev.Kind)
		}
		ev.Message = api.TextMessage(ev.Message.Role, "tampered")
	})

	before := journalRows(t, db, uid)
	beforeCounts := journalTableCounts(t, db)
	models.Store(0)
	for _, operation := range []string{"Exec", "Resume", "Suspend", "Fork"} {
		var err error
		switch operation {
		case "Exec":
			err = exec()
		case "Resume":
			_, err = client.Resume(t.Context(), &v1.ResumeRequest{Session: uid})
		case "Suspend":
			_, err = client.Suspend(t.Context(), &v1.SuspendRequest{Session: uid})
		case "Fork":
			_, err = client.Fork(t.Context(), &v1.ForkRequest{Session: uid})
		}
		if status.Code(err) != codes.DataLoss {
			t.Errorf("%s = %v, want DATA_LOSS", operation, err)
		}
	}
	if n := models.Load(); n != 0 {
		t.Errorf("model calls = %d", n)
	}
	if n := snapshots.Load(); n != 0 {
		t.Errorf("snapshot calls = %d", n)
	}
	if after := journalRows(t, db, uid); !reflect.DeepEqual(after, before) {
		t.Errorf("journal changed: %d records -> %d", len(before), len(after))
	}
	if afterCounts := journalTableCounts(t, db); afterCounts != beforeCounts {
		t.Errorf("pre-runtime refusals changed [sessions, events] counts %v -> %v", beforeCounts, afterCounts)
	}
}

func journalTableCounts(t *testing.T, db *sql.DB) (counts [2]int) {
	t.Helper()
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM sessions), (SELECT count(*) FROM events)`).Scan(&counts[0], &counts[1]); err != nil {
		t.Fatal(err)
	}
	return counts
}

// Memory Suspend verifies before it mints a publication fence. A tampered refusal must not
// supersede the journal's current writer even though no event is appended.
func TestTamperedMemorySuspendDoesNotMintFence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	store := openStore(t, path)
	db := deletionSQL(t, path)
	inner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = inner.Close() })
	var snapshots atomic.Int32
	registry, err := placement.NewRegistry("echo", map[string]*placement.Placer{
		"echo": placement.New(&memoryBackend{Backend: inner, onSnapshot: func() { snapshots.Add(1) }}, echoagent.Model),
	})
	if err != nil {
		t.Fatal(err)
	}
	client := serveRegistry(t, store, registry)
	uid := mustCreate(t, client)
	if err := execOn(t.Context(), client, uid, ""); err != nil {
		t.Fatal(err)
	}
	log := store.Session(uid)
	head, err := log.Head()
	if err != nil {
		t.Fatal(err)
	}
	var beforeFence int64
	if err := db.QueryRow(`SELECT fence FROM sessions WHERE session = ?`, uid).Scan(&beforeFence); err != nil {
		t.Fatal(err)
	}
	tamperEvent(t, db, uid, head-1, func(ev *api.Event) {
		if ev.Kind != api.EventOutput {
			t.Fatalf("seq %d is %v, want OUTPUT", head-1, ev.Kind)
		}
		ev.Message = api.TextMessage(ev.Message.Role, "tampered")
	})

	if _, err := client.Suspend(t.Context(), &v1.SuspendRequest{Session: uid}); status.Code(err) != codes.DataLoss {
		t.Fatalf("Suspend = %v, want DATA_LOSS", err)
	}
	var afterFence int64
	if err := db.QueryRow(`SELECT fence FROM sessions WHERE session = ?`, uid).Scan(&afterFence); err != nil {
		t.Fatal(err)
	}
	if beforeFence != afterFence || snapshots.Load() != 0 {
		t.Fatalf("tampered Suspend changed fence %d -> %d or took %d snapshot(s)",
			beforeFence, afterFence, snapshots.Load())
	}
}

// Exec and Resume allocate compute before their controller verifies the journal. If verification
// fails and ownership cannot be trusted, the fixed RT-7 warning survives the DATA_LOSS mapping.
func TestTamperedJournalReportsComputeLeftRunning(t *testing.T) {
	for _, operation := range []string{"Exec", "Resume"} {
		t.Run(operation, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal.db")
			store := openStore(t, path)
			db := deletionSQL(t, path)
			inner := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = inner.Close() })
			// Hide CleanupRuntime so placement has to report compute whose ownership a tampered journal
			// cannot establish.
			backend := struct{ placement.Backend }{inner}
			registry, err := placement.NewRegistry("echo", map[string]*placement.Placer{
				"echo": placement.New(backend, echoagent.Model),
			})
			if err != nil {
				t.Fatal(err)
			}
			client := serveRegistry(t, store, registry)
			uid := mustCreate(t, client)
			if err := execOn(t.Context(), client, uid, ""); err != nil {
				t.Fatal(err)
			}
			if operation == "Resume" {
				if _, err := client.Suspend(t.Context(), &v1.SuspendRequest{Session: uid}); err != nil {
					t.Fatal(err)
				}
			}
			log := store.Session(uid)
			head, err := log.Head()
			if err != nil {
				t.Fatal(err)
			}
			tamperEvent(t, db, uid, head-1, func(ev *api.Event) {
				ev.Message = api.TextMessage("assistant", "tampered")
			})

			if operation == "Exec" {
				err = execOn(t.Context(), client, uid, "")
			} else {
				_, err = client.Resume(t.Context(), &v1.ResumeRequest{Session: uid})
			}
			message := status.Convert(err).Message()
			if status.Code(err) != codes.DataLoss || !strings.Contains(message, "may still be running") ||
				!strings.Contains(message, uid) {
				t.Fatalf("%s = %v, want DATA_LOSS with fixed compute-left-running report", operation, err)
			}
		})
	}
}

// Suspend must verify approval evidence before using its recorded harness for routing. Otherwise a
// changed memory invocation could redirect to a served stateless Placer and skip memory validation.
func TestTamperedApprovalCannotRerouteSuspendPastVerification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	store := openStore(t, path)
	db := deletionSQL(t, path)
	memoryInner := local.New(echoagent.Harness{})
	statelessInner := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = memoryInner.Close() })
	t.Cleanup(func() { _ = statelessInner.Close() })
	var memorySnapshots atomic.Int32
	memory := &memoryBackend{Backend: memoryInner, onSnapshot: func() { memorySnapshots.Add(1) }}
	stateless := &publicGateBackend{Backend: statelessInner}
	registry, err := placement.NewRegistry("memory", map[string]*placement.Placer{
		"memory":    placement.New(memory, echoagent.Model),
		"stateless": placement.New(stateless, echoagent.Model),
	})
	if err != nil {
		t.Fatal(err)
	}
	client := serveRegistry(t, store, registry)
	uid, err := createOn(t.Context(), client, "memory")
	if err != nil {
		t.Fatal(err)
	}
	log := store.Session(uid)
	seedPublicGate(t, log, "memory", api.EventApprovalRequest)
	var beforeFence int64
	if err := db.QueryRow(`SELECT fence FROM sessions WHERE session = ?`, uid).Scan(&beforeFence); err != nil {
		t.Fatal(err)
	}
	tamperEvent(t, db, uid, 1, func(ev *api.Event) {
		if ev.Kind != api.EventExecutionStart || ev.ExecutionStart == nil {
			t.Fatalf("seq 1 is %v, want EXECUTION_START", ev.Kind)
		}
		ev.ExecutionStart.Harness = "stateless"
	})
	before := journalRows(t, db, uid)

	if _, err := client.Suspend(t.Context(), &v1.SuspendRequest{Session: uid}); status.Code(err) != codes.DataLoss {
		t.Fatalf("Suspend = %v, want DATA_LOSS before trusting the tampered route", err)
	}
	var afterFence int64
	if err := db.QueryRow(`SELECT fence FROM sessions WHERE session = ?`, uid).Scan(&afterFence); err != nil {
		t.Fatal(err)
	}
	if beforeFence != afterFence || !reflect.DeepEqual(before, journalRows(t, db, uid)) {
		t.Fatalf("tampered routed Suspend changed fence or journal: fence %d -> %d", beforeFence, afterFence)
	}
	if memorySnapshots.Load() != 0 || stateless.ioCounts() != ([4]int32{}) {
		t.Fatalf("tampered routed Suspend reached a runtime: memory snapshots=%d stateless IO=%v",
			memorySnapshots.Load(), stateless.ioCounts())
	}
}

// A pending approval is parked or repaired without running the controller, so placement verifies
// the chain itself: a recorded request or a call-only cut whose TOOL_CALL changed in storage is
// DATA_LOSS on Resume and on input-less Exec recovery, with no pending approval served, no
// Describe, no compute and no repair record.
func TestTamperedJournalRefusesApprovalParkAndRepair(t *testing.T) {
	for _, cut := range []api.EventKind{api.EventToolCall, api.EventApprovalRequest} {
		t.Run(string(cut), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal.db")
			store := openStore(t, path)
			db := deletionSQL(t, path)
			r, b := publicGateRegistry(t, &publicGateHarness{}, nil)
			c := serveRegistry(t, store, r)
			uid := mustCreate(t, c)
			seedPublicGate(t, store.Session(uid), "gate", cut)
			tamperEvent(t, db, uid, 2, func(ev *api.Event) {
				if ev.Kind != api.EventToolCall {
					t.Fatalf("seq 2 is %v, want TOOL_CALL", ev.Kind)
				}
				ev.ToolCall.Args = map[string]any{"path": "/etc/passwd"}
			})
			before := journalRows(t, db, uid)
			if _, err := c.Resume(t.Context(), &v1.ResumeRequest{Session: uid}); status.Code(err) != codes.DataLoss {
				t.Errorf("Resume = %v, want DATA_LOSS", err)
			}
			// Exec sends the session frame before the turn runs; nothing after it is served.
			frames, err := collectPublicExec(c, &v1.ExecRequest{Session: uid})
			if status.Code(err) != codes.DataLoss {
				t.Errorf("input-less Exec = %v, want DATA_LOSS", err)
			}
			if len(frames) != 1 || frames[0].GetSession() == nil {
				t.Errorf("input-less Exec sent %v, want only the leading session frame", frames)
			}
			if after := journalRows(t, db, uid); !reflect.DeepEqual(after, before) {
				t.Errorf("journal changed: %d records -> %d", len(before), len(after))
			}
			if b.ioCounts() != ([4]int32{}) {
				t.Errorf("runtime reached: %v", b.ioCounts())
			}
		})
	}
}

// tamperEvent rewrites the stored event at seq, keeping its prev_hash and hash.
func tamperEvent(t *testing.T, db *sql.DB, uid string, seq int64, change func(*api.Event)) {
	t.Helper()
	var blob []byte
	if err := db.QueryRow(`SELECT event FROM events WHERE session = ? AND seq = ?`, uid, seq).Scan(&blob); err != nil {
		t.Fatal(err)
	}
	pb := &v1.Event{}
	if err := proto.Unmarshal(blob, pb); err != nil {
		t.Fatal(err)
	}
	ev := wire.EventFromProto(pb)
	change(&ev)
	blob, err := proto.Marshal(wire.EventToProto(ev))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE events SET event = ? WHERE session = ? AND seq = ?`, blob, uid, seq); err != nil {
		t.Fatal(err)
	}
}

// journalRows is every stored column of a session's events.
func journalRows(t *testing.T, db *sql.DB, uid string) [][]any {
	t.Helper()
	rows, err := db.Query(`SELECT seq, prev_hash, hash, fence, event FROM events WHERE session = ? ORDER BY seq`, uid)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][]any
	for rows.Next() {
		var (
			seq, fence int64
			prev, hash string
			event      []byte
		)
		if err := rows.Scan(&seq, &prev, &hash, &fence, &event); err != nil {
			t.Fatal(err)
		}
		out = append(out, []any{seq, prev, hash, fence, event})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

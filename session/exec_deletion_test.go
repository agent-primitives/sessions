package session_test

import (
	"context"
	"net"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/session"
	"github.com/agent-primitives/sessions/sqlitelog"
)

// deletingStore deletes a session just before the numbered head read or writable check of its journal.
type deletingStore struct {
	*sqlitelog.Store
	calls, at int
	deleted   bool
}

func (s *deletingStore) SessionLog(uid string) eventlog.SessionJournal {
	return deletingJournal{Log: s.Session(uid), store: s, uid: uid}
}

type deletingJournal struct {
	*sqlitelog.Log
	store *deletingStore
	uid   string
}

func (l deletingJournal) step() {
	if l.store.calls++; l.store.calls == l.store.at {
		l.store.deleted = true
		if _, err := l.store.DeleteSession(context.Background(), l.uid); err != nil {
			panic(err)
		}
	}
}

func (l deletingJournal) CheckWritable() error { l.step(); return l.Log.CheckWritable() }
func (l deletingJournal) Head() (int64, error) { l.step(); return l.Log.Head() }

// An input-less Exec that recovers a decided approval compares its cursor in the service, inside the
// placement guard. A deletion that moves the head there is reported as one, not as a stale cursor.
func TestInputlessExecReportsDeletionBeforeCursorChecks(t *testing.T) {
	for at := 1; ; at++ {
		store := &deletingStore{Store: openStore(t, ":memory:")}
		r, _ := publicGateRegistry(t, &publicGateHarness{}, func(_ context.Context, _ controller.ToolCallContext, call api.ToolCall) (api.ToolResult, error) {
			return api.ToolResult{ID: call.ID}, nil
		})
		lis, srv := bufconn.Listen(1<<20), grpc.NewServer()
		v1.RegisterSessionsServer(srv, session.NewService(store, r))
		go func() { _ = srv.Serve(lis) }()
		conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
		if err != nil {
			t.Fatal(err)
		}
		c := v1.NewSessionsClient(conn)
		uid := mustCreate(t, c)
		seedPublicGate(t, store.Session(uid), "gate", api.EventApprovalResult)
		head, err := store.Session(uid).Head()
		if err != nil {
			t.Fatal(err)
		}
		store.calls, store.at = 0, at
		_, err = collectPublicExec(c, &v1.ExecRequest{Session: uid, ExpectedLastSeq: &head})
		_ = conn.Close()
		srv.Stop()
		if !store.deleted {
			if err != nil || at < 4 {
				t.Fatalf("Exec without a deletion = %v after %d calls", err, at-1)
			}
			return
		}
		st, reason := status.Convert(err), ""
		for _, d := range st.Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok {
				reason = info.Reason
			}
		}
		if st.Code() != codes.FailedPrecondition || reason != "SESSION_DELETED" {
			t.Errorf("deletion before call %d: Exec = %v reason=%q, want FAILED_PRECONDITION/SESSION_DELETED", at, err, reason)
		}
	}
}

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/client"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/runtime/local"
	"github.com/agent-primitives/sessions/sqlitelog"
)

const embeddedForkCrash = 91

type crashOnForkBackend struct{ *local.Backend }

func (*crashOnForkBackend) Fork(context.Context, api.SnapshotRef, api.ForkOpts) (api.Incarnation, error) {
	// ReserveFork has committed the entire batch. Exit before RPC rollback or Store.Close.
	os.Exit(embeddedForkCrash)
	return api.Incarnation{}, nil
}

func TestEmbeddedStartupRecoversInterruptedFork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const subprocessJournal = "AGENTCTL_TEST_FORK_CRASH_JOURNAL"
	if journal := os.Getenv(subprocessJournal); journal != "" {
		backend := &crashOnForkBackend{Backend: local.New(echoagent.Harness{})}
		c, cleanup, err := dialEmbedded(&config{journal: journal, project: sqlitelog.DefaultProject}, slog.Default(), backend)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()
		parent, err := c.CreateSession(ctx, &v1.Session{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.Fork(ctx, parent.GetMetadata().GetUid(), client.ForkOptions{Count: 2, Names: []string{"one", "two"}})
		t.Fatalf("Fork returned without process exit: %v", err)
	}

	journal := filepath.Join(t.TempDir(), "journal.db")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmbeddedStartupRecoversInterruptedFork$")
	cmd.Env = append(os.Environ(), subprocessJournal+"="+journal)
	out, err := cmd.CombinedOutput()
	if cmd.Process != nil {
		_ = os.Remove(filepath.Join(os.TempDir(), fmt.Sprintf("agentctl-%d.sock", cmd.Process.Pid)))
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != embeddedForkCrash {
		t.Fatalf("expected process exit inside runtime Fork: %v\n%s", err, out)
	}

	db, err := sql.Open("sqlite", journal)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var children [2]string
	for i, name := range []string{"one", "two"} {
		err := db.QueryRowContext(ctx, `SELECT session FROM sessions
			WHERE name=? AND fork_batch != '' AND deletion_state='ACTIVE'`, name).Scan(&children[i])
		if err != nil {
			t.Fatalf("after crash, missing hidden ACTIVE child %q: %v", name, err)
		}
	}

	// Reopen through the production embedded path, with no subsequent Fork to claim the slot.
	c, cleanup, err := dial(&config{journal: journal, project: sqlitelog.DefaultProject})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	view, err := sqlitelog.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	for _, uid := range children {
		var state string
		if err := db.QueryRowContext(ctx, `SELECT deletion_state FROM sessions WHERE session=?`, uid).Scan(&state); err != nil || state != string(api.DeletionPending) {
			t.Errorf("after embedded restart, child %s state = %q, %v; want %s", uid, state, err, api.DeletionPending)
		}
		logs, err := view.Session(uid).Read(1)
		if err != nil || len(logs) != 1 || logs[0].Event.Lifecycle == nil || logs[0].Event.Lifecycle.Kind != api.LifecycleDelete {
			t.Errorf("after embedded restart, child %s journal = %v, %v; want one DELETE", uid, logs, err)
		}
		if _, err := c.GetSession(ctx, uid); status.Code(err) != codes.NotFound {
			t.Errorf("after embedded restart, child %s GetSession = %v; want NOT_FOUND", uid, err)
		}
	}
}

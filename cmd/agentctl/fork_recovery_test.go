package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/sqlitelog"
)

const embeddedForkCrash = 91

func TestEmbeddedStartupRecoversInterruptedFork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const subprocessJournal = "AGENTCTL_TEST_FORK_CRASH_JOURNAL"
	children := []sqlitelog.SessionMeta{{UID: "child-one"}, {UID: "child-two"}}
	if journal := os.Getenv(subprocessJournal); journal != "" {
		store, err := sqlitelog.Open(journal)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReserveFork(ctx, children); err != nil {
			t.Fatal(err)
		}
		// Leave the committed reservation behind without AbortFork or Store.Close.
		os.Exit(embeddedForkCrash)
	}

	journal := filepath.Join(t.TempDir(), "journal.db")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmbeddedStartupRecoversInterruptedFork$")
	cmd.Env = append(os.Environ(), subprocessJournal+"="+journal)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != embeddedForkCrash {
		t.Fatalf("expected process exit after ReserveFork: %v\n%s", err, out)
	}

	db, err := sql.Open("sqlite", journal)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, child := range children {
		uid := child.UID
		var state string
		if err := db.QueryRowContext(ctx, `SELECT deletion_state FROM sessions
			WHERE session=? AND fork_batch != ''`, uid).Scan(&state); err != nil || state != string(api.DeletionActive) {
			t.Fatalf("after crash, reserved child %s state = %q, %v; want %s", uid, state, err, api.DeletionActive)
		}
	}

	// Reopen through the production embedded path, with no subsequent Fork to claim the slot.
	cfg := commonFlags(flag.NewFlagSet("agentctl", flag.ContinueOnError))
	if err := cfg.flags.Parse([]string{"--server=", "--journal", journal}); err != nil {
		t.Fatal(err)
	}
	c, cleanup, err := dial(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	view, err := sqlitelog.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	for _, child := range children {
		uid := child.UID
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

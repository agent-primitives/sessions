package sqlitelog_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/sqlitelog"
)

func TestRecoverForksSkipsLiveOwnerThroughSymlinks(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")
	owner := mustOpen(t, path)
	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })

	links := t.TempDir()
	dirLink, fileLink := filepath.Join(links, "dir"), filepath.Join(links, "alias.db")
	for link, target := range map[string]string{dirLink: dir, fileLink: path} {
		if err := os.Symlink(target, link); err != nil {
			if errors.Is(err, os.ErrPermission) {
				t.Skipf("symlinks unavailable: %v", err)
			}
			t.Fatal(err)
		}
	}
	for name, alias := range map[string]string{"directory": filepath.Join(dirLink, "journal.db"), "file": fileLink} {
		t.Run(name, func(t *testing.T) {
			observer := mustOpen(t, alias)
			if err := observer.RecoverForks(ctx); err != nil {
				t.Fatal(err)
			}
			if err := owner.Session("live").CheckWritable(); err != nil {
				t.Errorf("recovery through %s symlink tombstoned a live reservation: %v", name, err)
			}
		})
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch after recovery through aliases: %v", err)
	}
}

func TestReadOnlyForkOwnerSlot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open a 0444 slot for writing")
	}
	for _, operation := range []string{"recover", "reserve"} {
		t.Run(operation, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "journal.db")
			owner := mustOpen(t, path)
			peer := mustOpen(t, path)
			children := []sqlitelog.SessionMeta{{UID: "live-1"}, {UID: "live-2"}}
			batch, err := owner.ReserveFork(ctx, children)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })
			if err := os.Chmod(path+".fork-lock.1", 0o444); err != nil {
				t.Fatal(err)
			}
			put(t, peer, sqlitelog.SessionMeta{UID: "peer-can-write-journal"})

			if operation == "recover" {
				err = peer.RecoverForks(ctx)
			} else {
				var peerBatch string
				peerBatch, err = peer.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "peer-child"}})
				if peerBatch != "" {
					t.Errorf("peer claimed a batch with a read-only slot: %q", peerBatch)
					t.Cleanup(func() { _ = peer.AbortFork(context.WithoutCancel(ctx), peerBatch) })
				}
			}
			if err == nil || !strings.Contains(err.Error(), "lock fork owner slot 1: database is read-only") {
				t.Errorf("peer %s: got %v, want read-only slot error", operation, err)
			}
			for _, child := range children {
				log := owner.Session(child.UID)
				if err := log.CheckWritable(); err != nil {
					t.Errorf("peer %s changed live child %q: %v", operation, child.UID, err)
				}
				if entries, err := log.Read(1); err != nil || len(entries) != 0 {
					t.Errorf("live child %q journal changed: %v, %v", child.UID, entries, err)
				}
			}
			if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
				t.Fatalf("could not publish live batch after peer %s: %v", operation, err)
			}
		})
	}
}

func TestCloseKeepsLiveForkReservationOwned(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "journal.db")
	owner := mustOpen(t, path)
	observer := mustOpen(t, path)
	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })
	// The runtime phase runs outside any journal call. An embedding host can call Close here.
	if err := owner.Close(); !errors.Is(err, sqlitelog.ErrForksInFlight) {
		t.Errorf("Close with a live reservation: got %v, want ErrForksInFlight", err)
	}
	if err := observer.RecoverForks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := observer.Session("live").CheckWritable(); err != nil {
		t.Errorf("Close allowed recovery to tombstone a live reservation: %v", err)
	}
	fault := errors.New("injected prepare fault")
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return fault }); !errors.Is(err, fault) {
		t.Fatalf("PublishFork with failed preparation: got %v, want %v", err, fault)
	}
	if err := owner.Close(); !errors.Is(err, sqlitelog.ErrForksInFlight) {
		t.Fatalf("Close after failed publication: got %v, want ErrForksInFlight", err)
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch after refused Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("Close after publication: %v", err)
	}
	if _, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "too-late"}}); err == nil {
		t.Error("ReserveFork succeeded after Close")
	}
}

func TestReserveForkRecoversReusedOwnerSlot(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "journal.db")
	prior := mustOpen(t, path)
	batch, err := prior.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "orphan"}})
	if err != nil {
		t.Fatal(err)
	}
	abortCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := prior.AbortFork(abortCtx, batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("abandoning fork: got %v, want canceled tombstone write", err)
	}
	if err := prior.Close(); err != nil {
		t.Fatal(err)
	}

	next := mustOpen(t, path)
	// This embedding host does not run a startup scan; merely opening the store did not recover.
	if logs, err := next.Session("orphan").Read(1); err != nil || len(logs) != 0 {
		t.Fatalf("Open changed orphan journal: %v, %v", logs, err)
	}
	batch, err = next.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "new-child"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = next.AbortFork(context.WithoutCancel(ctx), batch) })
	if logs, err := next.Session("orphan").Read(1); err != nil || len(logs) != 1 || logs[0].Event.Lifecycle == nil || logs[0].Event.Lifecycle.Kind != api.LifecycleDelete {
		t.Errorf("prior reservation not tombstoned before reusing the slot: %v, %v", logs, err)
	}
	// A caller with the same DB but not the live slot cannot scan and tombstone its new batch.
	observer := mustOpen(t, path)
	if err := observer.RecoverForks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := next.Session("new-child").CheckWritable(); err != nil {
		t.Errorf("observer aborted current reservation: %v", err)
	}
	if err := next.AbortFork(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := next.Close(); err != nil {
		t.Fatalf("Close after successful abort: %v", err)
	}
}

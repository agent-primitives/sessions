package sqlitelog

import (
	"path/filepath"
	"testing"

	"github.com/agent-primitives/sessions/api"
)

func TestReserveForkRecoversReusedOwnerSlot(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "journal.db")
	prior, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = prior.ReserveFork(ctx, []SessionMeta{{UID: "orphan"}})
	if closeErr := prior.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	next, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	// This embedding host does not run a startup scan; merely opening the store did not recover.
	if logs, err := next.Session("orphan").Read(1); err != nil || len(logs) != 0 {
		t.Fatalf("Open changed orphan journal: %v, %v", logs, err)
	}
	if _, err := next.ReserveFork(ctx, []SessionMeta{{UID: "new-child"}}); err != nil {
		t.Fatal(err)
	}
	if logs, err := next.Session("orphan").Read(1); err != nil || len(logs) != 1 || logs[0].Event.Lifecycle == nil || logs[0].Event.Lifecycle.Kind != api.LifecycleDelete {
		t.Errorf("prior reservation not tombstoned before reusing the slot: %v, %v", logs, err)
	}
	// A caller with the same DB but not the live slot cannot scan and tombstone its new batch.
	observer, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	if err := observer.RecoverForks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := next.Session("new-child").CheckWritable(); err != nil {
		t.Errorf("observer aborted current reservation: %v", err)
	}
}

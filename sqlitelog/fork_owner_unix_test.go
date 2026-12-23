//go:build unix

package sqlitelog_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/agent-primitives/sessions/sqlitelog"
)

func TestForkOwnerSlotInheritsJournalMode(t *testing.T) {
	// Umask is process-wide; do not run this test in parallel.
	oldMask := syscall.Umask(0o002)
	defer syscall.Umask(oldMask)

	path := filepath.Join(t.TempDir(), "journal.db")
	owner := mustOpen(t, path)
	const want = 0o664
	if err := os.Chmod(path, want); err != nil {
		t.Fatal(err)
	}
	batch, err := owner.ReserveFork(t.Context(), []sqlitelog.SessionMeta{{UID: "child"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.Background(), batch) })
	info, err := os.Stat(path + ".fork-lock.1")
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("slot permissions = %#o, want %#o", got, want)
	}
}

func TestLongJournalRefusesNonRegularLegacyForkOwnerSlot(t *testing.T) {
	path := filepath.Join(t.TempDir(), strings.Repeat("j", 237)+".db")
	owner := mustOpen(t, path)
	legacy := path + ".fork-lock.1"
	if err := syscall.Mkfifo(legacy, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.ReserveFork(t.Context(), []sqlitelog.SessionMeta{{UID: "child"}}); err == nil || !strings.Contains(err.Error(), "legacy fork owner slot is not a regular file") {
		t.Fatalf("ReserveFork with a FIFO legacy slot = %v, want refusal", err)
	}
}

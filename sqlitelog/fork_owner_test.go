package sqlitelog_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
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
			if symlinksUnavailable(err) {
				t.Skipf("symlinks unavailable: %v", err)
			}
			t.Fatal(err)
		}
	}
	for name, alias := range map[string]string{"directory": filepath.Join(dirLink, "journal.db"), "file": fileLink} {
		t.Run(name, func(t *testing.T) {
			observer := mustOpen(t, alias)
			checkAliasRecovery(t, observer.RecoverForks(ctx))
			if err := owner.Session("live").CheckWritable(); err != nil {
				t.Errorf("recovery through %s symlink tombstoned a live reservation: %v", name, err)
			}
		})
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch after recovery through aliases: %v", err)
	}
}

func TestLongJournalNameSharesForkOwnerThroughSymlink(t *testing.T) {
	for _, length := range []int{240, 246} {
		t.Run(fmt.Sprint(length), func(t *testing.T) {
			ctx := t.Context()
			// At 240 bytes the legacy slot fits but its -journal sidecar does not. At 246
			// bytes the slot itself exceeds the usual 255-byte component limit.
			path := filepath.Join(t.TempDir(), strings.Repeat("j", length-3)+".db")
			owner := mustOpen(t, path)
			_, sidecarErr := os.Lstat(path + ".fork-lock.1-journal")
			expectBounded := false
			switch {
			case sidecarErr == nil, errors.Is(sidecarErr, os.ErrNotExist):
			case errors.Is(sidecarErr, syscall.ENAMETOOLONG), errors.Is(sidecarErr, syscall.Errno(206)):
				expectBounded = true
			default:
				t.Fatal(sidecarErr)
			}
			batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil {
				t.Fatal(err)
			}
			var bounded int
			for _, entry := range entries {
				if name := entry.Name(); strings.HasPrefix(name, ".fork-lock.") && len(name) == len(".fork-lock.")+64 {
					bounded++
				}
			}
			if expectBounded && bounded != 1 {
				t.Fatalf("bounded fork-owner slots = %d, want 1", bounded)
			}

			alias := filepath.Join(t.TempDir(), "alias.db")
			if err := os.Symlink(path, alias); err != nil {
				if symlinksUnavailable(err) {
					t.Skipf("symlinks unavailable: %v", err)
				}
				t.Fatal(err)
			}
			observer := mustOpen(t, alias)
			checkAliasRecovery(t, observer.RecoverForks(ctx))
			if err := owner.Session("live").CheckWritable(); err != nil {
				t.Fatalf("recovery through a symlink tombstoned a live reservation: %v", err)
			}
			if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
				t.Fatalf("could not publish the live batch after recovery through an alias: %v", err)
			}
		})
	}
}

func TestLongJournalCaseAliasSharesForkOwner(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), strings.Repeat("J", 237)+".db")
	owner := mustOpen(t, path)
	caseAlias := filepath.Join(filepath.Dir(path), strings.ToLower(filepath.Base(path)))
	direct, directErr := os.Stat(path)
	alias, aliasErr := os.Stat(caseAlias)
	if directErr != nil || aliasErr != nil || !os.SameFile(direct, alias) {
		t.Skip("filesystem is case-sensitive")
	}
	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })

	observer := mustOpen(t, caseAlias)
	checkAliasRecovery(t, observer.RecoverForks(ctx))
	if err := owner.Session("live").CheckWritable(); err != nil {
		t.Fatalf("recovery through a case alias tombstoned a live reservation: %v", err)
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch after recovery through a case alias: %v", err)
	}
}

func TestLongNonASCIIJournalNameFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), strings.Repeat("j", 235)+"\u00e9.db")
	owner := mustOpen(t, path)
	if _, err := os.Lstat(path + ".fork-lock.1-journal"); !testNameTooLong(err) {
		t.Skip("filesystem supports the legacy SQLite sidecar name")
	}
	if batch, err := owner.ReserveFork(t.Context(), []sqlitelog.SessionMeta{{UID: "refused"}}); batch != "" || err == nil || !strings.Contains(err.Error(), "non-ASCII journal name cannot safely use a bounded fork owner slot") {
		t.Fatalf("ReserveFork = batch %q, err %v; want non-ASCII bounded-name refusal", batch, err)
	}
}

func TestLongJournalNormalizationAliasDoesNotSplitAtNameLimit(t *testing.T) {
	dir := t.TempDir()
	var composed, decomposed string
	for n := 220; n <= 240; n++ {
		composed = filepath.Join(dir, strings.Repeat("j", n)+"\u00e9.db")
		decomposed = filepath.Join(dir, strings.Repeat("j", n)+"e\u0301.db")
		_, composedErr := os.Lstat(composed + ".fork-lock.1-journal")
		_, decomposedErr := os.Lstat(decomposed + ".fork-lock.1-journal")
		if errors.Is(composedErr, os.ErrNotExist) && testNameTooLong(decomposedErr) {
			break
		}
		composed, decomposed = "", ""
	}
	if composed == "" {
		t.Skip("filesystem has no NFC/NFD component-length boundary in the test range")
	}
	if err := os.WriteFile(decomposed, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	composedInfo, composedErr := os.Stat(composed)
	decomposedInfo, decomposedErr := os.Stat(decomposed)
	if composedErr != nil || decomposedErr != nil || !os.SameFile(composedInfo, decomposedInfo) {
		t.Skip("filesystem does not treat the NFC and NFD spellings as aliases")
	}

	ctx := t.Context()
	observer := mustOpen(t, decomposed)
	if refused, err := observer.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "refused"}}); refused != "" || err == nil || !strings.Contains(err.Error(), "non-ASCII journal name cannot safely use a bounded fork owner slot") {
		t.Fatalf("ReserveFork through longer alias = batch %q, err %v; want refusal", refused, err)
	}
	owner := mustOpen(t, composed)
	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })
	if err := observer.RecoverForks(ctx); err != nil && !strings.Contains(err.Error(), "non-ASCII journal name cannot safely use a bounded fork owner slot") {
		t.Fatalf("RecoverForks through longer alias = %v, want legacy contention or refusal", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if name := entry.Name(); strings.HasPrefix(name, ".fork-lock.") && len(name) == len(".fork-lock.")+64 {
			t.Fatalf("recovery through a normalization alias created bounded slot %q", name)
		}
	}
	if err := owner.Session("live").CheckWritable(); err != nil {
		t.Fatalf("refused recovery through a normalization alias tombstoned a live reservation: %v", err)
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch after refused recovery through a normalization alias: %v", err)
	}
}

func TestLongJournalIgnoresUnrelatedHardLink(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), strings.Repeat("j", 237)+".db")
	owner := mustOpen(t, path)
	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })
	if err := os.Link(path, filepath.Join(filepath.Dir(path), "a.db")); err != nil {
		t.Fatal(err)
	}

	observer := mustOpen(t, path)
	if err := observer.RecoverForks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := owner.Session("live").CheckWritable(); err != nil {
		t.Fatalf("an unrelated hard link rekeyed a live reservation: %v", err)
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch after adding a hard link: %v", err)
	}
}

func TestLongJournalExactNameWinsEquivalentHardLinks(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), strings.Repeat("j", 237)+".db")
	owner := mustOpen(t, path)
	base := filepath.Base(path)
	aliases := []string{strings.ToUpper(base), strings.ToUpper(base[:1]) + base[1:]}
	for _, alias := range aliases {
		if alias >= base {
			t.Fatalf("test alias %q does not sort before exact name %q", alias, base)
		}
		if err := os.Link(path, filepath.Join(filepath.Dir(path), alias)); err != nil {
			if errors.Is(err, os.ErrExist) {
				t.Skip("filesystem does not allow distinct case-equivalent hard links")
			}
			t.Fatal(err)
		}
	}
	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })

	observer := mustOpen(t, path)
	if err := observer.RecoverForks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := owner.Session("live").CheckWritable(); err != nil {
		t.Fatalf("equivalent hard links displaced the exact journal name: %v", err)
	}
	if err := owner.PublishFork(ctx, batch, func([]sqlitelog.SessionInfo) error { return nil }); err != nil {
		t.Fatalf("could not publish the live batch with equivalent hard links present: %v", err)
	}
}

func TestLongJournalKeepsInitializedLegacyForkOwnerSlot(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), strings.Repeat("j", 237)+".db")
	owner := mustOpen(t, path)
	legacy := path + ".fork-lock.1"
	seed := filepath.Join(t.TempDir(), "slot.db")
	db, err := sql.Open("sqlite", seed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE initialized (id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(seed, legacy); err != nil {
		t.Fatal(err)
	}

	name := filepath.ToSlash(legacy)
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	dsn := (&url.URL{Scheme: "file", Path: name, RawQuery: "mode=rw&_txlock=immediate&_pragma=busy_timeout(0)"}).String()
	old, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = old.Close() })
	conn, err := old.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })

	batch, err := owner.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: "live"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.AbortFork(context.WithoutCancel(ctx), batch) })
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var got int
	if err := raw.QueryRow(`SELECT fork_owner FROM sessions WHERE session='live'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 2 {
		t.Fatalf("fork owner = %d, want slot 2 while a legacy writer holds slot 1", got)
	}
}

func TestForkOwnerSlotRefusesSymlink(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	owner := mustOpen(t, path)
	target := filepath.Join(t.TempDir(), "target.db")
	if err := os.WriteFile(target, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path+".fork-lock.1"); err != nil {
		if symlinksUnavailable(err) {
			t.Skipf("symlinks unavailable: %v", err)
		}
		t.Fatal(err)
	}
	if _, err := owner.ReserveFork(t.Context(), []sqlitelog.SessionMeta{{UID: "child"}}); err == nil || !strings.Contains(err.Error(), "fork owner slot is not a regular file") {
		t.Fatalf("ReserveFork with a symlink slot = %v, want refusal", err)
	}
}

func symlinksUnavailable(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.Errno(1314))
}

func checkAliasRecovery(t *testing.T, err error) {
	t.Helper()
	if runtime.GOOS == "windows" {
		if err == nil || !strings.Contains(err.Error(), "sqlitelog: Windows journal alias") || !strings.Contains(err.Error(), "is not safe for fork ownership") {
			t.Fatalf("RecoverForks through a Windows alias = %v, want alias refusal", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
}

func testNameTooLong(err error) bool {
	return errors.Is(err, syscall.ENAMETOOLONG) || errors.Is(err, syscall.Errno(206))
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

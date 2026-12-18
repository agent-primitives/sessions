package sqlitelog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	sqlite "modernc.org/sqlite"
)

// A slot is a SQLite write lock on a separate, empty rollback-mode database. It does not block
// journal writes or other owners. SQLite/the OS releases it on process death, including when the
// runtime reply never returned. Slot files are reused, not unlinked: unlinking a lock file lets
// another connection lock a different inode at the same path. As with db-wal/db-shm, operators
// must not replace these files while any host has the journal open.
type forkOwnerLock struct {
	db   *sql.DB
	conn *sql.Conn
	tx   *sql.Tx
}

func ensureForkOwnerSlot(journal, slot string) error {
	if _, err := os.Lstat(slot); !errors.Is(err, os.ErrNotExist) {
		return err // Leave existing slots alone, even if they cannot be written.
	}
	info, err := os.Stat(journal)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(slot), ".fork-lock-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	// Set the mode before publishing the name, and close before any SQLite connection
	// can lock the inode (closing another descriptor can drop process-scoped locks).
	if err := errors.Join(f.Chmod(info.Mode().Perm()), f.Close()); err != nil {
		return err
	}
	// Link publishes without replacing a slot that a concurrent creator already installed.
	if err := os.Link(f.Name(), slot); !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

func lockForkOwner(ctx context.Context, path string, slot int) (lock *forkOwnerLock, err error) {
	name := fmt.Sprintf("%s.fork-lock.%d", path, slot)
	if err := ensureForkOwnerSlot(path, name); err != nil {
		return nil, fmt.Errorf("sqlitelog: create fork owner slot %d: %w", slot, err)
	}
	name = filepath.ToSlash(name)
	if !strings.HasPrefix(name, "/") { // A Windows drive path still needs the URI's leading slash.
		name = "/" + name
	}
	// Only ensureForkOwnerSlot creates the file; SQLite must not create it with its default mode.
	dsn := (&url.URL{Scheme: "file", Path: name, RawQuery: "mode=rw&_txlock=immediate&_pragma=busy_timeout(0)"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	defer func() {
		if lock == nil {
			if conn != nil {
				_ = conn.Close()
			}
			_ = db.Close()
		}
	}()
	if err == nil {
		// SQLite can fall back to a read-only open, where BEGIN IMMEDIATE does not take a
		// write lock. Check the same connection that will hold the transaction.
		err = conn.Raw(func(driverConn any) error {
			checker, ok := driverConn.(interface{ IsReadOnly(string) (bool, error) })
			if !ok {
				return errors.New("cannot verify database is writable")
			}
			readOnly, err := checker.IsReadOnly("main")
			if err == nil && readOnly {
				return errors.New("database is read-only")
			}
			return err
		})
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		// The lock must outlive the request, including cancellation of Fork. SQLite's zero
		// busy timeout makes contention a nonblocking probe.
		var tx *sql.Tx
		tx, err = conn.BeginTx(context.Background(), nil)
		if err == nil {
			return &forkOwnerLock{db: db, conn: conn, tx: tx}, nil
		}
	}
	const sqliteBusy = 5
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqliteBusy {
		return nil, nil
	}
	return nil, fmt.Errorf("sqlitelog: lock fork owner slot %d: %w", slot, err)
}

func (l *forkOwnerLock) close() error {
	return errors.Join(l.tx.Rollback(), l.conn.Close(), l.db.Close())
}

func (s *Store) forkJournalPath(ctx context.Context) (string, error) {
	// Ask SQLite for the resolved filename, not the caller's URI spelling or working directory.
	var path string
	err := s.db.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path)
	return path, err
}

// forkReservationOwner is called with forkOwnerMu held, so Close cannot release the slot
// between acquiring it and recording the live reservation.
func (s *Store) forkReservationOwner(ctx context.Context) (int, error) {
	if s.forkLock != nil {
		return s.forkOwner, nil
	}
	path, err := s.forkJournalPath(ctx)
	if err != nil || path == "" {
		return 0, err
	}
	for slot := 1; ; slot++ {
		lock, err := lockForkOwner(ctx, path, slot)
		if err != nil {
			return 0, err
		}
		if lock == nil {
			continue
		}
		// Don't let a new long-lived Store mask abandoned work left by the previous holder.
		if err := s.abortOwnerForks(ctx, slot); err != nil {
			return 0, errors.Join(err, lock.close())
		}
		s.forkOwner, s.forkLock = slot, lock
		return slot, nil
	}
}

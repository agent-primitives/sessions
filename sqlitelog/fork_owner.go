package sqlitelog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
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
	db *sql.DB
	tx *sql.Tx
}

func lockForkOwner(ctx context.Context, path string, slot int) (*forkOwnerLock, error) {
	name := filepath.ToSlash(fmt.Sprintf("%s.fork-lock.%d", path, slot))
	if !strings.HasPrefix(name, "/") { // A Windows drive path still needs the URI's leading slash.
		name = "/" + name
	}
	dsn := (&url.URL{Scheme: "file", Path: name, RawQuery: "_txlock=immediate&_pragma=busy_timeout(0)"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// The lock must outlive the request that first opened it, including cancellation of Fork.
	// SQLite's zero busy timeout makes contention a nonblocking probe.
	if err := ctx.Err(); err != nil {
		_ = db.Close()
		return nil, err
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		_ = db.Close()
		const sqliteBusy = 5
		var sqliteErr *sqlite.Error
		if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqliteBusy {
			return nil, nil
		}
		return nil, fmt.Errorf("sqlitelog: lock fork owner slot %d: %w", slot, err)
	}
	return &forkOwnerLock{db: db, tx: tx}, nil
}

func (l *forkOwnerLock) close() error { return errors.Join(l.tx.Rollback(), l.db.Close()) }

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

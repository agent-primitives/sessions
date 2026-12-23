package sqlitelog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/agent-primitives/sessions/api"
)

// ErrForksInFlight means Close left the store open because at least one fork is still live.
var ErrForksInFlight = errors.New("sqlitelog: cannot close store with live fork reservations")

func migrateV11ToV12(tx *sql.Tx) error {
	_, err := tx.Exec(`ALTER TABLE sessions ADD COLUMN fork_batch TEXT NOT NULL DEFAULT '';
		ALTER TABLE sessions ADD COLUMN fork_owner INTEGER NOT NULL DEFAULT 0;
		CREATE INDEX sessions_unfinished_fork ON sessions(fork_owner, fork_batch)
		WHERE fork_batch != '' AND deletion_state = 'ACTIVE';
		CREATE INDEX sessions_reserved_fork_batch ON sessions(fork_batch) WHERE fork_batch != '';`)
	return err
}

// ReserveFork stores all inherited metadata without exposing any child through SessionInfo or
// ListSessions. The first child UID identifies the batch. Collision never overwrites a session.
// A successful reservation prevents Close until publication commits or the caller ends the fork
// with AbortFork or DiscardFork. The caller must use the reserving Store to end the batch.
func (s *Store) ReserveFork(ctx context.Context, children []SessionMeta) (string, error) {
	if len(children) == 0 || children[0].UID == "" {
		return "", errors.New("sqlitelog: empty fork reservation")
	}
	s.forkOwnerMu.Lock()
	defer s.forkOwnerMu.Unlock()
	owner, err := s.forkReservationOwner(ctx)
	if err != nil {
		return "", err
	}
	batch := children[0].UID
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	for _, child := range children {
		if _, err := tx.ExecContext(ctx, `INSERT INTO sessions(session, fence, fork_batch, fork_owner) VALUES (?, 0, ?, ?)`, child.UID, batch, owner); err != nil {
			return "", err
		}
		if err := s.putSession(tx, child); err != nil {
			return "", err
		}
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	if s.liveForks == nil {
		s.liveForks = make(map[string]struct{})
	}
	s.liveForks[batch] = struct{}{}
	return batch, nil
}

// PublishFork makes the whole batch visible. prepare renders the response in child order before
// commit; it must not call the store. An error from prepare leaves the entire batch hidden.
func (s *Store) PublishFork(ctx context.Context, batch string, prepare func([]SessionInfo) error) error {
	if batch == "" {
		return errors.New("sqlitelog: empty fork batch")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	children, err := forkBatchChildren(ctx, tx, batch)
	if err != nil {
		return err
	}
	if len(children) == 0 {
		return fmt.Errorf("%w: fork batch %q", ErrSessionNotFound, batch)
	}
	infos := make([]SessionInfo, 0, len(children))
	for _, uid := range children {
		info, err := txSessionInfo(ctx, tx, uid, true)
		if err != nil {
			return err
		}
		if info.DeletionState != api.DeletionActive {
			return fmt.Errorf("sqlitelog: fork batch %q is not active", batch)
		}
		infos = append(infos, info)
	}
	if err := prepare(infos); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, publishForkBatchQuery, batch); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.finishFork(batch)
	return nil
}

// AbortFork ends a live fork and tombstones its batch, keeping journals and allocation evidence.
// The caller must stop all runtime and publication work on the batch before calling AbortFork.
// If the tombstone write fails, the rows stay hidden and ACTIVE but no longer block Close.
// For a durable journal, recovery skips the batch until the Store closes and releases its slot
// (or the process exits). The caller can retry AbortFork; a published batch is no longer reserved.
func (s *Store) AbortFork(ctx context.Context, batch string) error {
	defer s.finishFork(batch)
	return s.abortFork(ctx, batch)
}

// DiscardFork erases a live reservation after its first runtime call explicitly refused without
// effects. The caller must ensure no further work on the batch can run. Only the reserving Store
// can discard; on failure it still owns the batch and must call AbortFork.
func (s *Store) DiscardFork(ctx context.Context, batch string) error {
	s.forkOwnerMu.Lock()
	defer s.forkOwnerMu.Unlock()
	if _, live := s.liveForks[batch]; !live {
		return fmt.Errorf("sqlitelog: fork batch %q is not live in this store", batch)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const children = `SELECT session FROM sessions WHERE fork_batch=? AND fork_batch != ''`
	const attempts = `SELECT id FROM allocations WHERE session IN (` + children + `)`
	const resources = `SELECT id FROM allocation_resources WHERE allocation_id IN (` + attempts + `)`
	// A discard may remove only pristine sessions and unconfirmed plans. Keep any evidence
	// inconsistent with the caller's attestation and let it tombstone the batch instead.
	var unsafe bool
	if err := tx.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM sessions WHERE session IN (`+children+`) AND deletion_state != 'ACTIVE') OR
		EXISTS(SELECT 1 FROM events WHERE session IN (`+children+`)) OR
		EXISTS(SELECT 1 FROM allocations WHERE id IN (`+attempts+`) AND (confirmed != 0 OR resource_id != '')) OR
		EXISTS(SELECT 1 FROM allocation_resources WHERE id IN (`+resources+`) AND (confirmed != 0 OR uid != ''))`,
		batch, batch, batch, batch).Scan(&unsafe); err != nil {
		return err
	}
	if unsafe {
		return fmt.Errorf("sqlitelog: fork batch %q is not safe to discard", batch)
	}
	for _, query := range []string{
		`DELETE FROM allocation_borrowers WHERE resource_id IN (` + resources + `)`,
		`DELETE FROM allocation_resources WHERE allocation_id IN (` + attempts + `)`,
		`DELETE FROM allocations WHERE session IN (` + children + `)`,
		`DELETE FROM session_traces WHERE session IN (` + children + `)`,
		`DELETE FROM sessions WHERE fork_batch=? AND fork_batch != ''`,
	} {
		if _, err := tx.ExecContext(ctx, query, batch); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	delete(s.liveForks, batch)
	return nil
}

func (s *Store) finishFork(batch string) {
	s.forkOwnerMu.Lock()
	defer s.forkOwnerMu.Unlock()
	delete(s.liveForks, batch)
}

func (s *Store) abortFork(ctx context.Context, batch string) error {
	if batch == "" {
		return errors.New("sqlitelog: empty fork batch")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	children, err := forkBatchChildren(ctx, tx, batch)
	if err != nil {
		return err
	}
	for _, uid := range children {
		info, err := txSessionInfo(ctx, tx, uid, true)
		if err != nil {
			return err
		}
		if _, err := tombstoneSession(ctx, tx, info); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Use the batch index for both ACTIVE and PENDING rows; the owner index only covers ACTIVE.
const (
	forkBatchChildrenQuery = `SELECT session FROM sessions WHERE fork_batch=? AND fork_batch != '' ORDER BY rowid`
	publishForkBatchQuery  = `UPDATE sessions SET fork_batch='', fork_owner=0 WHERE fork_batch=? AND fork_batch != ''`
)

func forkBatchChildren(ctx context.Context, tx *sql.Tx, batch string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, forkBatchChildrenQuery, batch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var children []string
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, err
		}
		children = append(children, uid)
	}
	return children, rows.Err()
}

// RecoverForks tombstones only abandoned batches. A busy owner slot is skipped, even if its fork
// has stalled in a runtime call; ownership does not expire with time. It makes no runtime calls.
func (s *Store) RecoverForks(ctx context.Context) error {
	path, err := s.forkJournalPath(ctx)
	if err != nil || path == "" {
		return err // In-memory journals have no durable reservations to recover.
	}
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT fork_owner FROM sessions
		WHERE fork_batch != '' AND deletion_state = 'ACTIVE' ORDER BY fork_owner`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var owners []int
	for rows.Next() {
		var owner int
		if err := rows.Scan(&owner); err != nil {
			return err
		}
		owners = append(owners, owner)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(owners) == 0 {
		return nil
	}
	paths, err := prepareForkOwnerSlotPaths(path)
	if err != nil {
		return err
	}
	for _, owner := range owners {
		if err := s.recoverForkOwner(ctx, paths, owner); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) recoverForkOwner(ctx context.Context, paths *forkOwnerSlotPaths, owner int) error {
	lock, err := lockForkOwner(ctx, paths, owner)
	if err != nil || lock == nil {
		return err // A still-owned slot is not eligible for recovery.
	}
	err = s.abortOwnerForks(ctx, owner)
	return errors.Join(err, lock.close())
}

// abortOwnerForks is called only while holding the slot. Query again under the lock: the previous
// holder may have published, or a new holder may have reserved and exited since the first scan.
func (s *Store) abortOwnerForks(ctx context.Context, owner int) error {
	for {
		var batch string
		err := s.db.QueryRowContext(ctx, `SELECT fork_batch FROM sessions
			WHERE fork_owner=? AND fork_batch != '' AND deletion_state = 'ACTIVE'
			ORDER BY fork_batch LIMIT 1`, owner).Scan(&batch)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.abortFork(ctx, batch); err != nil {
			return err
		}
	}
}

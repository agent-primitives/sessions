package sqlitelog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/agent-primitives/sessions/api"
)

func migrateV11ToV12(tx *sql.Tx) error {
	_, err := tx.Exec(`ALTER TABLE sessions ADD COLUMN fork_batch TEXT NOT NULL DEFAULT '';
		CREATE INDEX sessions_unfinished_fork ON sessions(fork_batch)
		WHERE fork_batch != '' AND deletion_state = 'ACTIVE';`)
	return err
}

// ReserveFork stores all inherited metadata without exposing any child through SessionInfo or
// ListSessions. The first child UID identifies the batch. Collision never overwrites a session.
func (s *Store) ReserveFork(ctx context.Context, children []SessionMeta) (string, error) {
	if len(children) == 0 || children[0].UID == "" {
		return "", errors.New("sqlitelog: empty fork reservation")
	}
	batch := children[0].UID
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	for _, child := range children {
		if _, err := tx.ExecContext(ctx, `INSERT INTO sessions(session, fence, fork_batch) VALUES (?, 0, ?)`, child.UID, batch); err != nil {
			return "", err
		}
		if err := s.putSession(tx, child); err != nil {
			return "", err
		}
	}
	return batch, tx.Commit()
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
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET fork_batch='' WHERE fork_batch=?`, batch); err != nil {
		return err
	}
	return tx.Commit()
}

// AbortFork tombstones a batch without publishing it, keeping journals and allocation evidence.
// It is safe to retry; a batch which already committed publication is no longer reserved.
func (s *Store) AbortFork(ctx context.Context, batch string) error {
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

func forkBatchChildren(ctx context.Context, tx *sql.Tx, batch string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT session FROM sessions WHERE fork_batch=? ORDER BY rowid`, batch)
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

// RecoverForks tombstones abandoned batches at startup. Only the owning host may call it, after
// previous writers have stopped and before accepting new requests. It makes no runtime calls.
func (s *Store) RecoverForks(ctx context.Context) error {
	for {
		var batch string
		err := s.db.QueryRowContext(ctx, `SELECT fork_batch FROM sessions
			WHERE fork_batch != '' AND deletion_state = 'ACTIVE' ORDER BY fork_batch LIMIT 1`).Scan(&batch)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.AbortFork(ctx, batch); err != nil {
			return err
		}
	}
}

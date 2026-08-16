package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// GCCandidates returns hashes of verified blobs that have had zero refs for
// longer than the grace period (orphaned_at < cutoff), oldest first.
func (s *Store) GCCandidates(ctx context.Context, cutoff time.Time, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		select hash from blobs
		where status = 'verified' and orphaned_at is not null and orphaned_at < $1
		order by orphaned_at
		limit $2
	`, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		hashes = append(hashes, h)
	}
	return hashes, rows.Err()
}

// TryDeleteBlob re-checks a GC candidate under a row lock (recount refs,
// recheck orphaned_at) and, only if it's still eligible, calls backendDelete
// before removing the registry row. This is what keeps GC from racing with a
// concurrent upload that just attached a fresh ref to the same blob.
func (s *Store) TryDeleteBlob(ctx context.Context, hash string, backendDelete func(backend, location string) error) (deleted bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	b, err := lockBlobForUpdate(ctx, tx, hash)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	var refCount int
	if err := tx.QueryRow(ctx, `select count(*) from refs where blob_hash=$1`, hash).Scan(&refCount); err != nil {
		return false, err
	}
	if refCount > 0 || b.OrphanedAt == nil {
		// Raced with a new ref attach between candidate selection and now;
		// make sure orphaned_at reflects reality and skip.
		if err := recomputeOrphaned(ctx, tx, hash); err != nil {
			return false, err
		}
		return false, tx.Commit(ctx)
	}

	if err := backendDelete(b.Backend, b.Location); err != nil {
		return false, fmt.Errorf("delete blob bytes: %w", err)
	}
	if _, err := tx.Exec(ctx, `delete from blobs where hash=$1`, hash); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// WithAdvisoryLock runs fn only if it wins the named advisory lock,
// guaranteeing a single GC/verifier sweep runs cluster-wide at a time even
// with many obelixd instances ticking concurrently. ran=false means another
// instance currently holds the lock.
func (s *Store) WithAdvisoryLock(ctx context.Context, key int64, fn func(ctx context.Context) error) (ran bool, err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire conn: %w", err)
	}
	defer conn.Release()

	var acquired bool
	if err := conn.QueryRow(ctx, `select pg_try_advisory_lock($1)`, key).Scan(&acquired); err != nil {
		return false, fmt.Errorf("try advisory lock: %w", err)
	}
	if !acquired {
		return false, nil
	}
	defer func() {
		unlockCtx := context.WithoutCancel(ctx)
		var released bool
		if unlockErr := conn.QueryRow(unlockCtx, `select pg_advisory_unlock($1)`, key).Scan(&released); unlockErr != nil || !released {
			// The lock is session-scoped; if we can't confirm it's released,
			// the connection must not go back into the pool still holding
			// it, or GC would wedge for this key until that connection
			// happens to be recycled.
			slog.Error("failed to release GC advisory lock, dropping connection", "key", key, "error", unlockErr)
			conn.Conn().Close(unlockCtx)
		}
	}()

	return true, fn(ctx)
}

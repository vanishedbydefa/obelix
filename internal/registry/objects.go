package registry

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// PutObject records a verified blob and attaches namespace/object_id to it,
// replacing any previous ref for that object_id. The caller must have
// already computed hash itself (streaming upload path) and stored the bytes
// at backend/location - that's what makes this safe to insert directly as
// status='verified' with no extra checks.
//
// A hash that a presigned upload has claimed but not yet proven ('pending'
// or 'verifying') is taken over: the caller's bytes are proof, so the row
// is promoted to verified at the caller's location and every presigned
// upload waiting on it is resolved. Attaching a ref to the unproven row
// instead would leave this object undownloadable until verification, and
// stranded for good if the claim turned out false (FailVerification can't
// delete a blob row that a ref points at).
//
// Returns dedup=true only if a verified blob with this hash already existed.
func (s *Store) PutObject(ctx context.Context, namespace, objectID, hash string, size int64, backend, location string) (dedup bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var insertedHash string
	err = tx.QueryRow(ctx, `
		insert into blobs (hash, size, backend, location, status, verified_at)
		values ($1, $2, $3, $4, 'verified', now())
		on conflict (hash) do update
			set size = excluded.size, backend = excluded.backend, location = excluded.location,
			    status = 'verified', verified_at = now(), claimed_at = null
			where blobs.status <> 'verified'
		returning hash
	`, hash, size, backend, location).Scan(&insertedHash)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		dedup = true
	case err != nil:
		return false, fmt.Errorf("insert blob: %w", err)
	}

	// Lock the blob row before touching refs (same lock GC uses, so the two
	// can't interleave).
	if _, err := lockBlobForUpdate(ctx, tx, hash); err != nil {
		return false, fmt.Errorf("lock blob: %w", err)
	}

	if !dedup {
		// Their staging objects are reaped by GC's staging sweep once the
		// resolved rows age out (see ListExpiredPendingUploads).
		if _, err := s.resolveWaiters(ctx, tx, hash, size); err != nil {
			return false, err
		}
	}

	if err := s.attachRef(ctx, tx, namespace, objectID, hash, size); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return dedup, nil
}

// attachRef makes (namespace, object_id) point at hash, replacing any
// previous mapping for that object_id. The destination blob row must
// already be locked by the caller.
func (s *Store) attachRef(ctx context.Context, tx pgx.Tx, namespace, objectID, hash string, size int64) error {
	var existingHash string
	err := tx.QueryRow(ctx, `select blob_hash from refs where namespace=$1 and object_id=$2`, namespace, objectID).Scan(&existingHash)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if _, err := tx.Exec(ctx, `insert into refs (namespace, object_id, blob_hash) values ($1,$2,$3)`, namespace, objectID, hash); err != nil {
			return fmt.Errorf("insert ref: %w", err)
		}
		if err := adjustNamespaceUsage(ctx, tx, namespace, size, 1); err != nil {
			return fmt.Errorf("adjust usage: %w", err)
		}
		return recomputeOrphaned(ctx, tx, hash)

	case err != nil:
		return fmt.Errorf("lookup ref: %w", err)

	case existingHash == hash:
		return nil // idempotent re-upload of identical content under the same object_id

	default:
		// object_id's content changed: repoint the ref and re-account usage.
		oldBlob, err := lockBlobForUpdate(ctx, tx, existingHash)
		if err != nil {
			return fmt.Errorf("lock previous blob: %w", err)
		}
		if _, err := tx.Exec(ctx, `update refs set blob_hash=$1, created_at=now() where namespace=$2 and object_id=$3`, hash, namespace, objectID); err != nil {
			return fmt.Errorf("update ref: %w", err)
		}
		if err := adjustNamespaceUsage(ctx, tx, namespace, size-oldBlob.Size, 0); err != nil {
			return fmt.Errorf("adjust usage: %w", err)
		}
		if err := recomputeOrphaned(ctx, tx, existingHash); err != nil {
			return err
		}
		return recomputeOrphaned(ctx, tx, hash)
	}
}

// ResolveRef looks up what (namespace, object_id) currently points at.
func (s *Store) ResolveRef(ctx context.Context, namespace, objectID string) (*Blob, error) {
	b := &Blob{}
	err := s.pool.QueryRow(ctx, `
		select b.hash, b.size, b.backend, b.location, b.status, b.orphaned_at
		from refs r join blobs b on b.hash = r.blob_hash
		where r.namespace=$1 and r.object_id=$2
	`, namespace, objectID).Scan(&b.Hash, &b.Size, &b.Backend, &b.Location, &b.Status, &b.OrphanedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}

// DeleteRef removes the (namespace, object_id) mapping. The blob's bytes are
// untouched - that's GC's job once nothing references it anymore.
func (s *Store) DeleteRef(ctx context.Context, namespace, objectID string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var hash string
	err = tx.QueryRow(ctx, `select blob_hash from refs where namespace=$1 and object_id=$2`, namespace, objectID).Scan(&hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("lookup ref: %w", err)
	}

	blob, err := lockBlobForUpdate(ctx, tx, hash)
	if err != nil {
		return fmt.Errorf("lock blob: %w", err)
	}

	if _, err := tx.Exec(ctx, `delete from refs where namespace=$1 and object_id=$2`, namespace, objectID); err != nil {
		return fmt.Errorf("delete ref: %w", err)
	}
	if err := adjustNamespaceUsage(ctx, tx, namespace, -blob.Size, -1); err != nil {
		return fmt.Errorf("adjust usage: %w", err)
	}
	if err := recomputeOrphaned(ctx, tx, hash); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

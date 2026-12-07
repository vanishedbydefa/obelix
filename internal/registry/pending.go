package registry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// NewPendingUpload is the set of facts known about a presigned direct
// upload before any bytes have arrived.
type NewPendingUpload struct {
	UploadID    uuid.UUID
	Namespace   string
	ObjectID    string
	Backend     string
	StagingKey  string
	ClaimedSize int64
	ExpiresAt   time.Time
}

// CreatePendingUpload records a presigned direct upload before any bytes
// have arrived. It must be finalized (see FinalizeUpload) before the
// expiry, or the staging sweep reclaims it.
func (s *Store) CreatePendingUpload(ctx context.Context, p NewPendingUpload) error {
	_, err := s.pool.Exec(ctx, `
		insert into pending_uploads (upload_id, staging_key, backend, namespace, object_id, claimed_size, expires_at)
		values ($1,$2,$3,$4,$5,$6,$7)
	`, p.UploadID, p.StagingKey, p.Backend, p.Namespace, p.ObjectID, p.ClaimedSize, p.ExpiresAt)
	return err
}

const pendingUploadColumns = `upload_id, staging_key, backend, namespace, object_id, claimed_size, claimed_hash, status, expires_at`

func scanPendingUpload(row pgx.Row) (*PendingUpload, error) {
	pu := &PendingUpload{}
	err := row.Scan(&pu.UploadID, &pu.StagingKey, &pu.Backend, &pu.Namespace, &pu.ObjectID, &pu.ClaimedSize, &pu.ClaimedHash, &pu.Status, &pu.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return pu, nil
}

func (s *Store) GetPendingUpload(ctx context.Context, uploadID uuid.UUID) (*PendingUpload, error) {
	return scanPendingUpload(s.pool.QueryRow(ctx, `select `+pendingUploadColumns+` from pending_uploads where upload_id=$1`, uploadID))
}

// FinalizeUpload transitions a pending upload from 'staged' to 'verifying',
// seeding a 'pending' blobs row for claimedHash if this is the first
// claimant; if another upload already claimed that hash, this one just
// attaches to it (see CompleteVerification for how waiters get resolved).
//
// If claimedHash is already 'verified', it resolves immediately instead:
// ClaimBlobsForVerification never revisits 'verified' blobs, so leaving
// this upload at 'verifying' would strand it forever. The returned
// StagingCleanup (non-nil only in that branch) is this upload's now-
// redundant staging object; the caller must delete it from the backend.
//
// Returns ErrExpired for an upload past its expires_at (GC's staging sweep
// may already be deleting its staging object), and ErrSizeMismatch when
// claimedHash is already known with a different size - the claim is then
// provably false, and accepting it would charge the namespace's quota the
// wrong size for a ref to someone else's content.
func (s *Store) FinalizeUpload(ctx context.Context, uploadID uuid.UUID, claimedHash string) (*PendingUpload, *StagingCleanup, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx)

	pu, err := scanPendingUpload(tx.QueryRow(ctx, `select `+pendingUploadColumns+` from pending_uploads where upload_id=$1 for update`, uploadID))
	if errors.Is(err, ErrNotFound) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, fmt.Errorf("lookup pending upload: %w", err)
	}
	if pu.Status != "staged" {
		return nil, nil, fmt.Errorf("%w: upload is %s, not staged", ErrInvalidState, pu.Status)
	}
	var expired bool
	if err := tx.QueryRow(ctx, `select $1::timestamptz < now()`, pu.ExpiresAt).Scan(&expired); err != nil {
		return nil, nil, fmt.Errorf("check expiry: %w", err)
	}
	if expired {
		return nil, nil, ErrExpired
	}

	if _, err := tx.Exec(ctx, `
		insert into blobs (hash, size, backend, location, status)
		values ($1, $2, $3, $4, 'pending')
		on conflict (hash) do nothing
	`, claimedHash, pu.ClaimedSize, pu.Backend, pu.StagingKey); err != nil {
		return nil, nil, fmt.Errorf("seed pending blob: %w", err)
	}

	var blobStatus string
	var blobSize int64
	if err := tx.QueryRow(ctx, `select status, size from blobs where hash=$1`, claimedHash).Scan(&blobStatus, &blobSize); err != nil {
		return nil, nil, fmt.Errorf("check blob status: %w", err)
	}
	if blobSize != pu.ClaimedSize {
		return nil, nil, ErrSizeMismatch
	}

	if blobStatus == "verified" {
		if err := s.attachRef(ctx, tx, pu.Namespace, pu.ObjectID, claimedHash, pu.ClaimedSize); err != nil {
			return nil, nil, fmt.Errorf("attach ref: %w", err)
		}
		if _, err := tx.Exec(ctx, `update pending_uploads set claimed_hash=$1, status='verified', resolved_at=now() where upload_id=$2`, claimedHash, uploadID); err != nil {
			return nil, nil, fmt.Errorf("update pending upload: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, nil, err
		}
		pu.ClaimedHash = &claimedHash
		pu.Status = "verified"
		return pu, &StagingCleanup{Backend: pu.Backend, StagingKey: pu.StagingKey}, nil
	}

	if _, err := tx.Exec(ctx, `update pending_uploads set claimed_hash=$1, status='verifying' where upload_id=$2`, claimedHash, uploadID); err != nil {
		return nil, nil, fmt.Errorf("update pending upload: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	pu.ClaimedHash = &claimedHash
	pu.Status = "verifying"
	return pu, nil, nil
}

// ClaimedBlob is a 'pending' blob claimed for verification by this process.
type ClaimedBlob struct {
	Hash     string
	Size     int64
	Backend  string
	Location string
}

// ClaimBlobsForVerification atomically claims a batch of blobs that need
// (re-)verification: freshly staged ones, plus any left stuck in
// 'verifying' longer than stuckThreshold (e.g. a verifier crashed mid-run).
// SKIP LOCKED means concurrent obelixd instances calling this never claim
// the same row twice.
func (s *Store) ClaimBlobsForVerification(ctx context.Context, stuckThreshold time.Duration, limit int) ([]ClaimedBlob, error) {
	cutoff := time.Now().Add(-stuckThreshold)
	rows, err := s.pool.Query(ctx, `
		update blobs set status='verifying', claimed_at=now()
		where hash in (
			select hash from blobs
			where status='pending' or (status='verifying' and claimed_at < $1)
			order by coalesce(claimed_at, created_at)
			limit $2
			for update skip locked
		)
		returning hash, size, backend, location
	`, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var claimed []ClaimedBlob
	for rows.Next() {
		var b ClaimedBlob
		if err := rows.Scan(&b.Hash, &b.Size, &b.Backend, &b.Location); err != nil {
			return nil, err
		}
		claimed = append(claimed, b)
	}
	return claimed, rows.Err()
}

// StagingCleanup tells the caller which now-redundant staging object to
// delete from a backend.
type StagingCleanup struct {
	Backend    string
	StagingKey string
}

// CompleteVerification marks hash verified at its new canonical location and
// resolves every pending_upload that was waiting on this hash (including
// the original uploader): each gets its ref attached and its own staging
// object queued for cleanup. Returns the full cleanup list.
func (s *Store) CompleteVerification(ctx context.Context, hash, canonicalLocation, canonicalBackend string) ([]StagingCleanup, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	b, err := lockBlobForUpdate(ctx, tx, hash)
	if err != nil {
		return nil, fmt.Errorf("lock blob: %w", err)
	}
	if b.Status == "verified" {
		return nil, nil // already completed by an earlier (e.g. retried-after-crash) run
	}

	if _, err := tx.Exec(ctx, `
		update blobs set status='verified', backend=$1, location=$2, verified_at=now(), claimed_at=null
		where hash=$3
	`, canonicalBackend, canonicalLocation, hash); err != nil {
		return nil, fmt.Errorf("mark verified: %w", err)
	}

	cleanups, err := s.resolveWaiters(ctx, tx, hash, b.Size)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return cleanups, nil
}

// resolveWaiters settles every presigned upload still 'verifying' against
// hash, which the caller has just made verified with the given size (and
// whose row lock it holds): each gets its ref attached and is marked
// 'verified'. A waiter whose claimed size differs can't have uploaded this
// content and is marked 'failed' instead. Returns every waiter's now-
// redundant staging object.
//
// Rows are marked terminal rather than deleted so a client polling
// GET /v1/uploads/{id} sees a clean status instead of a 404 that's
// ambiguous between "succeeded and was cleaned up" and "never existed". The
// staging sweep reaps them later (see ListExpiredPendingUploads).
func (s *Store) resolveWaiters(ctx context.Context, tx pgx.Tx, hash string, size int64) ([]StagingCleanup, error) {
	rows, err := tx.Query(ctx, `
		select upload_id, staging_key, backend, namespace, object_id, claimed_size
		from pending_uploads where claimed_hash=$1 and status='verifying'
		for update
	`, hash)
	if err != nil {
		return nil, fmt.Errorf("select waiters: %w", err)
	}
	type waiter struct {
		uploadID            uuid.UUID
		stagingKey, backend string
		namespace, objectID string
		size                int64
	}
	var waiters []waiter
	for rows.Next() {
		var w waiter
		if err := rows.Scan(&w.uploadID, &w.stagingKey, &w.backend, &w.namespace, &w.objectID, &w.size); err != nil {
			rows.Close()
			return nil, err
		}
		waiters = append(waiters, w)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	cleanups := make([]StagingCleanup, 0, len(waiters))
	for _, w := range waiters {
		status := "failed"
		if w.size == size {
			if err := s.attachRef(ctx, tx, w.namespace, w.objectID, hash, w.size); err != nil {
				return nil, fmt.Errorf("attach ref for upload %s: %w", w.uploadID, err)
			}
			status = "verified"
		}
		if _, err := tx.Exec(ctx, `update pending_uploads set status=$1, resolved_at=now() where upload_id=$2`, status, w.uploadID); err != nil {
			return nil, fmt.Errorf("mark pending upload %s %s: %w", w.uploadID, status, err)
		}
		cleanups = append(cleanups, StagingCleanup{Backend: w.backend, StagingKey: w.stagingKey})
	}
	return cleanups, nil
}

// FailVerification discards a blob whose staged bytes didn't hash to what
// was claimed: every pending_upload waiting on it is marked 'failed' (so a
// polling client can observe it) and its staging object is queued for
// cleanup. None of them get a ref - none of this content was ever proven
// trustworthy.
func (s *Store) FailVerification(ctx context.Context, hash string) ([]StagingCleanup, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	b, err := lockBlobForUpdate(ctx, tx, hash)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock blob: %w", err)
	}
	if b.Status == "verified" {
		return nil, nil // never destroy an already-trusted blob
	}

	rows, err := tx.Query(ctx, `
		select upload_id, staging_key, backend
		from pending_uploads where claimed_hash=$1 and status='verifying'
		for update
	`, hash)
	if err != nil {
		return nil, fmt.Errorf("select waiters: %w", err)
	}
	var cleanups []StagingCleanup
	for rows.Next() {
		var id uuid.UUID
		var c StagingCleanup
		if err := rows.Scan(&id, &c.StagingKey, &c.Backend); err != nil {
			rows.Close()
			return nil, err
		}
		cleanups = append(cleanups, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if _, err := tx.Exec(ctx, `update pending_uploads set status='failed', resolved_at=now() where claimed_hash=$1 and status='verifying'`, hash); err != nil {
		return nil, fmt.Errorf("mark uploads failed: %w", err)
	}
	if _, err := tx.Exec(ctx, `delete from blobs where hash=$1`, hash); err != nil {
		return nil, fmt.Errorf("delete unverified blob row: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return cleanups, nil
}

// ListExpiredPendingUploads finds presigned uploads whose bookkeeping row
// has outlived its usefulness: 'staged' past expires_at (never finalized),
// or 'failed'/'verified' past terminalRetention since resolving (their
// staging object is already gone - this just drops the row after giving a
// polling client a fair window to observe the outcome).
func (s *Store) ListExpiredPendingUploads(ctx context.Context, terminalRetention time.Duration, limit int) ([]PendingUpload, error) {
	resolvedCutoff := time.Now().Add(-terminalRetention)
	rows, err := s.pool.Query(ctx, `
		select `+pendingUploadColumns+`
		from pending_uploads
		where (status = 'staged' and expires_at < now())
		   or (status in ('failed', 'verified') and resolved_at < $1)
		limit $2
	`, resolvedCutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PendingUpload
	for rows.Next() {
		pu, err := scanPendingUpload(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *pu)
	}
	return out, rows.Err()
}

func (s *Store) DeletePendingUpload(ctx context.Context, uploadID uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `delete from pending_uploads where upload_id=$1`, uploadID)
	return err
}

// CountActivePendingUploads reports how many presigned uploads are still
// staged or being verified - not yet in a terminal state. Used to drive the
// pending_uploads_active gauge from a periodic refresh rather than scattered
// inc/dec calls across unrelated request paths.
func (s *Store) CountActivePendingUploads(ctx context.Context) (int64, error) {
	var count int64
	err := s.pool.QueryRow(ctx, `select count(*) from pending_uploads where status in ('staged', 'verifying')`).Scan(&count)
	return count, err
}

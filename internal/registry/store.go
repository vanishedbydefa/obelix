// Package registry is the handler's own Postgres-backed metadata store: it
// knows which blobs exist, where they physically live, and which namespaces
// reference them. It knows nothing about the callers' domain objects beyond
// the opaque (namespace, object_id) pair they pass in.
package registry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound     = errors.New("registry: not found")
	ErrInvalidState = errors.New("registry: invalid state transition")
	ErrExpired      = errors.New("registry: pending upload expired")
	ErrSizeMismatch = errors.New("registry: claimed hash is already known with a different size")
)

type Blob struct {
	Hash       string
	Size       int64
	Backend    string
	Location   string
	Status     string
	OrphanedAt *time.Time
}

type PendingUpload struct {
	UploadID    uuid.UUID
	StagingKey  string
	Backend     string
	Namespace   string
	ObjectID    string
	ClaimedSize int64
	ClaimedHash *string
	Status      string
	ExpiresAt   time.Time
}

type NamespaceUsage struct {
	BytesUsed int64
	BlobCount int64
}

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to registry db: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping registry db: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

// Ping is used by the /readyz health check.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *Store) GetNamespaceUsage(ctx context.Context, namespace string) (NamespaceUsage, error) {
	var u NamespaceUsage
	err := s.pool.QueryRow(ctx, `select bytes_used, blob_count from namespace_usage where namespace=$1`, namespace).
		Scan(&u.BytesUsed, &u.BlobCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return u, nil // no usage yet is not an error, just zero
	}
	return u, err
}

// adjustNamespaceUsage applies a delta to a namespace's logical usage
// counters. Usage tracks bytes/blobs *referenced* by the namespace for quota
// purposes, not physical/deduplicated storage - a namespace is charged for
// every object it points at, regardless of whether the bytes are shared with
// another namespace.
func adjustNamespaceUsage(ctx context.Context, tx pgx.Tx, namespace string, deltaBytes, deltaCount int64) error {
	_, err := tx.Exec(ctx, `
		insert into namespace_usage (namespace, bytes_used, blob_count)
		values ($1, $2, $3)
		on conflict (namespace) do update
			set bytes_used = namespace_usage.bytes_used + excluded.bytes_used,
			    blob_count = namespace_usage.blob_count + excluded.blob_count
	`, namespace, deltaBytes, deltaCount)
	return err
}

// recomputeOrphaned sets or clears blobs.orphaned_at for hash based on the
// current ref count. The caller must already hold a row lock on that blob
// (via lockBlobForUpdate) so this can't race with a concurrent ref change or
// a GC sweep re-checking the same blob.
func recomputeOrphaned(ctx context.Context, tx pgx.Tx, hash string) error {
	var count int
	if err := tx.QueryRow(ctx, `select count(*) from refs where blob_hash=$1`, hash).Scan(&count); err != nil {
		return fmt.Errorf("count refs: %w", err)
	}
	if count == 0 {
		_, err := tx.Exec(ctx, `update blobs set orphaned_at = now() where hash=$1 and orphaned_at is null`, hash)
		return err
	}
	_, err := tx.Exec(ctx, `update blobs set orphaned_at = null where hash=$1 and orphaned_at is not null`, hash)
	return err
}

func lockBlobForUpdate(ctx context.Context, tx pgx.Tx, hash string) (*Blob, error) {
	b := &Blob{}
	err := tx.QueryRow(ctx, `
		select hash, size, backend, location, status, orphaned_at
		from blobs where hash=$1 for update
	`, hash).Scan(&b.Hash, &b.Size, &b.Backend, &b.Location, &b.Status, &b.OrphanedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}

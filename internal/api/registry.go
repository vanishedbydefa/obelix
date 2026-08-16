package api

import (
	"context"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/registry"
)

// Registry is the subset of *registry.Store the API layer needs. Defined
// here (the consumer) rather than in package registry, so tests can supply
// a fake that fails on demand - the DB-error branches throughout this
// package are otherwise impractical to trigger deterministically against a
// real Postgres.
type Registry interface {
	GetNamespaceUsage(ctx context.Context, namespace string) (registry.NamespaceUsage, error)
	PutObject(ctx context.Context, namespace, objectID, hash string, size int64, backend, location string) (dedup bool, err error)
	ResolveRef(ctx context.Context, namespace, objectID string) (*registry.Blob, error)
	DeleteRef(ctx context.Context, namespace, objectID string) error
	CreatePendingUpload(ctx context.Context, p registry.NewPendingUpload) error
	GetPendingUpload(ctx context.Context, uploadID uuid.UUID) (*registry.PendingUpload, error)
	FinalizeUpload(ctx context.Context, uploadID uuid.UUID, claimedHash string) (*registry.PendingUpload, *registry.StagingCleanup, error)
	DeletePendingUpload(ctx context.Context, uploadID uuid.UUID) error
	Ping(ctx context.Context) error
}

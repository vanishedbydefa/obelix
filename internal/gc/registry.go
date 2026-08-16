package gc

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/registry"
)

// Registry is the subset of *registry.Store the GC runner needs. Defined
// here (the consumer), like internal/api.Registry, so tests can inject a
// fake that fails on demand instead of forcing real Postgres failures.
type Registry interface {
	CountActivePendingUploads(ctx context.Context) (int64, error)
	WithAdvisoryLock(ctx context.Context, key int64, fn func(ctx context.Context) error) (ran bool, err error)
	GCCandidates(ctx context.Context, cutoff time.Time, limit int) ([]string, error)
	TryDeleteBlob(ctx context.Context, hash string, backendDelete func(backend, location string) error) (deleted bool, err error)
	ListExpiredPendingUploads(ctx context.Context, terminalRetention time.Duration, limit int) ([]registry.PendingUpload, error)
	DeletePendingUpload(ctx context.Context, uploadID uuid.UUID) error
}

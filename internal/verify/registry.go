package verify

import (
	"context"
	"time"

	"github.com/vanishedbydefa/obelix/internal/registry"
)

// Registry is the subset of *registry.Store the verify runner needs.
// Defined here (the consumer), like internal/api.Registry, so tests can
// inject a fake that fails on demand instead of forcing real Postgres
// failures.
type Registry interface {
	ClaimBlobsForVerification(ctx context.Context, stuckThreshold time.Duration, limit int) ([]registry.ClaimedBlob, error)
	CompleteVerification(ctx context.Context, hash, canonicalLocation, canonicalBackend string) ([]registry.StagingCleanup, error)
	FailVerification(ctx context.Context, hash string) ([]registry.StagingCleanup, error)
}

// Package verify runs the asynchronous re-hash step that closes the
// presigned-direct-upload integrity gap described in design.md §12: since
// bytes uploaded via a presigned PUT never pass through the handler, a
// client's claimed hash cannot be trusted until this package actually reads
// the staged object back and confirms it.
package verify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/metrics"
	"github.com/vanishedbydefa/obelix/internal/periodic"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

type Runner struct {
	reg            Registry
	backends       backend.Set
	interval       time.Duration
	stuckThreshold time.Duration
	batchSize      int
	logger         *slog.Logger
}

func NewRunner(reg Registry, backends backend.Set, interval, stuckThreshold time.Duration, batchSize int, logger *slog.Logger) *Runner {
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{
		reg:            reg,
		backends:       backends,
		interval:       interval,
		stuckThreshold: stuckThreshold,
		batchSize:      batchSize,
		logger:         logger,
	}
}

// Run blocks, ticking until ctx is cancelled. Every obelixd instance runs
// one of these; ClaimBlobsForVerification's SKIP LOCKED means they never
// duplicate work.
func (r *Runner) Run(ctx context.Context) {
	periodic.Run(ctx, r.interval, r.tick)
}

func (r *Runner) tick(ctx context.Context) {
	claimed, err := r.reg.ClaimBlobsForVerification(ctx, r.stuckThreshold, r.batchSize)
	if err != nil {
		r.logger.Error("claim blobs for verification failed", "error", err)
		return
	}
	for _, b := range claimed {
		r.verifyOne(ctx, b)
	}
}

func (r *Runner) verifyOne(ctx context.Context, b registry.ClaimedBlob) {
	be, err := r.backends.Get(b.Backend)
	if err != nil {
		r.logger.Error("verify: unknown backend, failing upload", "hash", b.Hash, "backend", b.Backend, "error", err)
		r.fail(ctx, b, nil)
		return
	}

	reader, err := be.Get(ctx, b.Location)
	if errors.Is(err, backend.ErrNotFound) {
		// Nothing left to verify will ever appear here - retrying would
		// keep this blob (and every upload waiting on it) 'verifying'
		// forever.
		r.logger.Warn("verify: staged object is gone, failing upload", "hash", b.Hash, "location", b.Location)
		r.fail(ctx, b, nil)
		return
	}
	if err != nil {
		// Transient read error, not proof the content is bad: leave it
		// 'verifying' so it's retried once claimed_at ages past
		// stuckThreshold, rather than punishing the uploader for e.g. a
		// momentary backend hiccup.
		r.logger.Error("verify: failed to read staged object, will retry", "hash", b.Hash, "error", err)
		return
	}
	defer reader.Close()

	hasher := sha256.New()
	n, err := io.Copy(hasher, reader)
	if err != nil {
		r.logger.Error("verify: failed reading staged bytes, will retry", "hash", b.Hash, "error", err)
		return
	}
	actualHash := hex.EncodeToString(hasher.Sum(nil))

	if actualHash != b.Hash || n != b.Size {
		r.logger.Warn("verification failed: staged content does not match claim",
			"claimed_hash", b.Hash, "actual_hash", actualHash, "claimed_size", b.Size, "actual_size", n)
		r.fail(ctx, b, be)
		return
	}

	if err := be.Copy(ctx, b.Location, b.Hash); err != nil {
		r.logger.Error("verify: failed to promote to canonical location, will retry", "hash", b.Hash, "error", err)
		return
	}

	cleanups, err := r.reg.CompleteVerification(ctx, b.Hash, b.Hash, b.Backend)
	if err != nil {
		r.logger.Error("verify: failed to record completion, will retry", "hash", b.Hash, "error", err)
		return
	}
	metrics.VerificationSuccessTotal.Inc()
	r.cleanupStaging(ctx, cleanups)
}

func (r *Runner) fail(ctx context.Context, b registry.ClaimedBlob, be backend.Backend) {
	if be != nil {
		if err := be.Delete(ctx, b.Location); err != nil {
			r.logger.Error("verify: failed to delete bad staged object", "location", b.Location, "error", err)
		}
	}
	cleanups, err := r.reg.FailVerification(ctx, b.Hash)
	if err != nil {
		r.logger.Error("verify: failed to record failure", "hash", b.Hash, "error", err)
		return
	}
	metrics.VerificationFailuresTotal.Inc()
	r.cleanupStaging(ctx, cleanups)
}

func (r *Runner) cleanupStaging(ctx context.Context, cleanups []registry.StagingCleanup) {
	for _, c := range cleanups {
		be, err := r.backends.Get(c.Backend)
		if err != nil {
			r.logger.Error("verify cleanup: unknown backend", "backend", c.Backend, "error", err)
			continue
		}
		if err := be.Delete(ctx, c.StagingKey); err != nil {
			r.logger.Error("verify cleanup: failed to delete staging object", "key", c.StagingKey, "error", err)
		}
	}
}

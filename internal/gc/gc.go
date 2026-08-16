// Package gc runs as a ticking goroutine inside every obelixd instance. Two
// independent sweeps, each guarded by its own Postgres advisory lock so
// exactly one instance across the whole fleet runs a given sweep at a time:
//
//   - blob sweep: reclaims blobs that have had zero refs for longer than the
//     configured grace period (design.md §6.4).
//   - staging sweep: reclaims presigned-upload staging objects that were
//     never finalized, or whose outcome has been observable long enough
//     (design.md §12 / internal/verify).
package gc

import (
	"context"
	"log/slog"
	"time"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/metrics"
	"github.com/vanishedbydefa/obelix/internal/periodic"
)

// Arbitrary but stable advisory lock keys - anything fits as long as the two
// sweeps never collide with each other or with a key some other subsystem
// might pick.
const (
	blobSweepLockKey    int64 = 0x0BE11700000001
	stagingSweepLockKey int64 = 0x0BE11700000002
)

type Runner struct {
	reg               Registry
	backends          backend.Set
	interval          time.Duration
	gracePeriod       time.Duration
	terminalRetention time.Duration
	batchSize         int
	logger            *slog.Logger
}

func NewRunner(reg Registry, backends backend.Set, interval, gracePeriod, terminalRetention time.Duration, batchSize int, logger *slog.Logger) *Runner {
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{
		reg:               reg,
		backends:          backends,
		interval:          interval,
		gracePeriod:       gracePeriod,
		terminalRetention: terminalRetention,
		batchSize:         batchSize,
		logger:            logger,
	}
}

// Run blocks, ticking until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	periodic.Run(ctx, r.interval, r.tick)
}

func (r *Runner) tick(ctx context.Context) {
	if count, err := r.reg.CountActivePendingUploads(ctx); err != nil {
		r.logger.Error("count active pending uploads failed", "error", err)
	} else {
		metrics.PendingUploadsActive.Set(float64(count))
	}

	if ran, err := r.reg.WithAdvisoryLock(ctx, blobSweepLockKey, r.sweepBlobs); err != nil {
		r.logger.Error("blob gc sweep failed", "error", err)
	} else if !ran {
		r.logger.Debug("blob gc: another instance holds the lock this tick")
	}

	if ran, err := r.reg.WithAdvisoryLock(ctx, stagingSweepLockKey, r.sweepStaging); err != nil {
		r.logger.Error("staging sweep failed", "error", err)
	} else if !ran {
		r.logger.Debug("staging sweep: another instance holds the lock this tick")
	}
}

func (r *Runner) sweepBlobs(ctx context.Context) error {
	start := time.Now()
	cutoff := start.Add(-r.gracePeriod)
	candidates, err := r.reg.GCCandidates(ctx, cutoff, r.batchSize)
	if err != nil {
		return err
	}

	for _, hash := range candidates {
		deleted, err := r.reg.TryDeleteBlob(ctx, hash, func(backendName, location string) error {
			be, err := r.backends.Get(backendName)
			if err != nil {
				return err
			}
			return be.Delete(ctx, location)
		})
		if err != nil {
			r.logger.Error("gc: failed to delete blob candidate", "hash", hash, "error", err)
			continue
		}
		if deleted {
			metrics.GCBlobsDeletedTotal.Inc()
			r.logger.Info("gc: deleted orphaned blob", "hash", hash)
		}
	}
	metrics.GCSweepDuration.Observe(time.Since(start).Seconds())
	return nil
}

func (r *Runner) sweepStaging(ctx context.Context) error {
	expired, err := r.reg.ListExpiredPendingUploads(ctx, r.terminalRetention, r.batchSize)
	if err != nil {
		return err
	}

	for _, pu := range expired {
		be, err := r.backends.Get(pu.Backend)
		if err != nil {
			r.logger.Error("staging sweep: unknown backend", "backend", pu.Backend, "error", err)
			continue
		}
		if err := be.Delete(ctx, pu.StagingKey); err != nil {
			r.logger.Error("staging sweep: failed to delete staging object", "key", pu.StagingKey, "error", err)
			continue
		}
		if err := r.reg.DeletePendingUpload(ctx, pu.UploadID); err != nil {
			r.logger.Error("staging sweep: failed to delete pending upload row", "upload_id", pu.UploadID, "error", err)
		}
	}
	return nil
}

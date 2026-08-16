package gc

// White-box tests (package gc, not gc_test): tick/sweepBlobs/sweepStaging
// are deliberately unexported (callers only need Run), so exercising them
// directly - and their individual error branches via a fake Registry -
// requires being in the same package.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

var errFake = errors.New("fake: injected failure")

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type fakeRegistry struct {
	mu sync.Mutex

	activeCount int64
	candidates  []string
	expired     []registry.PendingUpload

	lockShouldRun map[int64]bool // defaults to true if absent
	deleteResult  map[string]bool
	deletedHashes []string

	deletedPendingUploads []uuid.UUID

	errCountActive   error
	errWithLock      error
	errGCCandidates  error
	errTryDeleteBlob error
	errListExpired   error
	errDeletePending error
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{lockShouldRun: map[int64]bool{}, deleteResult: map[string]bool{}}
}

func (f *fakeRegistry) CountActivePendingUploads(ctx context.Context) (int64, error) {
	if f.errCountActive != nil {
		return 0, f.errCountActive
	}
	return f.activeCount, nil
}

func (f *fakeRegistry) WithAdvisoryLock(ctx context.Context, key int64, fn func(ctx context.Context) error) (bool, error) {
	if f.errWithLock != nil {
		return false, f.errWithLock
	}
	if run, ok := f.lockShouldRun[key]; ok && !run {
		return false, nil
	}
	return true, fn(ctx)
}

func (f *fakeRegistry) GCCandidates(ctx context.Context, cutoff time.Time, limit int) ([]string, error) {
	if f.errGCCandidates != nil {
		return nil, f.errGCCandidates
	}
	return f.candidates, nil
}

func (f *fakeRegistry) TryDeleteBlob(ctx context.Context, hash string, backendDelete func(backend, location string) error) (bool, error) {
	if f.errTryDeleteBlob != nil {
		return false, f.errTryDeleteBlob
	}
	shouldDelete, ok := f.deleteResult[hash]
	if !ok {
		shouldDelete = true
	}
	if !shouldDelete {
		return false, nil
	}
	if err := backendDelete("b", hash); err != nil {
		return false, err
	}
	f.mu.Lock()
	f.deletedHashes = append(f.deletedHashes, hash)
	f.mu.Unlock()
	return true, nil
}

func (f *fakeRegistry) ListExpiredPendingUploads(ctx context.Context, terminalRetention time.Duration, limit int) ([]registry.PendingUpload, error) {
	if f.errListExpired != nil {
		return nil, f.errListExpired
	}
	return f.expired, nil
}

func (f *fakeRegistry) DeletePendingUpload(ctx context.Context, uploadID uuid.UUID) error {
	if f.errDeletePending != nil {
		return f.errDeletePending
	}
	f.mu.Lock()
	f.deletedPendingUploads = append(f.deletedPendingUploads, uploadID)
	f.mu.Unlock()
	return nil
}

var _ Registry = (*fakeRegistry)(nil)

type fakeBackend struct {
	mu        sync.Mutex
	deleted   []string
	errDelete error
}

func (f *fakeBackend) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	return nil
}
func (f *fakeBackend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(nil)), nil
}
func (f *fakeBackend) Stat(ctx context.Context, key string) (int64, error) { return 0, nil }
func (f *fakeBackend) Exists(ctx context.Context, key string) (bool, error) {
	return false, nil
}
func (f *fakeBackend) Delete(ctx context.Context, key string) error {
	if f.errDelete != nil {
		return f.errDelete
	}
	f.mu.Lock()
	f.deleted = append(f.deleted, key)
	f.mu.Unlock()
	return nil
}
func (f *fakeBackend) Copy(ctx context.Context, srcKey, dstKey string) error { return nil }
func (f *fakeBackend) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	return "", false, nil
}
func (f *fakeBackend) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	return "", false, nil
}

var _ backend.Backend = (*fakeBackend)(nil)

func TestTick_CountActivePendingUploadsError_StillRunsSweeps(t *testing.T) {
	reg := newFakeRegistry()
	reg.errCountActive = errFake
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	r.tick(context.Background()) // must not panic despite the metrics-gauge query failing
}

func TestTick_AdvisoryLockNotWon_SkipsSweepSilently(t *testing.T) {
	reg := newFakeRegistry()
	reg.lockShouldRun[blobSweepLockKey] = false
	reg.lockShouldRun[stagingSweepLockKey] = false
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	r.tick(context.Background())
}

func TestTick_AdvisoryLockError_Logged(t *testing.T) {
	reg := newFakeRegistry()
	reg.errWithLock = errFake
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	r.tick(context.Background())
}

func TestSweepBlobs_DeletesCandidates(t *testing.T) {
	reg := newFakeRegistry()
	reg.candidates = []string{"hash1", "hash2"}
	be := &fakeBackend{}
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, time.Hour, 10, discardLogger())

	if err := r.sweepBlobs(context.Background()); err != nil {
		t.Fatalf("sweepBlobs: %v", err)
	}
	if len(reg.deletedHashes) != 2 {
		t.Fatalf("expected both candidates deleted, got %v", reg.deletedHashes)
	}
}

func TestSweepBlobs_GCCandidatesError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errGCCandidates = errFake
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepBlobs(context.Background()); !errors.Is(err, errFake) {
		t.Fatalf("expected the GCCandidates error to propagate, got %v", err)
	}
}

func TestSweepBlobs_TryDeleteBlobError_ContinuesToNextCandidate(t *testing.T) {
	reg := newFakeRegistry()
	reg.candidates = []string{"hash1", "hash2"}
	reg.errTryDeleteBlob = errFake
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepBlobs(context.Background()); err != nil {
		t.Fatalf("sweepBlobs should log per-candidate errors, not fail the whole sweep: %v", err)
	}
}

func TestSweepBlobs_UnknownBackendForDelete(t *testing.T) {
	reg := newFakeRegistry()
	reg.candidates = []string{"hash1"}
	r := NewRunner(reg, backend.Set{"other": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepBlobs(context.Background()); err != nil {
		t.Fatalf("expected the per-candidate backend lookup failure to just be logged: %v", err)
	}
	if len(reg.deletedHashes) != 0 {
		t.Fatal("blob should not be considered deleted when its backend is unknown")
	}
}

func TestSweepBlobs_BackendDeleteError(t *testing.T) {
	reg := newFakeRegistry()
	reg.candidates = []string{"hash1"}
	be := &fakeBackend{errDelete: errFake}
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepBlobs(context.Background()); err != nil {
		t.Fatalf("expected the backend delete failure to just be logged: %v", err)
	}
}

func TestSweepBlobs_NoCandidatesDeleted(t *testing.T) {
	reg := newFakeRegistry()
	reg.candidates = []string{"hash1"}
	reg.deleteResult["hash1"] = false // raced with a new ref, TryDeleteBlob declines
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepBlobs(context.Background()); err != nil {
		t.Fatalf("sweepBlobs: %v", err)
	}
	if len(reg.deletedHashes) != 0 {
		t.Fatal("expected no deletions when TryDeleteBlob declines")
	}
}

func TestSweepStaging_DeletesExpiredUploads(t *testing.T) {
	reg := newFakeRegistry()
	id := uuid.New()
	reg.expired = []registry.PendingUpload{{UploadID: id, Backend: "b", StagingKey: "staging/" + id.String()}}
	be := &fakeBackend{}
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, time.Hour, 10, discardLogger())

	if err := r.sweepStaging(context.Background()); err != nil {
		t.Fatalf("sweepStaging: %v", err)
	}
	if len(be.deleted) != 1 {
		t.Fatalf("expected the staging object to be deleted, got %v", be.deleted)
	}
	if len(reg.deletedPendingUploads) != 1 || reg.deletedPendingUploads[0] != id {
		t.Fatalf("expected the pending upload row to be deleted, got %v", reg.deletedPendingUploads)
	}
}

func TestSweepStaging_ListExpiredError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errListExpired = errFake
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepStaging(context.Background()); !errors.Is(err, errFake) {
		t.Fatalf("expected the ListExpiredPendingUploads error to propagate, got %v", err)
	}
}

func TestSweepStaging_UnknownBackend(t *testing.T) {
	reg := newFakeRegistry()
	id := uuid.New()
	reg.expired = []registry.PendingUpload{{UploadID: id, Backend: "does-not-exist", StagingKey: "k"}}
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepStaging(context.Background()); err != nil {
		t.Fatalf("expected the unknown-backend case to just be logged: %v", err)
	}
	if len(reg.deletedPendingUploads) != 0 {
		t.Fatal("must not delete the pending upload row when its backend is unknown")
	}
}

func TestSweepStaging_BackendDeleteError_RowNotDeleted(t *testing.T) {
	reg := newFakeRegistry()
	id := uuid.New()
	reg.expired = []registry.PendingUpload{{UploadID: id, Backend: "b", StagingKey: "k"}}
	be := &fakeBackend{errDelete: errFake}
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepStaging(context.Background()); err != nil {
		t.Fatalf("expected the backend delete failure to just be logged: %v", err)
	}
	if len(reg.deletedPendingUploads) != 0 {
		t.Fatal("must not delete the pending upload row when the staging object couldn't be deleted")
	}
}

func TestSweepStaging_DeletePendingUploadError_Logged(t *testing.T) {
	reg := newFakeRegistry()
	id := uuid.New()
	reg.expired = []registry.PendingUpload{{UploadID: id, Backend: "b", StagingKey: "k"}}
	reg.errDeletePending = errFake
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, discardLogger())
	if err := r.sweepStaging(context.Background()); err != nil {
		t.Fatalf("expected the DeletePendingUpload failure to just be logged: %v", err)
	}
}

func TestRun_StopsOnContextCancel(t *testing.T) {
	reg := newFakeRegistry()
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Millisecond, time.Hour, time.Hour, 10, discardLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return promptly after context cancellation")
	}
}

func TestNewRunner_NilLoggerDefaultsToSlogDefault(t *testing.T) {
	reg := newFakeRegistry()
	r := NewRunner(reg, backend.Set{"b": &fakeBackend{}}, time.Hour, time.Hour, time.Hour, 10, nil)
	r.tick(context.Background()) // must not panic
}

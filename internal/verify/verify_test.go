package verify

// White-box tests (package verify, not verify_test): tick/verifyOne/fail/
// cleanupStaging are unexported (callers only need Run), so exercising
// their error branches via a fake Registry requires being in the same
// package.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

var errFake = errors.New("fake: injected failure")

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type fakeRegistry struct {
	mu sync.Mutex

	claimed []registry.ClaimedBlob

	completeCleanups []registry.StagingCleanup
	failCleanups     []registry.StagingCleanup

	completedHashes []string
	failedHashes    []string

	errClaim    error
	errComplete error
	errFail     error
}

func (f *fakeRegistry) ClaimBlobsForVerification(ctx context.Context, stuckThreshold time.Duration, limit int) ([]registry.ClaimedBlob, error) {
	if f.errClaim != nil {
		return nil, f.errClaim
	}
	return f.claimed, nil
}

func (f *fakeRegistry) CompleteVerification(ctx context.Context, hash, canonicalLocation, canonicalBackend string) ([]registry.StagingCleanup, error) {
	if f.errComplete != nil {
		return nil, f.errComplete
	}
	f.mu.Lock()
	f.completedHashes = append(f.completedHashes, hash)
	f.mu.Unlock()
	return f.completeCleanups, nil
}

func (f *fakeRegistry) FailVerification(ctx context.Context, hash string) ([]registry.StagingCleanup, error) {
	if f.errFail != nil {
		return nil, f.errFail
	}
	f.mu.Lock()
	f.failedHashes = append(f.failedHashes, hash)
	f.mu.Unlock()
	return f.failCleanups, nil
}

var _ Registry = (*fakeRegistry)(nil)

type fakeBackend struct {
	mu      sync.Mutex
	data    map[string][]byte
	deleted []string

	errGet     error
	errCopy    error
	errDelete  error
	readFailAt error // if set, Get succeeds but the returned reader fails on Read
}

func newFakeBackend() *fakeBackend { return &fakeBackend{data: map[string][]byte{}} }

func (f *fakeBackend) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.data[key] = b
	f.mu.Unlock()
	return nil
}

func (f *fakeBackend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if f.errGet != nil {
		return nil, f.errGet
	}
	if f.readFailAt != nil {
		return io.NopCloser(errReader{err: f.readFailAt}), nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.data[key]
	if !ok {
		return nil, backend.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

type errReader struct{ err error }

func (r errReader) Read(p []byte) (int, error) { return 0, r.err }

func (f *fakeBackend) Stat(ctx context.Context, key string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return int64(len(f.data[key])), nil
}

func (f *fakeBackend) Exists(ctx context.Context, key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.data[key]
	return ok, nil
}

func (f *fakeBackend) Delete(ctx context.Context, key string) error {
	if f.errDelete != nil {
		return f.errDelete
	}
	f.mu.Lock()
	f.deleted = append(f.deleted, key)
	delete(f.data, key)
	f.mu.Unlock()
	return nil
}

func (f *fakeBackend) Copy(ctx context.Context, srcKey, dstKey string) error {
	if f.errCopy != nil {
		return f.errCopy
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.data[srcKey]
	if !ok {
		return backend.ErrNotFound
	}
	f.data[dstKey] = b
	return nil
}

func (f *fakeBackend) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	return "", false, nil
}
func (f *fakeBackend) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	return "", false, nil
}

var _ backend.Backend = (*fakeBackend)(nil)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestTick_ClaimError_Logged(t *testing.T) {
	reg := &fakeRegistry{errClaim: errFake}
	r := NewRunner(reg, backend.Set{"b": newFakeBackend()}, time.Hour, time.Hour, 10, discardLogger())
	r.tick(context.Background())
}

func TestTick_ClaimedBlobsAreVerified(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	payload := []byte("verify me via tick")
	hash := sha256Hex(payload)
	be.data["staging/1"] = payload
	reg.claimed = []registry.ClaimedBlob{{Hash: hash, Size: int64(len(payload)), Backend: "b", Location: "staging/1"}}

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.tick(context.Background())

	if len(reg.completedHashes) != 1 {
		t.Fatalf("expected tick to drive verifyOne for each claimed blob, got completed=%v", reg.completedHashes)
	}
}

func TestVerifyOne_Success(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	payload := []byte("verify me")
	hash := sha256Hex(payload)
	be.data["staging/1"] = payload

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: hash, Size: int64(len(payload)), Backend: "b", Location: "staging/1"})

	if len(reg.completedHashes) != 1 || reg.completedHashes[0] != hash {
		t.Fatalf("expected CompleteVerification to be called with %s, got %v", hash, reg.completedHashes)
	}
	if _, ok := be.data[hash]; !ok {
		t.Fatal("expected the object to be copied to its canonical (hash) location")
	}
}

func TestVerifyOne_UnknownBackend_Fails(t *testing.T) {
	reg := &fakeRegistry{}
	r := NewRunner(reg, backend.Set{"b": newFakeBackend()}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: "h", Backend: "does-not-exist", Location: "loc"})

	if len(reg.failedHashes) != 1 || reg.failedHashes[0] != "h" {
		t.Fatalf("expected FailVerification to be called, got %v", reg.failedHashes)
	}
}

func TestVerifyOne_BackendGetError_LeftForRetry(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	be.errGet = errFake
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: "h", Backend: "b", Location: "loc"})

	if len(reg.completedHashes) != 0 || len(reg.failedHashes) != 0 {
		t.Fatal("a transient read error must leave the blob in 'verifying' for retry, not complete or fail it")
	}
}

func TestVerifyOne_StagedObjectGone_Fails(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	be.errGet = backend.ErrNotFound
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: "h", Backend: "b", Location: "loc"})

	if len(reg.failedHashes) != 1 || reg.failedHashes[0] != "h" {
		t.Fatalf("a missing staged object can never verify and must fail, got failed=%v", reg.failedHashes)
	}
}

func TestVerifyOne_ReadStagedBytesError_LeftForRetry(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	be.readFailAt = errFake

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: "h", Backend: "b", Location: "loc"})

	if len(reg.completedHashes) != 0 || len(reg.failedHashes) != 0 {
		t.Fatal("a read error mid-copy must leave the blob for retry, not complete or fail it")
	}
}

func TestVerifyOne_HashMismatch_Fails(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	payload := []byte("actual content")
	be.data["staging/1"] = payload

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: "not-the-real-hash", Size: int64(len(payload)), Backend: "b", Location: "staging/1"})

	if len(reg.failedHashes) != 1 {
		t.Fatalf("expected a hash mismatch to fail verification, got completed=%v failed=%v", reg.completedHashes, reg.failedHashes)
	}
	if len(be.deleted) != 1 {
		t.Fatal("expected the bad staged object to be deleted")
	}
}

func TestVerifyOne_SizeMismatch_Fails(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	payload := []byte("actual content")
	hash := sha256Hex(payload)
	be.data["staging/1"] = payload

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	// Claim a size that doesn't match the real payload length, even though the hash is real.
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: hash, Size: 999999, Backend: "b", Location: "staging/1"})

	if len(reg.failedHashes) != 1 {
		t.Fatalf("expected a size mismatch to fail verification, got %v", reg.failedHashes)
	}
}

func TestVerifyOne_CopyError_LeftForRetry(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	payload := []byte("verify me")
	hash := sha256Hex(payload)
	be.data["staging/1"] = payload
	be.errCopy = errFake

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: hash, Size: int64(len(payload)), Backend: "b", Location: "staging/1"})

	if len(reg.completedHashes) != 0 || len(reg.failedHashes) != 0 {
		t.Fatal("a copy-to-canonical-location failure must leave the blob for retry, not complete or fail it")
	}
}

func TestVerifyOne_CompleteVerificationError_LeftForRetry(t *testing.T) {
	reg := &fakeRegistry{errComplete: errFake}
	be := newFakeBackend()
	payload := []byte("verify me")
	hash := sha256Hex(payload)
	be.data["staging/1"] = payload

	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.verifyOne(context.Background(), registry.ClaimedBlob{Hash: hash, Size: int64(len(payload)), Backend: "b", Location: "staging/1"})
	// no panic, error just logged
}

func TestFail_BackendDeleteError_StillRecordsFailure(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	be.errDelete = errFake
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.fail(context.Background(), registry.ClaimedBlob{Hash: "h", Backend: "b", Location: "loc"}, be)

	if len(reg.failedHashes) != 1 {
		t.Fatal("expected FailVerification to still be called even if deleting the bad object fails")
	}
}

func TestFail_FailVerificationError_Logged(t *testing.T) {
	reg := &fakeRegistry{errFail: errFake}
	r := NewRunner(reg, backend.Set{"b": newFakeBackend()}, time.Hour, time.Hour, 10, discardLogger())
	r.fail(context.Background(), registry.ClaimedBlob{Hash: "h"}, nil) // no panic
}

func TestCleanupStaging_UnknownBackend(t *testing.T) {
	reg := &fakeRegistry{}
	r := NewRunner(reg, backend.Set{"b": newFakeBackend()}, time.Hour, time.Hour, 10, discardLogger())
	r.cleanupStaging(context.Background(), []registry.StagingCleanup{{Backend: "does-not-exist", StagingKey: "k"}})
}

func TestCleanupStaging_DeleteError_Logged(t *testing.T) {
	reg := &fakeRegistry{}
	be := newFakeBackend()
	be.errDelete = errFake
	r := NewRunner(reg, backend.Set{"b": be}, time.Hour, time.Hour, 10, discardLogger())
	r.cleanupStaging(context.Background(), []registry.StagingCleanup{{Backend: "b", StagingKey: "k"}})
}

func TestRun_StopsOnContextCancel(t *testing.T) {
	reg := &fakeRegistry{}
	r := NewRunner(reg, backend.Set{"b": newFakeBackend()}, time.Millisecond, time.Hour, 10, discardLogger())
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
	reg := &fakeRegistry{errClaim: errFake}
	r := NewRunner(reg, backend.Set{"b": newFakeBackend()}, time.Hour, time.Hour, 10, nil)
	r.tick(context.Background()) // must not panic
}

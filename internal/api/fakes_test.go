package api_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/api"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

// fakeRegistry is an in-memory stand-in for *registry.Store, implementing
// api.Registry. Each method can be forced to fail via the errXxx fields, so
// tests can hit handler error branches that are impractical to trigger
// against a real Postgres on demand.
type fakeRegistry struct {
	mu sync.Mutex

	usage   map[string]registry.NamespaceUsage
	refs    map[string]*registry.Blob // key: namespace+"/"+objectID
	pending map[uuid.UUID]*registry.PendingUpload

	dedupHashes map[string]bool

	errGetNamespaceUsage    error
	errPutObject            error
	errResolveRef           error
	errDeleteRef            error
	errCreatePendingUpload  error
	errGetPendingUpload     error
	errFinalizeUpload       error
	errDeletePendingUpload  error
	errPing                 error
	resolveRefNotFound      bool
	deleteRefNotFound       bool
	getPendingUploadMissing bool

	// finalizeUploadCleanup, if set, is returned by FinalizeUpload alongside
	// a "verified" PendingUpload - simulates the already-verified-elsewhere
	// dedup case (see registry.Store.FinalizeUpload).
	finalizeUploadCleanup *registry.StagingCleanup

	// onPutObject, if set, runs inside PutObject before it commits -
	// simulates something (GC) acting concurrently with the request.
	onPutObject func()
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{
		usage:       map[string]registry.NamespaceUsage{},
		refs:        map[string]*registry.Blob{},
		pending:     map[uuid.UUID]*registry.PendingUpload{},
		dedupHashes: map[string]bool{},
	}
}

func refKey(namespace, objectID string) string { return namespace + "/" + objectID }

func (f *fakeRegistry) GetNamespaceUsage(ctx context.Context, namespace string) (registry.NamespaceUsage, error) {
	if f.errGetNamespaceUsage != nil {
		return registry.NamespaceUsage{}, f.errGetNamespaceUsage
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.usage[namespace], nil
}

func (f *fakeRegistry) PutObject(ctx context.Context, namespace, objectID, hash string, size int64, be, location string) (bool, error) {
	if f.errPutObject != nil {
		return false, f.errPutObject
	}
	if f.onPutObject != nil {
		f.onPutObject()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	dedup := f.dedupHashes[hash]
	f.dedupHashes[hash] = true
	f.refs[refKey(namespace, objectID)] = &registry.Blob{Hash: hash, Size: size, Backend: be, Location: location, Status: "verified"}
	u := f.usage[namespace]
	u.BytesUsed += size
	u.BlobCount++
	f.usage[namespace] = u
	return dedup, nil
}

func (f *fakeRegistry) ResolveRef(ctx context.Context, namespace, objectID string) (*registry.Blob, error) {
	if f.errResolveRef != nil {
		return nil, f.errResolveRef
	}
	if f.resolveRefNotFound {
		return nil, registry.ErrNotFound
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.refs[refKey(namespace, objectID)]
	if !ok {
		return nil, registry.ErrNotFound
	}
	return b, nil
}

func (f *fakeRegistry) DeleteRef(ctx context.Context, namespace, objectID string) error {
	if f.errDeleteRef != nil {
		return f.errDeleteRef
	}
	if f.deleteRefNotFound {
		return registry.ErrNotFound
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := refKey(namespace, objectID)
	if _, ok := f.refs[key]; !ok {
		return registry.ErrNotFound
	}
	delete(f.refs, key)
	return nil
}

func (f *fakeRegistry) CreatePendingUpload(ctx context.Context, p registry.NewPendingUpload) error {
	if f.errCreatePendingUpload != nil {
		return f.errCreatePendingUpload
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending[p.UploadID] = &registry.PendingUpload{
		UploadID:    p.UploadID,
		StagingKey:  p.StagingKey,
		Backend:     p.Backend,
		Namespace:   p.Namespace,
		ObjectID:    p.ObjectID,
		ClaimedSize: p.ClaimedSize,
		Status:      "staged",
		ExpiresAt:   p.ExpiresAt,
	}
	return nil
}

func (f *fakeRegistry) GetPendingUpload(ctx context.Context, uploadID uuid.UUID) (*registry.PendingUpload, error) {
	if f.errGetPendingUpload != nil {
		return nil, f.errGetPendingUpload
	}
	if f.getPendingUploadMissing {
		return nil, registry.ErrNotFound
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	pu, ok := f.pending[uploadID]
	if !ok {
		return nil, registry.ErrNotFound
	}
	cp := *pu
	return &cp, nil
}

func (f *fakeRegistry) FinalizeUpload(ctx context.Context, uploadID uuid.UUID, claimedHash string) (*registry.PendingUpload, *registry.StagingCleanup, error) {
	if f.errFinalizeUpload != nil {
		return nil, nil, f.errFinalizeUpload
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	pu, ok := f.pending[uploadID]
	if !ok {
		return nil, nil, registry.ErrNotFound
	}
	pu.ClaimedHash = &claimedHash
	if f.finalizeUploadCleanup != nil {
		pu.Status = "verified"
		cp := *pu
		return &cp, f.finalizeUploadCleanup, nil
	}
	pu.Status = "verifying"
	cp := *pu
	return &cp, nil, nil
}

func (f *fakeRegistry) DeletePendingUpload(ctx context.Context, uploadID uuid.UUID) error {
	if f.errDeletePendingUpload != nil {
		return f.errDeletePendingUpload
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.pending, uploadID)
	return nil
}

func (f *fakeRegistry) Ping(ctx context.Context) error {
	return f.errPing
}

var _ api.Registry = (*fakeRegistry)(nil)

// fakeBackend is an in-memory stand-in for backend.Backend, with the same
// on-demand-failure pattern as fakeRegistry.
type fakeBackend struct {
	mu   sync.Mutex
	data map[string][]byte
	puts int // how many times Put was called, successful or not

	presignGetOK, presignPutOK bool
	presignURL                 string

	errPut        error
	errGet        error
	errStat       error
	errExists     error
	errDelete     error
	errCopy       error
	errPresignGet error
	errPresignPut error
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{data: map[string][]byte{}, presignGetOK: true, presignPutOK: true, presignURL: "https://backend.example/presigned"}
}

func (f *fakeBackend) putCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.puts
}

func (f *fakeBackend) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	f.mu.Lock()
	f.puts++
	f.mu.Unlock()
	if f.errPut != nil {
		return f.errPut
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data[key] = b
	return nil
}

func (f *fakeBackend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if f.errGet != nil {
		return nil, f.errGet
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.data[key]
	if !ok {
		return nil, backend.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (f *fakeBackend) Stat(ctx context.Context, key string) (int64, error) {
	if f.errStat != nil {
		return 0, f.errStat
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.data[key]
	if !ok {
		return 0, backend.ErrNotFound
	}
	return int64(len(b)), nil
}

func (f *fakeBackend) Exists(ctx context.Context, key string) (bool, error) {
	if f.errExists != nil {
		return false, f.errExists
	}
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
	defer f.mu.Unlock()
	delete(f.data, key)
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
	if f.errPresignGet != nil {
		return "", false, f.errPresignGet
	}
	return f.presignURL, f.presignGetOK, nil
}

func (f *fakeBackend) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	if f.errPresignPut != nil {
		return "", false, f.errPresignPut
	}
	return f.presignURL, f.presignPutOK, nil
}

var _ backend.Backend = (*fakeBackend)(nil)

var errFake = errors.New("fake: injected failure")

// Package backend abstracts over where blob bytes physically live. The rest
// of the handler only ever deals with (backend name, key) pairs from the
// registry - it never needs to know whether that means an object in R2,
// self-hosted RustFS, or any other S3-compatible store.
package backend

import (
	"context"
	"errors"
	"io"
	"time"
)

var ErrNotFound = errors.New("backend: object not found")

// Backend is the one interface every storage tier implements. Put/Get/Stat/
// Delete/Exists are the operations every backend must support; PresignGet/
// PresignPut/Copy are best-effort and report ok=false when the backend can't
// do them - the API layer falls back to streaming the bytes through the
// handler itself for that case (see internal/api's streamBackendObject).
type Backend interface {
	// Put stores r under key. Implementations should treat this as
	// idempotent: if key already exists, overwriting it with the same bytes
	// is harmless (blobs are content-addressed and immutable in practice).
	Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error

	Get(ctx context.Context, key string) (io.ReadCloser, error)

	// Stat reports the size of an existing object without reading its
	// bytes - used for the cheap size-check on presigned direct uploads
	// before any hashing happens.
	Stat(ctx context.Context, key string) (size int64, err error)

	Exists(ctx context.Context, key string) (bool, error)

	Delete(ctx context.Context, key string) error

	// Copy duplicates src to dst within the same backend. Used to promote a
	// verified presigned-upload's staging object to its canonical
	// hash-keyed location.
	Copy(ctx context.Context, srcKey, dstKey string) error

	// PresignGet/PresignPut mint a short-lived direct-access URL. ok=false
	// means this backend can't do it (the caller must use an alternate data
	// path instead, e.g. the streaming upload/download endpoints).
	PresignGet(ctx context.Context, key string, ttl time.Duration) (url string, ok bool, err error)
	PresignPut(ctx context.Context, key string, ttl time.Duration) (url string, ok bool, err error)
}

// Set is the collection of configured backends, keyed by the name used in
// registry rows (blobs.backend) and placement config.
type Set map[string]Backend

func (s Set) Get(name string) (Backend, error) {
	b, ok := s[name]
	if !ok {
		return nil, errors.New("backend: unknown backend " + name)
	}
	return b, nil
}

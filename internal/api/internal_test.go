package api

// White-box tests (package api, not api_test) for the defensive
// objectID=="" checks in handlePutObject/handlePresignUpload. These
// branches are unreachable through Router(): the registered pattern
// "/v1/objects/{object_id}" uses Go's net/http wildcard segment matching,
// which never matches an empty segment - so there's no real HTTP request
// that reaches the handler with an empty object_id. SetPathValue lets us
// call the handler directly to confirm the defensive check still does the
// right thing if that ever changed.

import (
	"net/http/httptest"
	"testing"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
)

func testPlacement() backend.PlacementConfig { return backend.PlacementConfig{Default: "b"} }

func TestHandlePutObject_EmptyObjectID(t *testing.T) {
	srv := NewServer(nil, nil, testPlacement(), config.UploadConfig{}, nil, config.RateLimitConfig{RequestsPerSecond: 1000, Burst: 1000}, nil)
	req := httptest.NewRequest("PUT", "/v1/objects/x", nil)
	req.SetPathValue("object_id", "")
	rec := httptest.NewRecorder()

	srv.handlePutObject(rec, req)

	if rec.Code != 400 {
		t.Fatalf("expected 400 for an empty object_id, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_EmptyObjectID(t *testing.T) {
	srv := NewServer(nil, nil, testPlacement(), config.UploadConfig{}, nil, config.RateLimitConfig{RequestsPerSecond: 1000, Burst: 1000}, nil)
	req := httptest.NewRequest("POST", "/v1/objects/x/presign-upload", nil)
	req.SetPathValue("object_id", "")
	rec := httptest.NewRecorder()

	srv.handlePresignUpload(rec, req)

	if rec.Code != 400 {
		t.Fatalf("expected 400 for an empty object_id, got %d", rec.Code)
	}
}

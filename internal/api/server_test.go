package api_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/api"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

func TestRateLimit_ExceededReturns429(t *testing.T) {
	reg := newFakeRegistry()
	opts := testServerOpts{rateCfg: config.RateLimitConfig{RequestsPerSecond: 0.001, Burst: 1}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, opts)

	first := doRequest(h, http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
	if first.Code == http.StatusTooManyRequests {
		t.Fatalf("did not expect the first request (within burst) to be rate limited")
	}
	second := doRequest(h, http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("expected the second request past the burst to be rate limited with 429, got %d", second.Code)
	}
}

func TestCheckQuota_GetNamespaceUsageError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errGetNamespaceUsage = errFake
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxBytes: 1000}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{quotas: quotas})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected 507 when the underlying usage lookup fails, got %d", rec.Code)
	}
}

func TestCheckQuota_MaxBlobsExceeded(t *testing.T) {
	reg := newFakeRegistry()
	reg.usage["fileshare"] = registry.NamespaceUsage{BlobCount: 1}
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxBlobs: 1}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{quotas: quotas})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-new", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected 507 when max_blobs is exceeded, got %d", rec.Code)
	}
}

func TestRequestID_CustomHeaderIsEchoed(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	req := httptestRequest(http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
	req.Header.Set("X-Request-Id", "my-custom-id")
	rec := recordRequest(h, req)

	if got := rec.Header().Get("X-Request-Id"); got != "my-custom-id" {
		t.Fatalf("expected the custom X-Request-Id to be echoed back, got %q", got)
	}
}

func TestRequestID_InvalidHeaderIsReplaced(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})

	for name, id := range map[string]string{
		"too long":  strings.Repeat("a", 129),
		"has space": "id with spaces",
	} {
		t.Run(name, func(t *testing.T) {
			req := httptestRequest(http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
			req.Header.Set("X-Request-Id", id)
			rec := recordRequest(h, req)
			if got := rec.Header().Get("X-Request-Id"); got == id || got == "" {
				t.Fatalf("expected an invalid X-Request-Id to be replaced by a generated one, got %q", got)
			}
		})
	}
}

func TestCheckQuota_UnderLimitSucceeds(t *testing.T) {
	reg := newFakeRegistry()
	reg.usage["fileshare"] = registry.NamespaceUsage{BytesUsed: 1, BlobCount: 1}
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxBytes: 1000, MaxBlobs: 1000}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{quotas: quotas})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 when comfortably within quota, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestNewServer_NilLoggerDefaultsToSlogDefault(t *testing.T) {
	reg := newFakeRegistry()
	srv := api.NewServer(reg, backend.Set{"b": newFakeBackend()}, backend.PlacementConfig{Default: "b"}, testUploadCfg(), nil, generousRateLimit, nil)
	rec := doRequest(srv.Router(), http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with a nil logger (should default rather than panic), got %d", rec.Code)
	}
}

func TestRequestID_GeneratedWhenAbsent(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
	if rec.Header().Get("X-Request-Id") == "" {
		t.Fatal("expected a generated X-Request-Id when the caller doesn't send one")
	}
}

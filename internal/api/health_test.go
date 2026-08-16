package api_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/vanishedbydefa/obelix/internal/api"
	"github.com/vanishedbydefa/obelix/internal/backend"
)

func TestHealthz(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	api.Healthz(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Body.String() != "ok" {
		t.Fatalf("expected body %q, got %q", "ok", rec.Body.String())
	}
}

func TestReadyz(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		reg := newFakeRegistry()
		srv := api.NewServer(reg, backend.Set{}, backend.PlacementConfig{Default: "b"}, testUploadCfg(), nil, generousRateLimit, discardLogger())
		rec := httptest.NewRecorder()
		srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	})

	t.Run("registry unreachable", func(t *testing.T) {
		reg := newFakeRegistry()
		reg.errPing = errFake
		srv := api.NewServer(reg, backend.Set{}, backend.PlacementConfig{Default: "b"}, testUploadCfg(), nil, generousRateLimit, discardLogger())
		rec := httptest.NewRecorder()
		srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rec.Code)
		}
	})
}

func TestMetricsRouter(t *testing.T) {
	reg := newFakeRegistry()
	srv := api.NewServer(reg, backend.Set{}, backend.PlacementConfig{Default: "b"}, testUploadCfg(), nil, generousRateLimit, discardLogger())
	mux := srv.MetricsRouter()

	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d", path, rec.Code)
		}
	}
}

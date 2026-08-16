package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vanishedbydefa/obelix/internal/metrics"
)

func TestHandler_ServesPrometheusExposition(t *testing.T) {
	metrics.UploadBytesTotal.Add(0) // ensure the collector has been touched at least once

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()

	metrics.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "obelix_upload_bytes_total") {
		t.Fatalf("expected exposition output to mention obelix_upload_bytes_total, got:\n%s", rec.Body.String())
	}
}

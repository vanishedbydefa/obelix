package api_test

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/vanishedbydefa/obelix/internal/api"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
)

// discardLogger silences request logging noise in test output.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// generousRateLimit is high enough that no test below trips it by accident;
// rate limiting itself gets its own dedicated test with a tight limit.
var generousRateLimit = config.RateLimitConfig{RequestsPerSecond: 1000, Burst: 1000}

func testUploadCfg() config.UploadConfig {
	return config.UploadConfig{
		PresignTTL:       config.Duration(15 * time.Minute),
		DownloadTTL:      config.Duration(15 * time.Minute),
		MaxDirectPutSize: 5 * 1024 * 1024 * 1024,
	}
}

type testServerOpts struct {
	quotas    map[string]config.QuotaConfig
	rateCfg   config.RateLimitConfig
	upload    config.UploadConfig
	placement backend.PlacementConfig
}

func newTestServer(reg api.Registry, backends backend.Set, opts testServerOpts) http.Handler {
	rateCfg := opts.rateCfg
	if rateCfg == (config.RateLimitConfig{}) {
		rateCfg = generousRateLimit
	}
	upload := opts.upload
	if upload == (config.UploadConfig{}) {
		upload = testUploadCfg()
	}
	placement := opts.placement
	if placement.Default == "" {
		placement = backend.PlacementConfig{Default: "b"}
	}
	srv := api.NewServer(reg, backends, placement, upload, opts.quotas, rateCfg, discardLogger())
	return srv.Router()
}

// withClientCert stamps req with a fake verified client certificate whose
// Subject CN is namespace - exactly what auth.Middleware extracts, without
// needing a real TLS handshake in these handler-level tests.
func withClientCert(req *http.Request, namespace string) *http.Request {
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: namespace}}}}
	return req
}

func httptestRequest(method, path, namespace string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, path, body)
	if namespace != "" {
		withClientCert(req, namespace)
	}
	return req
}

func recordRequest(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func doRequest(h http.Handler, method, path, namespace string, body io.Reader) *httptest.ResponseRecorder {
	return recordRequest(h, httptestRequest(method, path, namespace, body))
}

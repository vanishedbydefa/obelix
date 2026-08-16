package api

import (
	"net/http"

	"github.com/vanishedbydefa/obelix/internal/metrics"
)

// Healthz reports process liveness only - no dependency checks, so it never
// flaps due to a slow database.
func Healthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// Readyz checks the registry is reachable, so a load balancer can take an
// instance out of rotation if its DB connection is broken.
func (s *Server) Readyz(w http.ResponseWriter, r *http.Request) {
	if err := s.reg.Ping(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "registry unreachable")
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// MetricsRouter builds the plain-HTTP (no mTLS) listener for health checks
// and Prometheus scraping. Kept on a separate port/listener from the /v1
// API deliberately: the main listener requires a client certificate on
// every connection at the TLS layer, which liveness probes and scrapers
// typically can't present - see design.md §12 and internal/auth.
func (s *Server) MetricsRouter() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", Healthz)
	mux.HandleFunc("GET /readyz", s.Readyz)
	mux.Handle("GET /metrics", metrics.Handler())
	return mux
}

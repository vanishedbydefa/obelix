// Package api implements the versioned (/v1) HTTP contract described in
// design.md §6/§12: streaming and presigned upload, redirect-based
// download, ref deletion, and presigned-upload status polling. Every
// handler runs behind auth.Middleware, so namespace is always available
// from the request context - never trusted from the request body itself.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"

	"github.com/vanishedbydefa/obelix/internal/auth"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
	"github.com/vanishedbydefa/obelix/internal/metrics"
)

type Server struct {
	reg       Registry
	backends  backend.Set
	placement backend.PlacementConfig
	upload    config.UploadConfig
	quotas    map[string]config.QuotaConfig
	rateCfg   config.RateLimitConfig
	limiters  sync.Map // namespace -> *rate.Limiter
	logger    *slog.Logger
}

func NewServer(
	reg Registry,
	backends backend.Set,
	placement backend.PlacementConfig,
	upload config.UploadConfig,
	quotas map[string]config.QuotaConfig,
	rateCfg config.RateLimitConfig,
	logger *slog.Logger,
) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		reg:       reg,
		backends:  backends,
		placement: placement,
		upload:    upload,
		quotas:    quotas,
		rateCfg:   rateCfg,
		logger:    logger,
	}
}

// Router builds the full /v1 API. Every route is mTLS-protected and meant to
// be served on a TLS listener configured with auth.LoadServerTLSConfig -
// health/metrics endpoints are deliberately not registered here, see
// cmd/obelixd.
func (s *Server) Router() http.Handler {
	authMux := http.NewServeMux()
	authMux.Handle("PUT /v1/objects/{object_id}", s.route("put_object", s.handlePutObject))
	authMux.Handle("GET /v1/objects/{object_id}", s.route("get_object", s.handleGetObject))
	authMux.Handle("DELETE /v1/objects/{object_id}", s.route("delete_object", s.handleDeleteObject))
	authMux.Handle("POST /v1/objects/{object_id}/presign-upload", s.route("presign_upload", s.handlePresignUpload))
	authMux.Handle("POST /v1/uploads/{upload_id}/finalize", s.route("finalize_upload", s.handleFinalizeUpload))
	authMux.Handle("GET /v1/uploads/{upload_id}", s.route("get_upload_status", s.handleGetUploadStatus))

	return auth.Middleware(authMux)
}

// route wraps a handler with request-ID propagation (outermost, so it's
// available to everything else), then rate limiting, then logging+metrics.
// The route name is explicit (rather than introspected from the matched mux
// pattern) so metric/log cardinality is exactly the set of endpoints we
// defined.
func (s *Server) route(name string, h http.HandlerFunc) http.Handler {
	var handler http.Handler = h
	handler = s.withRateLimit(handler)
	handler = s.withObservability(name, handler)
	handler = withRequestID(handler)
	return handler
}

type requestIDKey struct{}

// requestIDFromContext returns the per-request correlation ID set by
// withRequestID, so handlers can attach it to their own error logs and
// callers can attach it to a support request.
func requestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// maxRequestIDLen bounds a caller-supplied X-Request-Id, which is logged on
// every line of the request and echoed back.
const maxRequestIDLen = 128

// withRequestID honors an incoming X-Request-Id (e.g. from an upstream
// proxy or the calling service's own request tracing) so a request can be
// correlated end-to-end across services, generating a fresh one otherwise -
// also when the incoming one is too long or not plain printable ASCII.
// It's always echoed back on the response.
func withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-Id")
		if !validRequestID(id) {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-Id", id)
		ctx := context.WithValue(r.Context(), requestIDKey{}, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func validRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

// maxObjectIDLen bounds the caller-chosen object_id stored with every ref.
const maxObjectIDLen = 1024

// validObjectID rejects an object_id that's empty or unreasonably long,
// writing the 400 itself.
func validObjectID(w http.ResponseWriter, objectID string) bool {
	if objectID == "" || len(objectID) > maxObjectIDLen {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("object_id must be 1 to %d bytes", maxObjectIDLen))
		return false
	}
	return true
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (s *Server) withObservability(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		elapsed := time.Since(start)

		ns, _ := auth.NamespaceFromContext(r.Context())
		s.logger.Info("request",
			"route", route, "method", r.Method, "path", r.URL.Path,
			"status", sw.status, "duration_ms", elapsed.Milliseconds(), "namespace", ns,
			"request_id", requestIDFromContext(r.Context()),
		)
		metrics.HTTPRequestsTotal.WithLabelValues(route, r.Method, strconv.Itoa(sw.status)).Inc()
		metrics.HTTPRequestDuration.WithLabelValues(route, r.Method).Observe(elapsed.Seconds())
	})
}

func (s *Server) withRateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ns, ok := auth.NamespaceFromContext(r.Context()); ok {
			if !s.limiterFor(ns).Allow() {
				writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) limiterFor(namespace string) *rate.Limiter {
	if v, ok := s.limiters.Load(namespace); ok {
		return v.(*rate.Limiter)
	}
	l := rate.NewLimiter(rate.Limit(s.rateCfg.RequestsPerSecond), s.rateCfg.Burst)
	actual, _ := s.limiters.LoadOrStore(namespace, l)
	return actual.(*rate.Limiter)
}

// checkQuota is a best-effort, non-atomic check: it can race with a
// concurrent request from the same namespace and let a namespace slightly
// overshoot its quota under contention. That's an acceptable trade-off for
// a soft usage cap - it is not a security boundary, just abuse mitigation.
func (s *Server) checkQuota(ctx context.Context, namespace string, addBytes int64) error {
	q, ok := s.quotas[namespace]
	if !ok {
		return nil
	}
	usage, err := s.reg.GetNamespaceUsage(ctx, namespace)
	if err != nil {
		return err
	}
	if q.MaxBytes > 0 && usage.BytesUsed+addBytes > q.MaxBytes {
		return errQuotaExceeded
	}
	if q.MaxBlobs > 0 && usage.BlobCount+1 > q.MaxBlobs {
		return errQuotaExceeded
	}
	return nil
}

// checkObjectSize enforces the namespace's optional per-upload size cap
// (QuotaConfig.MaxObjectBytes) - a policy limit a namespace can opt into,
// distinct from checkQuota's total-usage accounting and from
// upload.MaxDirectPutSize, which only caps what the presigned-upload path
// can technically support before falling back to streaming.
func (s *Server) checkObjectSize(namespace string, size int64) error {
	if q, ok := s.quotas[namespace]; ok && q.MaxObjectBytes > 0 && size > q.MaxObjectBytes {
		return errObjectTooLarge
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var errQuotaExceeded = errors.New("api: namespace quota exceeded")
var errObjectTooLarge = errors.New("api: object exceeds this namespace's configured max_object_bytes")

// Shared error message strings, so every handler reports these identically.
const (
	msgInternalError = "internal error"
	// msgInsufficientTempSpace is returned (507) when the streaming PUT's
	// spool volume can't hold the upload - distinct from the quota 507 so a
	// caller can tell "you're over your cap" from "the server is full".
	msgInsufficientTempSpace = "insufficient temporary storage on the server for an upload of this size"
	msgObjectNotFound        = "object not found"
	msgUploadNotFound        = "upload not found"
)

type errorResponse struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

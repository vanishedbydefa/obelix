// Package metrics holds the process-wide Prometheus collectors. Every
// package that wants to record something imports this one and uses the
// exported collectors directly - there's exactly one registry, no
// per-component metrics wiring.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "obelix_http_requests_total",
		Help: "HTTP requests by route, method and status class.",
	}, []string{"route", "method", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "obelix_http_request_duration_seconds",
		Help:    "HTTP request latency by route.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route", "method"})

	UploadBytesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "obelix_upload_bytes_total",
		Help: "Bytes streamed through the handler via the server-side upload path.",
	})

	GCBlobsDeletedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "obelix_gc_blobs_deleted_total",
		Help: "Blobs physically deleted by GC sweeps.",
	})

	GCSweepDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "obelix_gc_sweep_duration_seconds",
		Help:    "Duration of each GC sweep that this instance actually ran (won the advisory lock).",
		Buckets: prometheus.DefBuckets,
	})

	VerificationFailuresTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "obelix_verification_failures_total",
		Help: "Presigned uploads whose staged bytes didn't hash to the claimed value. A nonzero rate is a signal of client bugs or abuse - alert on this.",
	})

	VerificationSuccessTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "obelix_verification_success_total",
		Help: "Presigned uploads whose staged bytes were confirmed to match the claimed hash.",
	})

	PendingUploadsActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "obelix_pending_uploads_active",
		Help: "Presigned uploads currently staged or awaiting verification.",
	})
)

// Handler serves the Prometheus exposition format.
func Handler() http.Handler {
	return promhttp.Handler()
}

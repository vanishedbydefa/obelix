package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/vanishedbydefa/obelix/internal/auth"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/metrics"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

type putObjectResponse struct {
	Hash  string `json:"hash"`
	Size  int64  `json:"size"`
	Dedup bool   `json:"dedup"`
}

// handlePutObject is the streaming upload path (design.md §6.1): the
// handler itself computes the hash as bytes pass through, which is what
// makes this path trustworthy by construction - unlike the presigned direct
// upload path, no async verification is needed here.
func (s *Server) handlePutObject(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	namespace, _ := auth.NamespaceFromContext(ctx)
	objectID := r.PathValue("object_id")
	if !validObjectID(w, objectID) {
		return
	}
	if r.ContentLength < 0 {
		writeError(w, http.StatusLengthRequired, "Content-Length header is required")
		return
	}
	if err := s.checkObjectSize(namespace, r.ContentLength); err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
		return
	}

	if err := s.checkQuota(ctx, namespace, r.ContentLength); err != nil {
		writeError(w, http.StatusInsufficientStorage, err.Error())
		return
	}

	// The whole body is spooled to disk before anything else happens, so
	// refuse up front when it can't possibly fit rather than discovering
	// that after the client has already streamed most of it (a 507 here
	// costs nothing; one after several GB costs the client the full retry).
	requestID := requestIDFromContext(ctx)
	dir := spoolDir(s.upload.TempDir)
	if avail, err := availableBytes(dir); err != nil {
		s.logger.Warn("could not determine free space in upload temp dir", "dir", dir, "error", err, "request_id", requestID)
	} else if avail >= 0 && r.ContentLength > avail {
		s.logger.Error("insufficient temp space for streaming upload",
			"dir", dir, "available_bytes", avail, "size", r.ContentLength, "request_id", requestID)
		writeError(w, http.StatusInsufficientStorage, msgInsufficientTempSpace)
		return
	}

	tmp, err := os.CreateTemp(dir, "obelix-upload-*")
	if err != nil {
		s.logger.Error("create temp file failed", "dir", dir, "error", err, "request_id", requestID)
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	defer tmp.Close()

	start := time.Now()
	hasher := sha256.New()
	spool := &errTrackingWriter{w: io.MultiWriter(tmp, hasher)}
	n, err := io.Copy(spool, r.Body)
	if err != nil {
		if spool.err != nil {
			// The write side failed: disk full or an I/O error on the spool
			// volume. That's the server's fault, and worth distinguishing
			// from a client that stopped sending - the latter is routine,
			// the former needs an operator.
			s.logger.Error("spooling upload to temp file failed",
				"dir", dir, "error", spool.err, "size", r.ContentLength, "received", n,
				"elapsed_ms", time.Since(start).Milliseconds(), "request_id", requestID)
			if isDiskFull(spool.err) {
				writeError(w, http.StatusInsufficientStorage, msgInsufficientTempSpace)
			} else {
				writeError(w, http.StatusInternalServerError, msgInternalError)
			}
			return
		}
		writeError(w, http.StatusBadRequest, "failed reading request body")
		return
	}
	if n != r.ContentLength {
		writeError(w, http.StatusBadRequest, "uploaded bytes did not match Content-Length")
		return
	}
	hash := hex.EncodeToString(hasher.Sum(nil))
	spoolElapsed := time.Since(start)

	backendName := backend.Choose(n, s.placement)
	be, err := s.backends.Get(backendName)
	if err != nil {
		s.logger.Error("placement chose unknown backend", "backend", backendName, "error", err, "request_id", requestID)
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	exists, err := be.Exists(ctx, hash)
	if err != nil {
		s.logger.Error("backend exists check failed", "backend", backendName, "hash", hash, "error", err, "request_id", requestID)
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	if !exists && !s.putSpooled(ctx, w, be, backendName, hash, tmp, n, r.Header.Get("Content-Type"), spoolElapsed) {
		return
	}

	dedup, err := s.reg.PutObject(ctx, namespace, objectID, hash, n, backendName, hash)
	if err != nil {
		// The backend bytes are deliberately left in place: a concurrent
		// upload of the same content may have committed a blob row pointing
		// at this very key in the meantime, and deleting it would destroy
		// that object. A rare unreferenced leftover is the lesser harm.
		s.logger.Error("registry put object failed; backend object left in place",
			"backend", backendName, "hash", hash, "size", n, "error", err, "request_id", requestID)
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	if exists && !dedup {
		// The bytes existed but no verified row did, so GC may have deleted
		// them as an orphan between the Exists check and our commit. Our
		// ref now protects the row from GC; make sure the bytes are there.
		stillExists, err := be.Exists(ctx, hash)
		if err != nil {
			s.logger.Error("backend exists recheck failed", "backend", backendName, "hash", hash, "error", err, "request_id", requestID)
			writeError(w, http.StatusInternalServerError, msgInternalError)
			return
		}
		if !stillExists && !s.putSpooled(ctx, w, be, backendName, hash, tmp, n, r.Header.Get("Content-Type"), spoolElapsed) {
			return
		}
	}

	metrics.UploadBytesTotal.Add(float64(n))
	writeJSON(w, http.StatusOK, putObjectResponse{Hash: hash, Size: n, Dedup: dedup})
}

// putSpooled pushes the spooled upload in tmp to the backend under hash,
// writing the error response itself on failure.
func (s *Server) putSpooled(ctx context.Context, w http.ResponseWriter, be backend.Backend, backendName, hash string, tmp *os.File, size int64, contentType string, spoolElapsed time.Duration) bool {
	requestID := requestIDFromContext(ctx)
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		s.logger.Error("seek temp file failed", "error", err, "request_id", requestID)
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return false
	}
	putStart := time.Now()
	if err := be.Put(ctx, hash, tmp, size, contentType); err != nil {
		// The one line an operator needs when a client only sees
		// "internal error": which backend, how big, how far in, and the
		// SDK's own error text (part number, HTTP status, ...).
		s.logger.Error("backend put failed",
			"backend", backendName, "hash", hash, "size", size,
			"spool_ms", spoolElapsed.Milliseconds(), "put_ms", time.Since(putStart).Milliseconds(),
			"error", err, "request_id", requestID)
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return false
	}
	return true
}

// handleGetObject resolves (namespace, object_id) to a blob and redirects
// the client straight to the backend (S3/R2 - the handler stays in the
// control path but never the data path); for a backend that can't mint a
// presigned URL for some reason, it falls back to streaming the bytes
// through the handler itself instead.
func (s *Server) handleGetObject(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	namespace, _ := auth.NamespaceFromContext(ctx)
	objectID := r.PathValue("object_id")

	blob, err := s.reg.ResolveRef(ctx, namespace, objectID)
	if errors.Is(err, registry.ErrNotFound) {
		writeError(w, http.StatusNotFound, msgObjectNotFound)
		return
	}
	if err != nil {
		s.logger.Error("resolve ref failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	if blob.Status != "verified" {
		// Not yet (or never) proven trustworthy - as far as any caller can
		// tell, it doesn't exist.
		writeError(w, http.StatusNotFound, msgObjectNotFound)
		return
	}

	be, err := s.backends.Get(blob.Backend)
	if err != nil {
		s.logger.Error("unknown backend for blob", "backend", blob.Backend, "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	url, ok, err := be.PresignGet(ctx, blob.Location, s.upload.DownloadTTL.AsDuration())
	if err != nil {
		s.logger.Error("presign get failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	if ok {
		http.Redirect(w, r, url, http.StatusFound)
		return
	}

	// Backend has no presigned URL configured (or can't do one at all, e.g.
	// S3 credential issues aside): stream the bytes straight through the
	// handler instead of redirecting anywhere.
	s.streamBackendObject(w, r, be, blob.Location)
}

// streamBackendObject streams an object directly from a backend to w - used
// by handleGetObject's fallback for a backend with no presigned URL
// configured for this request.
func (s *Server) streamBackendObject(w http.ResponseWriter, r *http.Request, be backend.Backend, location string) {
	ctx := r.Context()
	rc, err := be.Get(ctx, location)
	if errors.Is(err, backend.ErrNotFound) {
		writeError(w, http.StatusNotFound, msgObjectNotFound)
		return
	}
	if err != nil {
		s.logger.Error("backend get failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	defer rc.Close()

	if rs, ok := rc.(io.ReadSeeker); ok {
		// Gets Range-request support and content-type sniffing for free -
		// useful for video scrubbing/seeking. No name/extension to key off,
		// so content-type comes from sniffing the first 512 bytes.
		http.ServeContent(w, r, "", time.Time{}, rs)
		return
	}
	size, err := be.Stat(ctx, location)
	if err != nil {
		s.logger.Error("backend stat failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, rc); err != nil {
		s.logger.Warn("streaming backend object to client failed", "error", err, "request_id", requestIDFromContext(ctx))
	}
}

// handleDeleteObject removes the caller's ref. The blob's bytes are left
// alone - GC reclaims them once nothing references them anymore.
func (s *Server) handleDeleteObject(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	namespace, _ := auth.NamespaceFromContext(ctx)
	objectID := r.PathValue("object_id")

	err := s.reg.DeleteRef(ctx, namespace, objectID)
	if errors.Is(err, registry.ErrNotFound) {
		writeError(w, http.StatusNotFound, msgObjectNotFound)
		return
	}
	if err != nil {
		s.logger.Error("delete ref failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

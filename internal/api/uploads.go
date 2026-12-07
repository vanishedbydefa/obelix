package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/auth"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

var hashPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

// maxJSONBodyBytes bounds the two small JSON request bodies in this file
// (a couple of fields each) so an authenticated caller can't force the
// server to buffer an arbitrarily large body before the decoder rejects it.
const maxJSONBodyBytes = 4096

type presignUploadRequest struct {
	SizeBytes int64 `json:"size_bytes"`
}

type presignUploadResponse struct {
	UploadID  string    `json:"upload_id"`
	UploadURL string    `json:"upload_url"`
	ExpiresAt time.Time `json:"expires_at"`
}

// handlePresignUpload mints a presigned PUT to a staging location - never
// to the final hash-keyed location, since at this point nothing has been
// hashed or verified yet (design.md §12).
func (s *Server) handlePresignUpload(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	namespace, _ := auth.NamespaceFromContext(ctx)
	objectID := r.PathValue("object_id")
	if !validObjectID(w, objectID) {
		return
	}

	var req presignUploadRequest
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.SizeBytes <= 0 {
		writeError(w, http.StatusBadRequest, "size_bytes must be positive")
		return
	}
	if err := s.checkObjectSize(namespace, req.SizeBytes); err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
		return
	}
	if req.SizeBytes > s.upload.MaxDirectPutSize {
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf(
			"size exceeds the %d byte limit for direct upload; use the streaming PUT endpoint instead", s.upload.MaxDirectPutSize))
		return
	}
	if err := s.checkQuota(ctx, namespace, req.SizeBytes); err != nil {
		writeError(w, http.StatusInsufficientStorage, err.Error())
		return
	}

	backendName := backend.Choose(req.SizeBytes, s.placement)
	be, err := s.backends.Get(backendName)
	if err != nil {
		s.logger.Error("placement chose unknown backend", "backend", backendName, "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	uploadID := uuid.New()
	stagingKey := "staging/" + uploadID.String()
	ttl := s.upload.PresignTTL.AsDuration()

	uploadURL, ok, err := be.PresignPut(ctx, stagingKey, ttl)
	if err != nil {
		s.logger.Error("presign put failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}
	if !ok {
		writeError(w, http.StatusNotImplemented,
			"the configured backend does not support direct upload; use the streaming PUT endpoint")
		return
	}

	expiresAt := time.Now().Add(ttl)
	err = s.reg.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID:    uploadID,
		Namespace:   namespace,
		ObjectID:    objectID,
		Backend:     backendName,
		StagingKey:  stagingKey,
		ClaimedSize: req.SizeBytes,
		ExpiresAt:   expiresAt,
	})
	if err != nil {
		s.logger.Error("create pending upload failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	writeJSON(w, http.StatusOK, presignUploadResponse{
		UploadID:  uploadID.String(),
		UploadURL: uploadURL,
		ExpiresAt: expiresAt,
	})
}

type finalizeUploadRequest struct {
	Hash string `json:"hash"`
}

type finalizeUploadResponse struct {
	Status string `json:"status"`
	Hash   string `json:"hash"`
}

// handleFinalizeUpload does the cheap checks inline (ownership, hash
// format, actual-vs-claimed size) and rejects obviously-bad uploads
// immediately; the expensive part - actually re-hashing the bytes - happens
// asynchronously in internal/verify, since it can't be trusted here no
// matter what the client claims.
func (s *Server) handleFinalizeUpload(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	namespace, _ := auth.NamespaceFromContext(ctx)

	uploadID, err := uuid.Parse(r.PathValue("upload_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid upload_id")
		return
	}

	var req finalizeUploadRequest
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	hash := strings.ToLower(strings.TrimSpace(req.Hash))
	if !hashPattern.MatchString(hash) {
		writeError(w, http.StatusBadRequest, "hash must be a 64-character hex SHA-256 digest")
		return
	}

	pu, ok := s.getOwnedPendingUpload(ctx, w, namespace, uploadID)
	if !ok {
		return
	}
	if pu.Status != "staged" {
		writeError(w, http.StatusConflict, fmt.Sprintf("upload is already %s", pu.Status))
		return
	}

	be, err := s.backends.Get(pu.Backend)
	if err != nil {
		s.logger.Error("unknown backend for pending upload", "backend", pu.Backend, "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	if !s.checkStagedSize(ctx, w, be, pu, uploadID) {
		return
	}

	_, cleanup, err := s.reg.FinalizeUpload(ctx, uploadID, hash)
	switch {
	case errors.Is(err, registry.ErrNotFound):
		writeError(w, http.StatusNotFound, msgUploadNotFound)
		return
	case errors.Is(err, registry.ErrInvalidState):
		// A concurrent finalize of the same upload won the row lock.
		writeError(w, http.StatusConflict, "upload has already been finalized")
		return
	case errors.Is(err, registry.ErrExpired):
		writeError(w, http.StatusGone, "upload expired before it was finalized; start a new one")
		return
	case errors.Is(err, registry.ErrSizeMismatch):
		s.rejectStaged(ctx, be, pu.StagingKey, uploadID)
		writeError(w, http.StatusConflict, "hash does not match the uploaded object's size")
		return
	case err != nil:
		s.logger.Error("finalize upload failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return
	}

	if cleanup != nil {
		// Identical content was already verified under a different upload -
		// this one resolved immediately, so its own staging object is now
		// redundant. Best-effort: GC's staging sweep would eventually catch
		// a leftover here too, but there's no reason to wait for it.
		if err := be.Delete(ctx, cleanup.StagingKey); err != nil {
			s.logger.Error("cleanup redundant staging object failed", "error", err, "request_id", requestIDFromContext(ctx))
		}
		writeJSON(w, http.StatusOK, finalizeUploadResponse{Status: "verified", Hash: hash})
		return
	}

	writeJSON(w, http.StatusAccepted, finalizeUploadResponse{Status: "verifying", Hash: hash})
}

// getOwnedPendingUpload looks up uploadID and confirms it belongs to
// namespace, writing the appropriate error response itself when it
// doesn't. The not-found and wrong-namespace cases deliberately produce the
// same response - never reveal whether an upload_id belonging to a
// different namespace exists.
func (s *Server) getOwnedPendingUpload(ctx context.Context, w http.ResponseWriter, namespace string, uploadID uuid.UUID) (*registry.PendingUpload, bool) {
	pu, err := s.reg.GetPendingUpload(ctx, uploadID)
	if errors.Is(err, registry.ErrNotFound) || (err == nil && pu.Namespace != namespace) {
		writeError(w, http.StatusNotFound, msgUploadNotFound)
		return nil, false
	}
	if err != nil {
		s.logger.Error("get pending upload failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return nil, false
	}
	return pu, true
}

// checkStagedSize confirms the staged object's actual size matches what was
// claimed at presign time, cleaning up and rejecting immediately on
// mismatch - a size mismatch can never hash-match, so there's no reason to
// wait for the async verifier to find that out.
func (s *Server) checkStagedSize(ctx context.Context, w http.ResponseWriter, be backend.Backend, pu *registry.PendingUpload, uploadID uuid.UUID) bool {
	actualSize, err := be.Stat(ctx, pu.StagingKey)
	if errors.Is(err, backend.ErrNotFound) {
		writeError(w, http.StatusConflict, "no object found at the staging location; did the presigned upload complete?")
		return false
	}
	if err != nil {
		s.logger.Error("stat staged object failed", "error", err, "request_id", requestIDFromContext(ctx))
		writeError(w, http.StatusInternalServerError, msgInternalError)
		return false
	}
	if actualSize == pu.ClaimedSize {
		return true
	}

	s.rejectStaged(ctx, be, pu.StagingKey, uploadID)
	writeError(w, http.StatusConflict, "uploaded object size does not match the size declared at presign time")
	return false
}

// rejectStaged discards a presigned upload that can never succeed: its
// staging object and its pending row. Best-effort - a leftover is reaped by
// GC's staging sweep.
func (s *Server) rejectStaged(ctx context.Context, be backend.Backend, stagingKey string, uploadID uuid.UUID) {
	if err := be.Delete(ctx, stagingKey); err != nil {
		s.logger.Error("delete rejected staged object failed", "error", err, "request_id", requestIDFromContext(ctx))
	}
	if err := s.reg.DeletePendingUpload(ctx, uploadID); err != nil {
		s.logger.Error("delete pending upload failed", "error", err, "request_id", requestIDFromContext(ctx))
	}
}

type uploadStatusResponse struct {
	Status string  `json:"status"`
	Hash   *string `json:"hash,omitempty"`
}

// handleGetUploadStatus lets a client poll the outcome of a presigned
// upload after finalize: staged -> verifying -> verified|failed.
func (s *Server) handleGetUploadStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	namespace, _ := auth.NamespaceFromContext(ctx)

	uploadID, err := uuid.Parse(r.PathValue("upload_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid upload_id")
		return
	}

	pu, ok := s.getOwnedPendingUpload(ctx, w, namespace, uploadID)
	if !ok {
		return
	}

	writeJSON(w, http.StatusOK, uploadStatusResponse{Status: pu.Status, Hash: pu.ClaimedHash})
}

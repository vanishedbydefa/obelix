package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

func jsonBody(v any) *bytes.Reader {
	b, _ := json.Marshal(v)
	return bytes.NewReader(b)
}

func presign(t *testing.T, h http.Handler, objectID, namespace string, sizeBytes int) (uploadID, uploadURL string) {
	t.Helper()
	rec := doRequest(h, http.MethodPost, "/v1/objects/"+objectID+"/presign-upload", namespace,
		jsonBody(map[string]any{"size_bytes": sizeBytes}))
	if rec.Code != http.StatusOK {
		t.Fatalf("presign-upload: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		UploadID  string `json:"upload_id"`
		UploadURL string `json:"upload_url"`
	}
	if err := json.NewDecoder(rec.Result().Body).Decode(&out); err != nil {
		t.Fatalf("decode presign response: %v", err)
	}
	return out.UploadID, out.UploadURL
}

func TestHandlePresignUpload_Success(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	uploadID, uploadURL := presign(t, h, "obj-1", "fileshare", 100)
	if uploadID == "" || uploadURL == "" {
		t.Fatal("expected non-empty upload_id and upload_url")
	}
	if _, err := uuid.Parse(uploadID); err != nil {
		t.Fatalf("upload_id should be a valid UUID: %v", err)
	}
}

func TestHandlePresignUpload_InvalidJSON(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", strings.NewReader("not json"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_OversizedBodyRejected(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	huge := strings.Repeat("a", 5000) // over maxJSONBodyBytes (4096)
	body := `{"size_bytes": 100, "content_type": "` + huge + `"}`
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", strings.NewReader(body))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for an oversized body, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_NonPositiveSize(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 0}))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_TooLarge(t *testing.T) {
	reg := newFakeRegistry()
	opts := testServerOpts{upload: config.UploadConfig{
		PresignTTL: config.Duration(time.Minute), DownloadTTL: config.Duration(time.Minute), MaxDirectPutSize: 10,
	}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, opts)
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 999}))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_MaxObjectBytesExceeded(t *testing.T) {
	reg := newFakeRegistry()
	opts := testServerOpts{
		upload: config.UploadConfig{
			PresignTTL: config.Duration(time.Minute), DownloadTTL: config.Duration(time.Minute), MaxDirectPutSize: 999999,
		},
		quotas: map[string]config.QuotaConfig{"fileshare": {MaxObjectBytes: 10}},
	}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, opts)
	// Well within MaxDirectPutSize, but over this namespace's own cap.
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 999}))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_QuotaExceeded(t *testing.T) {
	reg := newFakeRegistry()
	reg.usage["fileshare"] = registry.NamespaceUsage{BytesUsed: 8}
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxBytes: 10}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{quotas: quotas})
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 5}))
	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected 507, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_UnknownBackend(t *testing.T) {
	reg := newFakeRegistry()
	opts := testServerOpts{placement: backend.PlacementConfig{Default: "does-not-exist"}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, opts)
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 5}))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_PresignPutError(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	be.errPresignPut = errFake
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 5}))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_BackendCannotPresign(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	be.presignPutOK = false
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 5}))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("expected 501, got %d", rec.Code)
	}
}

func TestHandlePresignUpload_CreatePendingUploadError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errCreatePendingUpload = errFake
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/objects/obj-1/presign-upload", "fileshare", jsonBody(map[string]any{"size_bytes": 5}))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_Success(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	pu := reg.pending[uuid.MustParse(uploadID)]
	be.data[pu.StagingKey] = []byte("hello") // 5 bytes, matches claimed size

	hash := strings.Repeat("a", 64)
	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": hash}))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestHandleFinalizeUpload_AlreadyVerifiedElsewhereResolvesImmediately covers
// the dedup case: claimedHash was already verified by a completely different
// upload, so this one must resolve to "verified" right away (not "verifying"
// - it would never be revisited by a verifier pass, see
// registry.Store.FinalizeUpload) and its now-redundant staging object must
// be cleaned up.
func TestHandleFinalizeUpload_AlreadyVerifiedElsewhereResolvesImmediately(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	pu := reg.pending[uuid.MustParse(uploadID)]
	be.data[pu.StagingKey] = []byte("hello")

	reg.finalizeUploadCleanup = &registry.StagingCleanup{Backend: "b", StagingKey: pu.StagingKey}

	hash := strings.Repeat("a", 64)
	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": hash}))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if _, stillThere := be.data[pu.StagingKey]; stillThere {
		t.Error("expected the redundant staging object to be deleted")
	}
}

func TestHandleFinalizeUpload_InvalidUploadID(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/uploads/not-a-uuid/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_InvalidJSON(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uuid.NewString()+"/finalize", "fileshare", strings.NewReader("not json"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_InvalidHashFormat(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": "too-short"}))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_NotFound(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uuid.NewString()+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_WrongNamespaceLooksLikeNotFound(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "streaming", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for a different namespace's upload, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_AlreadyProcessed(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	reg.pending[uuid.MustParse(uploadID)].Status = "verifying"

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_UnknownBackend(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	reg.pending[uuid.MustParse(uploadID)].Backend = "does-not-exist"

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_StagedObjectMissing(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5) // never actually PUT to the presigned URL

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 when nothing was staged, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandleFinalizeUpload_StatError(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	be.errStat = errFake

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_SizeMismatch(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	pu := reg.pending[uuid.MustParse(uploadID)]
	be.data[pu.StagingKey] = []byte("way more than five bytes") // claimed size was 5

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 for a size mismatch, got %d: %s", rec.Code, rec.Body.String())
	}
	if _, err := reg.GetPendingUpload(t.Context(), uuid.MustParse(uploadID)); !isNotFound(err) {
		t.Fatalf("expected the pending upload row to be cleaned up after a size mismatch, err=%v", err)
	}
}

func TestHandleFinalizeUpload_SizeMismatch_CleanupErrorsAreLoggedNotFatal(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	pu := reg.pending[uuid.MustParse(uploadID)]
	be.data[pu.StagingKey] = []byte("way more than five bytes")
	be.errDelete = errFake
	reg.errDeletePendingUpload = errFake

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 even when the best-effort cleanup itself fails, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandleFinalizeUpload_RegistryError(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
	pu := reg.pending[uuid.MustParse(uploadID)]
	be.data[pu.StagingKey] = []byte("hello")
	reg.errFinalizeUpload = errFake

	rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleFinalizeUpload_RegistryStateErrors(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err            error
		status         int
		stagingRemoved bool
	}{
		{"concurrent finalize", fmt.Errorf("%w: upload is verifying", registry.ErrInvalidState), http.StatusConflict, false},
		{"expired", registry.ErrExpired, http.StatusGone, false},
		{"hash known with other size", registry.ErrSizeMismatch, http.StatusConflict, true},
		{"row vanished", registry.ErrNotFound, http.StatusNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := newFakeRegistry()
			be := newFakeBackend()
			h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})
			uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)
			pu := reg.pending[uuid.MustParse(uploadID)]
			be.data[pu.StagingKey] = []byte("hello")
			reg.errFinalizeUpload = tc.err

			rec := doRequest(h, http.MethodPost, "/v1/uploads/"+uploadID+"/finalize", "fileshare", jsonBody(map[string]string{"hash": strings.Repeat("a", 64)}))
			if rec.Code != tc.status {
				t.Fatalf("expected %d, got %d: %s", tc.status, rec.Code, rec.Body.String())
			}
			if _, stillThere := be.data[pu.StagingKey]; stillThere == tc.stagingRemoved {
				t.Fatalf("staging object present=%v, expected removed=%v", stillThere, tc.stagingRemoved)
			}
		})
	}
}

func TestHandleGetUploadStatus_Success(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	uploadID, _ := presign(t, h, "obj-1", "fileshare", 5)

	rec := doRequest(h, http.MethodGet, "/v1/uploads/"+uploadID, "fileshare", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

func TestHandleGetUploadStatus_InvalidUploadID(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodGet, "/v1/uploads/not-a-uuid", "fileshare", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandleGetUploadStatus_NotFound(t *testing.T) {
	h := newTestServer(newFakeRegistry(), backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestHandleGetUploadStatus_RegistryError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errGetPendingUpload = errFake
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})
	rec := doRequest(h, http.MethodGet, "/v1/uploads/"+uuid.NewString(), "fileshare", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func isNotFound(err error) bool {
	return err != nil && err.Error() == registry.ErrNotFound.Error()
}

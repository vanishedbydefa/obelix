package api_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
	"github.com/vanishedbydefa/obelix/internal/registry"
)

type errorReader struct{ err error }

func (r errorReader) Read(p []byte) (int, error) { return 0, r.err }

type putObjectOut struct {
	Hash  string `json:"hash"`
	Size  int64  `json:"size"`
	Dedup bool   `json:"dedup"`
}

func putObjectResponse(t *testing.T, rec interface{ Result() *http.Response }) putObjectOut {
	t.Helper()
	var out putObjectOut
	if err := json.NewDecoder(rec.Result().Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return out
}

func TestHandlePutObject_Success(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("hello world"))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	out := putObjectResponse(t, rec)
	if out.Dedup {
		t.Fatal("first upload of new content should not be dedup")
	}
	if out.Size != int64(len("hello world")) {
		t.Fatalf("expected size %d, got %d", len("hello world"), out.Size)
	}
}

func TestHandlePutObject_Dedup(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("same bytes"))
	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-2", "fileshare", strings.NewReader("same bytes"))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if out := putObjectResponse(t, rec); !out.Dedup {
		t.Fatal("second upload of identical content should be dedup")
	}
}

func TestHandlePutObject_NegativeContentLength(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	req := httptestRequest(http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	req.ContentLength = -1
	rec := recordRequest(h, req)
	if rec.Code != http.StatusLengthRequired {
		t.Fatalf("expected 411, got %d", rec.Code)
	}
}

func TestHandlePutObject_QuotaExceeded(t *testing.T) {
	reg := newFakeRegistry()
	reg.usage["fileshare"] = registry.NamespaceUsage{BytesUsed: 8}
	be := newFakeBackend()
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxBytes: 10}}
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{quotas: quotas})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("hello")) // 5 bytes, 8+5>10
	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected 507, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandlePutObject_MaxObjectBytesExceeded(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxObjectBytes: 3}}
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{quotas: quotas})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("hello")) // 5 bytes > cap of 3
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandlePutObject_MaxObjectBytesUnsetAllowsAnySize(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	quotas := map[string]config.QuotaConfig{"fileshare": {MaxBytes: 1000}} // MaxObjectBytes left at 0 (unlimited)
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{quotas: quotas})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("hello world"))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandlePutObject_ContentLengthMismatch(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	req := httptestRequest(http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("abc"))
	req.ContentLength = 10 // declared far more than the 3 bytes actually sent
	rec := recordRequest(h, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandlePutObject_BodyReadError(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	req := httptestRequest(http.MethodPut, "/v1/objects/obj-1", "fileshare", errorReader{err: errors.New("boom")})
	req.ContentLength = 5 // declare a real length so the handler gets past the 411 check and into io.Copy
	rec := recordRequest(h, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for a body read error, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandlePutObject_PlacementChoosesUnknownBackend(t *testing.T) {
	reg := newFakeRegistry()
	opts := testServerOpts{placement: backend.PlacementConfig{Default: "does-not-exist"}}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, opts)

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandlePutObject_BackendExistsError(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	be.errExists = errFake
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandlePutObject_BackendPutError(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	be.errPut = errFake
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandlePutObject_RegistryError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errPutObject = errFake
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandlePutObject_CreateTempFileError(t *testing.T) {
	// os.TempDir reads TMPDIR on Unix but TMP/TEMP on Windows - set all
	// three so the OS-default spool dir is unusable on every platform.
	missing := filepath.Join(t.TempDir(), "nonexistent-dir-for-obelix-test")
	t.Setenv("TMPDIR", missing)
	t.Setenv("TMP", missing)
	t.Setenv("TEMP", missing)
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when the temp dir is unusable, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandleGetObject_RedirectsToPresignedURL(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h", Backend: "b", Location: "h", Status: "verified"}
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusFound {
		t.Fatalf("expected 302, got %d: %s", rec.Code, rec.Body.String())
	}
	if loc := rec.Header().Get("Location"); loc != be.presignURL {
		t.Fatalf("expected Location %q, got %q", be.presignURL, loc)
	}
}

// TestHandleGetObject_NoPresignStreamsRealBytes covers a backend that can't
// mint a presigned URL: the handler must stream the actual bytes through
// itself rather than returning an empty body (this was broken - a 200 with
// no body - before the fix this test pins).
func TestHandleGetObject_NoPresignStreamsRealBytes(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h", Backend: "b", Location: "h", Size: 5, Status: "verified"}
	be := newFakeBackend()
	be.presignGetOK = false
	be.data["h"] = []byte("hello")
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Body.String(); got != "hello" {
		t.Fatalf("expected the real object bytes in the response body, got %q", got)
	}
}

func TestHandleGetObject_NoPresignGetFails(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h", Backend: "b", Location: "h", Status: "verified"}
	be := newFakeBackend()
	be.presignGetOK = false
	be.errGet = errors.New("boom")
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleGetObject_NotFound(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/does-not-exist", "fileshare", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestHandleGetObject_NotYetVerifiedLooksLikeNotFound(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h", Backend: "b", Location: "h", Status: "pending"}
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for an unverified blob, got %d", rec.Code)
	}
}

func TestHandleGetObject_UnknownBackend(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h", Backend: "does-not-exist", Location: "h", Status: "verified"}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleGetObject_PresignGetError(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h", Backend: "b", Location: "h", Status: "verified"}
	be := newFakeBackend()
	be.errPresignGet = errFake
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleGetObject_ResolveRefError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errResolveRef = errFake
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	rec := doRequest(h, http.MethodGet, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestHandleDeleteObject(t *testing.T) {
	reg := newFakeRegistry()
	reg.refs[refKey("fileshare", "obj-1")] = &registry.Blob{Hash: "h"}
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	rec := doRequest(h, http.MethodDelete, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHandleDeleteObject_NotFound(t *testing.T) {
	reg := newFakeRegistry()
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	rec := doRequest(h, http.MethodDelete, "/v1/objects/does-not-exist", "fileshare", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestHandleDeleteObject_RegistryError(t *testing.T) {
	reg := newFakeRegistry()
	reg.errDeleteRef = errFake
	h := newTestServer(reg, backend.Set{"b": newFakeBackend()}, testServerOpts{})

	rec := doRequest(h, http.MethodDelete, "/v1/objects/obj-1", "fileshare", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

// TestHandlePutObject_SpoolsToConfiguredTempDir pins that upload.temp_dir
// is honored (the spool file lands there, not in the OS default) and that
// nothing is left behind afterwards - a leaked multi-GB spool file on a
// dedicated volume would quietly fill it up.
func TestHandlePutObject_SpoolsToConfiguredTempDir(t *testing.T) {
	spool := t.TempDir()
	upload := testUploadCfg()
	upload.TempDir = spool
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{upload: upload})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("spooled bytes"))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	entries, err := os.ReadDir(spool)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected the spool file to be removed after the upload, found %d entries", len(entries))
	}
}

func TestHandlePutObject_ConfiguredTempDirUnusable(t *testing.T) {
	upload := testUploadCfg()
	upload.TempDir = filepath.Join(t.TempDir(), "does-not-exist")
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{upload: upload})

	rec := doRequest(h, http.MethodPut, "/v1/objects/obj-1", "fileshare", strings.NewReader("x"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when upload.temp_dir is unusable, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestHandlePutObject_InsufficientTempSpace covers the up-front free-space
// check: a declared Content-Length no disk could hold must be refused with
// 507 before a single body byte is read, so the client doesn't stream
// gigabytes only to be told the server had nowhere to put them.
func TestHandlePutObject_InsufficientTempSpace(t *testing.T) {
	reg := newFakeRegistry()
	be := newFakeBackend()
	h := newTestServer(reg, backend.Set{"b": be}, testServerOpts{})

	body := errorReader{err: errors.New("body must not be read")}
	req := httptestRequest(http.MethodPut, "/v1/objects/obj-1", "fileshare", body)
	req.ContentLength = 1 << 62 // 4 EiB - exceeds any real volume
	rec := recordRequest(h, req)
	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected 507 for an upload larger than the spool volume, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "temporary storage") {
		t.Fatalf("expected the 507 to name temp storage (not the namespace quota), got %s", rec.Body.String())
	}
	if be.putCalls() != 0 {
		t.Fatal("backend must not be touched when the spool check fails")
	}
}

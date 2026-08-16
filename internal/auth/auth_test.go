package auth_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/vanishedbydefa/obelix/internal/auth"
)

// selfSignedCert writes a throwaway self-signed cert/key pair (PEM) to dir
// and returns their paths. Good enough for LoadServerTLSConfig, which only
// parses the keypair and reads the CA bundle - it doesn't validate a chain
// at load time.
func selfSignedCert(t *testing.T, dir, base string) (certPath, keyPath string, certPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: base},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	certPath = filepath.Join(dir, base+".crt")
	keyPath = filepath.Join(dir, base+".key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath, certPEM
}

func TestLoadServerTLSConfig_Success(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, certPEM := selfSignedCert(t, dir, "server")
	caPath := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, certPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}

	cfg, err := auth.LoadServerTLSConfig(certPath, keyPath, caPath)
	if err != nil {
		t.Fatalf("LoadServerTLSConfig: %v", err)
	}
	if cfg.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("expected RequireAndVerifyClientCert, got %v", cfg.ClientAuth)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 minimum, got %x", cfg.MinVersion)
	}
	if len(cfg.Certificates) != 1 {
		t.Fatalf("expected exactly one server certificate loaded")
	}
}

func TestLoadServerTLSConfig_BadCertPath(t *testing.T) {
	dir := t.TempDir()
	_, keyPath, certPEM := selfSignedCert(t, dir, "server")
	caPath := filepath.Join(dir, "ca.crt")
	os.WriteFile(caPath, certPEM, 0o600)

	if _, err := auth.LoadServerTLSConfig(filepath.Join(dir, "missing.crt"), keyPath, caPath); err == nil {
		t.Fatal("expected an error for a missing cert file")
	}
}

func TestLoadServerTLSConfig_BadKeyPath(t *testing.T) {
	dir := t.TempDir()
	certPath, _, certPEM := selfSignedCert(t, dir, "server")
	caPath := filepath.Join(dir, "ca.crt")
	os.WriteFile(caPath, certPEM, 0o600)

	if _, err := auth.LoadServerTLSConfig(certPath, filepath.Join(dir, "missing.key"), caPath); err == nil {
		t.Fatal("expected an error for a missing key file")
	}
}

func TestLoadServerTLSConfig_MissingCAFile(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := selfSignedCert(t, dir, "server")

	if _, err := auth.LoadServerTLSConfig(certPath, keyPath, filepath.Join(dir, "missing-ca.crt")); err == nil {
		t.Fatal("expected an error for a missing CA file")
	}
}

func TestLoadServerTLSConfig_InvalidCAPEM(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, _ := selfSignedCert(t, dir, "server")
	caPath := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, []byte("this is not a PEM certificate"), 0o600); err != nil {
		t.Fatalf("write bad ca file: %v", err)
	}

	if _, err := auth.LoadServerTLSConfig(certPath, keyPath, caPath); err == nil {
		t.Fatal("expected an error for a CA file with no valid certificates")
	}
}

func TestMiddleware_NoTLSConnection(t *testing.T) {
	called := false
	h := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }))

	req := httptest.NewRequest(http.MethodGet, "/v1/objects/x", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with no TLS connection, got %d", rec.Code)
	}
	if called {
		t.Fatal("the wrapped handler must not run when there's no client certificate")
	}
}

func TestMiddleware_NoPeerCertificates(t *testing.T) {
	h := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("must not be called")
	}))

	req := httptest.NewRequest(http.MethodGet, "/v1/objects/x", nil)
	req.TLS = &tls.ConnectionState{}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with zero peer certificates, got %d", rec.Code)
	}
}

func TestMiddleware_EmptyCommonName(t *testing.T) {
	h := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("must not be called")
	}))

	req := httptest.NewRequest(http.MethodGet, "/v1/objects/x", nil)
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{}}}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for a certificate with an empty CN, got %d", rec.Code)
	}
}

func TestMiddleware_ValidCertificateSetsNamespace(t *testing.T) {
	var gotNamespace string
	var gotOK bool
	h := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotNamespace, gotOK = auth.NamespaceFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/v1/objects/x", nil)
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "fileshare"}}}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !gotOK || gotNamespace != "fileshare" {
		t.Fatalf("expected namespace %q in context, got %q (ok=%v)", "fileshare", gotNamespace, gotOK)
	}
}

func TestNamespaceFromContext_Absent(t *testing.T) {
	if _, ok := auth.NamespaceFromContext(context.Background()); ok {
		t.Fatal("expected ok=false for a context with no namespace set")
	}
}

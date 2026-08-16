// Package auth implements the handler's only supported service identity
// mechanism: mTLS. A caller's namespace is derived from its verified client
// certificate, never from anything in the request body or query string, so
// spoofing a namespace requires a mis-issued certificate rather than just an
// API call.
package auth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
)

type contextKey int

const namespaceKey contextKey = iota

// NamespaceFromContext returns the caller's namespace, as established by
// Middleware from its client certificate.
func NamespaceFromContext(ctx context.Context) (string, bool) {
	ns, ok := ctx.Value(namespaceKey).(string)
	return ns, ok
}

// LoadServerTLSConfig builds a TLS config that requires and verifies a
// client certificate against the configured CA bundle on every connection,
// TLS 1.3 minimum - a request with no cert, or one that doesn't chain to
// clientCAFile, is rejected at the handshake itself, before it ever reaches
// Middleware.
func LoadServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server keypair: %w", err)
	}

	caPEM, err := os.ReadFile(clientCAFile)
	if err != nil {
		return nil, fmt.Errorf("read client CA bundle: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("auth: no valid certificates found in client CA bundle")
	}

	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

// Middleware derives the caller's namespace from its verified client
// certificate's Subject CN and injects it into the request context.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "client certificate required", http.StatusUnauthorized)
			return
		}
		cn := r.TLS.PeerCertificates[0].Subject.CommonName
		if cn == "" {
			http.Error(w, "client certificate missing a Subject CN", http.StatusUnauthorized)
			return
		}
		ctx := context.WithValue(r.Context(), namespaceKey, cn)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

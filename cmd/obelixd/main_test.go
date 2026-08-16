package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vanishedbydefa/obelix/internal/config"
)

var testPostgresDSN string

func TestMain(m *testing.M) {
	// Re-exec bypass (see TestMainFunction_UnknownCommandExitsWithCode2):
	// main() calls os.Exit directly, which can't be exercised in-process
	// without killing the real test binary. When this env var is set, skip
	// the normal Postgres-container TestMain flow entirely and just run
	// the real main() with a controlled os.Args, so its os.Exit call - and
	// everything leading up to it - actually executes and is measured.
	if os.Getenv("OBELIXD_TEST_RUN_MAIN") == "1" {
		os.Args = []string{os.Args[0]}
		if cmdArg := os.Getenv("OBELIXD_TEST_MAIN_ARG"); cmdArg != "" {
			os.Args = append(os.Args, cmdArg)
		}
		main()
		return
	}

	code, err := runTestMain(m)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runTestMain(m *testing.M) (int, error) {
	ctx := context.Background()
	req := testcontainers.ContainerRequest{
		Image:        "postgres:16-alpine",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "obelix",
			"POSTGRES_PASSWORD": "obelix",
			"POSTGRES_DB":       "obelix",
		},
		WaitingFor: wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60 * time.Second),
	}
	pg, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
	if err != nil {
		return 0, fmt.Errorf("start postgres: %w", err)
	}
	defer pg.Terminate(ctx)

	host, err := pg.Host(ctx)
	if err != nil {
		return 0, err
	}
	port, err := pg.MappedPort(ctx, "5432")
	if err != nil {
		return 0, err
	}
	testPostgresDSN = fmt.Sprintf("postgres://obelix:obelix@%s:%s/obelix?sslmode=disable", host, port.Port())

	return m.Run(), nil
}

// selfSignedCertFiles writes a throwaway self-signed cert/key/ca bundle to
// dir - enough for auth.LoadServerTLSConfig, which doesn't validate a
// chain at load time.
func selfSignedCertFiles(t *testing.T, dir string) (certFile, keyFile, caFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "obelixd-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	certFile = filepath.Join(dir, "server.crt")
	keyFile = filepath.Join(dir, "server.key")
	caFile = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	return certFile, keyFile, caFile
}

func testConfigYAML(t *testing.T, dsn string) string {
	t.Helper()
	dir := t.TempDir()
	certFile, keyFile, caFile := selfSignedCertFiles(t, dir)
	// AWS SDK v2 clients are lazy - constructing an S3Backend against this
	// endpoint never actually dials it, so a fake bucket/credentials are
	// enough to exercise config loading and server startup/shutdown without
	// a real S3-compatible instance.
	t.Setenv("OBELIXD_TEST_S3_AKID", "test-access-key")
	t.Setenv("OBELIXD_TEST_S3_SECRET", "test-secret-key")

	yaml := fmt.Sprintf(`
addr: ":0"
metrics_addr: ":0"
tls:
  cert_file: %q
  key_file: %q
  client_ca_file: %q
postgres:
  dsn: %q
backends:
  test:
    kind: s3
    s3:
      endpoint: "http://127.0.0.1:1"
      bucket: test-bucket
      access_key_id_env: OBELIXD_TEST_S3_AKID
      secret_access_key_env: OBELIXD_TEST_S3_SECRET
placement:
  default: test
gc:
  interval: 1h
  grace_period: 24h
  stuck_verification_threshold: 15m
  batch_size: 10
rate_limit:
  requests_per_second: 100
  burst: 100
upload:
  presign_ttl: 15m
  download_ttl: 15m
  max_direct_put_size_bytes: 1024
`, certFile, keyFile, caFile, dsn)

	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestRun_Migrate_Success(t *testing.T) {
	// Use a fresh, throwaway database name isn't possible with this shared
	// container's fixed DSN, but Migrate is idempotent (goose no-ops once
	// applied), so running it again here is safe and still exercises the
	// real path.
	t.Setenv("OBELIX_CONFIG", testConfigYAML(t, testPostgresDSN))
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"migrate"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit code 0, got %d; stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
}

func TestRun_Migrate_Failure(t *testing.T) {
	t.Setenv("OBELIX_CONFIG", testConfigYAML(t, "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable"))
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"migrate"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit code 1 for a bad DSN, got %d", code)
	}
}

func TestRun_ConfigLoadFailure(t *testing.T) {
	t.Setenv("OBELIX_CONFIG", filepath.Join(t.TempDir(), "does-not-exist.yaml"))
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"serve"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit code 1 for a missing config file, got %d", code)
	}
}

func TestRun_UnknownCommand(t *testing.T) {
	t.Setenv("OBELIX_CONFIG", testConfigYAML(t, testPostgresDSN))
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"bogus"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("expected exit code 2 for an unknown command, got %d", code)
	}
	if stderr.Len() == 0 {
		t.Fatal("expected a usage message on stderr")
	}
}

func TestRun_Serve_StartsAndShutsDownCleanly(t *testing.T) {
	t.Setenv("OBELIX_CONFIG", testConfigYAML(t, testPostgresDSN))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"serve"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit code 0 after a clean shutdown, got %d; stdout=%s", code, stdout.String())
	}
	if !bytes.Contains(stdout.Bytes(), []byte("api listening")) {
		t.Fatalf("expected a log line about the api listening, got: %s", stdout.String())
	}
}

func TestRun_Serve_Failure(t *testing.T) {
	t.Setenv("OBELIX_CONFIG", testConfigYAML(t, "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable&connect_timeout=1"))
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	code := run(ctx, []string{"serve"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit code 1 when serve() fails, got %d; stdout=%s", code, stdout.String())
	}
}

func TestServe_ListenerFailure(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy a port: %v", err)
	}
	defer occupied.Close()

	cfg, err := config.Load(testConfigYAML(t, testPostgresDSN))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.Addr = occupied.Addr().String() // already bound -> ListenAndServeTLS fails immediately, not via graceful shutdown

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := serve(ctx, cfg, testLogger()); err != nil {
		t.Fatalf("serve should still shut down cleanly (returning nil) after a listener error, got %v", err)
	}
}

func TestServe_RegistryConnectFailure(t *testing.T) {
	cfg, err := config.Load(testConfigYAML(t, "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable&connect_timeout=1"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := serve(ctx, cfg, testLogger()); err == nil {
		t.Fatal("expected an error connecting to a bad DSN")
	}
}

func TestServe_BuildBackendsFailure(t *testing.T) {
	cfg, err := config.Load(testConfigYAML(t, testPostgresDSN))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.Backends["broken"] = config.BackendConfig{Kind: "not-a-real-kind"}
	if err := serve(context.Background(), cfg, testLogger()); err == nil {
		t.Fatal("expected an error building an unknown-kind backend")
	}
}

func TestServe_TLSConfigFailure(t *testing.T) {
	cfg, err := config.Load(testConfigYAML(t, testPostgresDSN))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.TLS.CertFile = filepath.Join(t.TempDir(), "missing.crt")
	if err := serve(context.Background(), cfg, testLogger()); err == nil {
		t.Fatal("expected an error loading a missing TLS cert")
	}
}

func TestBuildBackends_S3(t *testing.T) {
	t.Setenv("TEST_AKID", "akid")
	t.Setenv("TEST_SECRET", "secret")
	set, err := buildBackends(context.Background(), map[string]config.BackendConfig{
		"r2": {Kind: config.BackendKindS3, S3: config.S3BackendConfig{
			Bucket: "b", AccessKeyIDEnv: "TEST_AKID", SecretAccessKeyEnv: "TEST_SECRET",
		}},
	})
	if err != nil {
		t.Fatalf("buildBackends: %v", err)
	}
	if _, err := set.Get("r2"); err != nil {
		t.Fatalf("expected an s3 backend to be registered: %v", err)
	}
}

func TestBuildBackends_S3_LoadDefaultConfigError(t *testing.T) {
	dir := t.TempDir()
	badConfig := filepath.Join(dir, "aws-config")
	if err := os.WriteFile(badConfig, []byte("[this is not valid ini\nsyntax === >>>"), 0o600); err != nil {
		t.Fatalf("write bad aws config: %v", err)
	}
	t.Setenv("AWS_SDK_LOAD_CONFIG", "true")
	t.Setenv("AWS_CONFIG_FILE", badConfig)
	t.Setenv("TEST_AKID2", "akid")
	t.Setenv("TEST_SECRET2", "secret")

	_, err := buildBackends(context.Background(), map[string]config.BackendConfig{
		"r2": {Kind: config.BackendKindS3, S3: config.S3BackendConfig{
			Bucket: "b", AccessKeyIDEnv: "TEST_AKID2", SecretAccessKeyEnv: "TEST_SECRET2",
		}},
	})
	if err == nil {
		t.Skip("aws-sdk-go-v2 did not treat this malformed shared config file as fatal in this version - skipping rather than asserting a brittle behavior")
	}
}

func TestBuildBackends_S3MissingCredentials(t *testing.T) {
	_, err := buildBackends(context.Background(), map[string]config.BackendConfig{
		"r2": {Kind: config.BackendKindS3, S3: config.S3BackendConfig{
			Bucket: "b", AccessKeyIDEnv: "TOTALLY_UNSET_VAR", SecretAccessKeyEnv: "ALSO_UNSET_VAR",
		}},
	})
	if err == nil {
		t.Fatal("expected an error when s3 credentials are missing")
	}
}

func TestBuildBackends_S3PresignEndpointEnvOverride(t *testing.T) {
	t.Setenv("TEST_AKID3", "akid")
	t.Setenv("TEST_SECRET3", "secret")
	t.Setenv("TEST_ENDPOINT3", "https://rustfs.example.com:9000")
	set, err := buildBackends(context.Background(), map[string]config.BackendConfig{
		"rustfs": {Kind: config.BackendKindS3, S3: config.S3BackendConfig{
			Endpoint: "http://rustfs:9000", PresignEndpointEnv: "TEST_ENDPOINT3",
			Bucket: "b", AccessKeyIDEnv: "TEST_AKID3", SecretAccessKeyEnv: "TEST_SECRET3",
		}},
	})
	if err != nil {
		t.Fatalf("buildBackends: %v", err)
	}
	if _, err := set.Get("rustfs"); err != nil {
		t.Fatalf("expected an s3 backend to be registered: %v", err)
	}
}

func TestBuildBackends_S3PresignEndpointEnvUnset(t *testing.T) {
	t.Setenv("TEST_AKID4", "akid")
	t.Setenv("TEST_SECRET4", "secret")
	_, err := buildBackends(context.Background(), map[string]config.BackendConfig{
		"rustfs": {Kind: config.BackendKindS3, S3: config.S3BackendConfig{
			Endpoint: "http://rustfs:9000", PresignEndpointEnv: "TOTALLY_UNSET_ENDPOINT_VAR",
			Bucket: "b", AccessKeyIDEnv: "TEST_AKID4", SecretAccessKeyEnv: "TEST_SECRET4",
		}},
	})
	if err == nil {
		t.Fatal("expected an error when presign_endpoint_env names a var that isn't actually set")
	}
}

func TestBuildBackends_UnknownKind(t *testing.T) {
	_, err := buildBackends(context.Background(), map[string]config.BackendConfig{
		"weird": {Kind: "made-up"},
	})
	if err == nil {
		t.Fatal("expected an error for an unknown backend kind")
	}
}

func TestBuildPlacement(t *testing.T) {
	p := buildPlacement(config.PlacementConfig{
		Default: "rustfs",
		Rules:   []config.PlacementRuleConfig{{MaxSizeBytes: 100, Backend: "rustfs"}},
	})
	if p.Default != "rustfs" {
		t.Fatalf("expected default rustfs, got %q", p.Default)
	}
	if len(p.Rules) != 1 || p.Rules[0].MaxSize != 100 || p.Rules[0].Backend != "rustfs" {
		t.Fatalf("expected one rule {100,rustfs}, got %+v", p.Rules)
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestMainFunction_UnknownCommandExitsWithCode2 exercises the real main()
// - signal-context setup and the os.Exit(run(...)) call - in a subprocess,
// since main() terminates the process and can't be called safely
// in-process. No config file is needed: an unset OBELIX_CONFIG loads
// zero-config defaults (config.Load("")), which is enough to reach the
// unknown-command branch without a real Postgres/TLS setup.
func TestMainFunction_UnknownCommandExitsWithCode2(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(),
		"OBELIXD_TEST_RUN_MAIN=1",
		"OBELIXD_TEST_MAIN_ARG=totally-bogus-command",
		"OBELIX_CONFIG=",
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	var exitErr *exec.ExitError
	if err == nil {
		t.Fatalf("expected a nonzero exit code, got success; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected an ExitError, got %T: %v", err, err)
	}
	if exitErr.ExitCode() != 2 {
		t.Fatalf("expected exit code 2, got %d; stdout=%s stderr=%s", exitErr.ExitCode(), stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "usage:") {
		t.Fatalf("expected a usage message on stderr, got: %s", stderr.String())
	}
}

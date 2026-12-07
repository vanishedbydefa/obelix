package config_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/vanishedbydefa/obelix/internal/config"
)

func TestLoad_ZeroConfigDefaults(t *testing.T) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load(\"\"): %v", err)
	}
	if cfg.Addr != ":8443" {
		t.Errorf("expected default addr :8443, got %q", cfg.Addr)
	}
	if cfg.Postgres.DSN == "" {
		t.Error("expected a non-empty default postgres DSN")
	}
	if _, ok := cfg.Backends["rustfs"]; !ok {
		t.Error("expected a default rustfs backend")
	}
	if cfg.Placement.Default != "rustfs" {
		t.Errorf("expected default placement to be rustfs, got %q", cfg.Placement.Default)
	}
}

func TestLoad_MissingFile(t *testing.T) {
	_, err := config.Load(filepath.Join(t.TempDir(), "does-not-exist.yaml"))
	if err == nil {
		t.Fatal("expected an error for a missing config file")
	}
}

func TestLoad_InvalidYAML(t *testing.T) {
	path := writeFile(t, "not: valid: yaml: [")
	_, err := config.Load(path)
	if err == nil {
		t.Fatal("expected an error for invalid YAML")
	}
}

func TestLoad_ValidFileOverridesDefaults(t *testing.T) {
	yaml := `
addr: ":9443"
metrics_addr: ":9091"
tls:
  cert_file: /a/server.crt
  key_file: /a/server.key
  client_ca_file: /a/ca.crt
postgres:
  dsn: "postgres://user:pass@host/db"
backends:
  r2:
    kind: s3
    s3:
      bucket: my-bucket
placement:
  default: r2
gc:
  interval: 1m
  grace_period: 1h
  stuck_verification_threshold: 5m
  batch_size: 42
rate_limit:
  requests_per_second: 10
  burst: 20
upload:
  presign_ttl: 5m
  download_ttl: 5m
  max_direct_put_size_bytes: 1024
`
	path := writeFile(t, yaml)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Addr != ":9443" {
		t.Errorf("expected addr :9443, got %q", cfg.Addr)
	}
	if cfg.GC.BatchSize != 42 {
		t.Errorf("expected gc.batch_size 42, got %d", cfg.GC.BatchSize)
	}
	if cfg.GC.Interval.AsDuration() != time.Minute {
		t.Errorf("expected gc.interval 1m, got %v", cfg.GC.Interval.AsDuration())
	}
	if cfg.Backends["r2"].S3.Bucket != "my-bucket" {
		t.Errorf("expected s3 bucket my-bucket, got %q", cfg.Backends["r2"].S3.Bucket)
	}
}

func TestLoad_PostgresDSNEnvVarOverride(t *testing.T) {
	t.Setenv("OBELIX_POSTGRES_DSN", "postgres://from-env/db")
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Postgres.DSN != "postgres://from-env/db" {
		t.Errorf("expected DSN from env var to win, got %q", cfg.Postgres.DSN)
	}
}

// validConfig returns a minimal Config that passes Validate() - each
// subtest below mutates one aspect of it to trigger a specific failure,
// isolating exactly one branch of Validate() per case.
func validConfig() *config.Config {
	return &config.Config{
		Postgres: config.PostgresConfig{DSN: "postgres://user:pass@host/db"},
		TLS: config.TLSConfig{
			CertFile:     "server.crt",
			KeyFile:      "server.key",
			ClientCAFile: "ca.crt",
		},
		Backends: map[string]config.BackendConfig{
			"rustfs": {Kind: config.BackendKindS3, S3: config.S3BackendConfig{Bucket: "obelix"}},
		},
		Placement: config.PlacementConfig{Default: "rustfs"},
		GC: config.GCConfig{
			Interval:                   config.Duration(time.Minute),
			GracePeriod:                config.Duration(time.Hour),
			StuckVerificationThreshold: config.Duration(time.Minute),
			BatchSize:                  10,
		},
		RateLimit: config.RateLimitConfig{RequestsPerSecond: 10, Burst: 10},
		Upload: config.UploadConfig{
			PresignTTL:       config.Duration(time.Minute),
			DownloadTTL:      config.Duration(time.Minute),
			MaxDirectPutSize: 1024,
		},
	}
}

func TestValidate_ValidConfigPasses(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("expected the baseline valid config to pass, got: %v", err)
	}
}

func TestValidate_MissingPostgresDSN(t *testing.T) {
	cfg := validConfig()
	cfg.Postgres.DSN = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected an error for empty postgres.dsn")
	}
}

func TestValidate_NoBackends(t *testing.T) {
	cfg := validConfig()
	cfg.Backends = map[string]config.BackendConfig{}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected an error when no backends are configured")
	}
}

func TestValidate_PlacementDefaultNotConfigured(t *testing.T) {
	cfg := validConfig()
	cfg.Placement.Default = "does-not-exist"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected an error when placement.default references an unconfigured backend")
	}
}

func TestValidate_PlacementRuleUnknownBackend(t *testing.T) {
	cfg := validConfig()
	cfg.Placement.Rules = []config.PlacementRuleConfig{{MaxSizeBytes: 100, Backend: "does-not-exist"}}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected an error when a placement rule references an unconfigured backend")
	}
}

func TestValidate_S3BackendMissingBucket(t *testing.T) {
	cfg := validConfig()
	cfg.Backends["r2"] = config.BackendConfig{Kind: config.BackendKindS3}
	cfg.Placement.Default = "r2"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected an error when an s3 backend has no bucket")
	}
}

func TestValidate_UnknownBackendKind(t *testing.T) {
	cfg := validConfig()
	cfg.Backends["weird"] = config.BackendConfig{Kind: "made-up"}
	cfg.Placement.Default = "weird"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected an error for an unknown backend kind")
	}
}

func TestValidate_MissingTLSFiles(t *testing.T) {
	for name, mutate := range map[string]func(*config.Config){
		"cert_file":      func(c *config.Config) { c.TLS.CertFile = "" },
		"key_file":       func(c *config.Config) { c.TLS.KeyFile = "" },
		"client_ca_file": func(c *config.Config) { c.TLS.ClientCAFile = "" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			mutate(cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected an error when tls.%s is blank - mTLS must not be optional", name)
			}
		})
	}
}

// TestValidate_NonPositiveDurationsAndRates covers the crash this guards
// against: time.NewTicker(interval) in internal/gc and internal/verify
// panics for interval <= 0, so a config typo like "interval: 0s" must be
// rejected here at load time instead of surfacing as a runtime panic.
func TestValidate_NonPositiveDurationsAndRates(t *testing.T) {
	for name, mutate := range map[string]func(*config.Config){
		"gc.interval":                     func(c *config.Config) { c.GC.Interval = 0 },
		"gc.grace_period":                 func(c *config.Config) { c.GC.GracePeriod = 0 },
		"gc.stuck_verification_threshold": func(c *config.Config) { c.GC.StuckVerificationThreshold = 0 },
		"rate_limit.requests_per_second":  func(c *config.Config) { c.RateLimit.RequestsPerSecond = 0 },
		"rate_limit.burst":                func(c *config.Config) { c.RateLimit.Burst = 0 },
		"upload.presign_ttl":              func(c *config.Config) { c.Upload.PresignTTL = 0 },
		"upload.download_ttl":             func(c *config.Config) { c.Upload.DownloadTTL = 0 },
		"gc.batch_size":                   func(c *config.Config) { c.GC.BatchSize = 0 },
		"upload.max_direct_put_size":      func(c *config.Config) { c.Upload.MaxDirectPutSize = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			mutate(cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected an error when %s is non-positive", name)
			}
		})
	}
}

func TestS3BackendConfig_ResolveCredentials(t *testing.T) {
	yaml := `
backends:
  r2:
    kind: s3
    s3:
      bucket: my-bucket
      access_key_id_env: TEST_OBELIX_AKID
      secret_access_key_env: TEST_OBELIX_SECRET
placement:
  default: r2
`
	path := writeFile(t, yaml)

	t.Run("missing env vars", func(t *testing.T) {
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if _, _, err := cfg.Backends["r2"].S3.ResolveCredentials(); err == nil {
			t.Fatal("expected an error when the credential env vars are unset")
		}
	})

	t.Run("env vars present", func(t *testing.T) {
		t.Setenv("TEST_OBELIX_AKID", "the-key-id")
		t.Setenv("TEST_OBELIX_SECRET", "the-secret")
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		akid, secret, err := cfg.Backends["r2"].S3.ResolveCredentials()
		if err != nil {
			t.Fatalf("ResolveCredentials: %v", err)
		}
		if akid != "the-key-id" || secret != "the-secret" {
			t.Fatalf("expected the-key-id/the-secret, got %s/%s", akid, secret)
		}
	})
}

func TestS3BackendConfig_ResolvePresignEndpoint_DefaultsToEndpoint(t *testing.T) {
	b := config.S3BackendConfig{Endpoint: "http://rustfs:9000"}
	endpoint, err := b.ResolvePresignEndpoint()
	if err != nil {
		t.Fatalf("ResolvePresignEndpoint: %v", err)
	}
	if endpoint != "http://rustfs:9000" {
		t.Fatalf("expected Endpoint as the default, got %q", endpoint)
	}
}

func TestS3BackendConfig_ResolvePresignEndpoint_OverriddenFromEnv(t *testing.T) {
	t.Setenv("TEST_OBELIX_PRESIGN_ENDPOINT", "https://rustfs.example.com:9000")
	b := config.S3BackendConfig{Endpoint: "http://rustfs:9000", PresignEndpointEnv: "TEST_OBELIX_PRESIGN_ENDPOINT"}
	endpoint, err := b.ResolvePresignEndpoint()
	if err != nil {
		t.Fatalf("ResolvePresignEndpoint: %v", err)
	}
	if endpoint != "https://rustfs.example.com:9000" {
		t.Fatalf("expected the env var's value to win, got %q", endpoint)
	}
}

func TestS3BackendConfig_ResolvePresignEndpoint_EnvVarNamedButUnset(t *testing.T) {
	b := config.S3BackendConfig{Endpoint: "http://rustfs:9000", PresignEndpointEnv: "TOTALLY_UNSET_ENDPOINT_VAR"}
	if _, err := b.ResolvePresignEndpoint(); err == nil {
		t.Fatal("expected an error when PresignEndpointEnv names a var that isn't actually set")
	}
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write test config: %v", err)
	}
	return path
}

func TestValidate_UploadTempDir(t *testing.T) {
	t.Run("existing directory passes", func(t *testing.T) {
		cfg := validConfig()
		cfg.Upload.TempDir = t.TempDir()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected an existing directory to pass, got: %v", err)
		}
	})
	t.Run("missing directory fails", func(t *testing.T) {
		cfg := validConfig()
		cfg.Upload.TempDir = filepath.Join(t.TempDir(), "missing")
		if err := cfg.Validate(); err == nil {
			t.Fatal("expected an error for a missing upload.temp_dir")
		}
	})
	t.Run("file instead of directory fails", func(t *testing.T) {
		cfg := validConfig()
		cfg.Upload.TempDir = writeFile(t, "not a dir")
		if err := cfg.Validate(); err == nil {
			t.Fatal("expected an error when upload.temp_dir is a file")
		}
	})
}

func TestValidate_S3MultipartTuning(t *testing.T) {
	backendName := func(c *config.Config) string {
		for name := range c.Backends {
			return name
		}
		return ""
	}
	t.Run("part size below S3 minimum fails", func(t *testing.T) {
		cfg := validConfig()
		b := cfg.Backends[backendName(cfg)]
		b.S3.PartSizeBytes = config.MinMultipartPartSize - 1
		cfg.Backends[backendName(cfg)] = b
		if err := cfg.Validate(); err == nil {
			t.Fatal("expected an error for a part size below 5MiB")
		}
	})
	t.Run("negative concurrency fails", func(t *testing.T) {
		cfg := validConfig()
		b := cfg.Backends[backendName(cfg)]
		b.S3.UploadConcurrency = -1
		cfg.Backends[backendName(cfg)] = b
		if err := cfg.Validate(); err == nil {
			t.Fatal("expected an error for negative upload_concurrency")
		}
	})
	t.Run("sane values pass", func(t *testing.T) {
		cfg := validConfig()
		b := cfg.Backends[backendName(cfg)]
		b.S3.PartSizeBytes = 64 * 1024 * 1024
		b.S3.UploadConcurrency = 2
		cfg.Backends[backendName(cfg)] = b
		if err := cfg.Validate(); err != nil {
			t.Fatalf("expected 64MiB/2 to pass, got: %v", err)
		}
	})
}

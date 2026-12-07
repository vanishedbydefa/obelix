// Package config loads Obelix's runtime configuration. Everything specific
// to a given deployment - backends and their credentials, placement rules,
// DB connection, GC schedule, quotas - lives here as data, never as code, so
// a new setup docks on by writing a new config file, not by patching the
// handler.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type BackendKind string

const (
	BackendKindS3 BackendKind = "s3"
)

type S3BackendConfig struct {
	// Endpoint is always what obelixd itself uses to talk to the backend
	// (Put/Get/Stat/Delete/Copy) - e.g. the internal "http://rustfs:9000"
	// Docker hostname for self-hosted RustFS. Never overridden from the
	// environment; see PresignEndpointEnv for the separate caller-facing case.
	Endpoint     string `yaml:"endpoint"`
	Region       string `yaml:"region"`
	Bucket       string `yaml:"bucket"`
	UsePathStyle bool   `yaml:"use_path_style"`
	// PresignEndpointEnv, if set, names an env var holding the base URL for
	// presigned URLs handed to *callers* (PresignGet/PresignPut), instead of
	// Endpoint - callers may need a different, externally reachable address
	// than the one obelixd itself uses. Unset means presigned URLs use
	// Endpoint too, the common case for R2 and same-network-only RustFS.
	PresignEndpointEnv string `yaml:"presign_endpoint_env,omitempty"`
	// Credentials are never read from the YAML itself - these name the
	// environment variables that hold them.
	AccessKeyIDEnv     string `yaml:"access_key_id_env"`
	SecretAccessKeyEnv string `yaml:"secret_access_key_env"`
	// PartSizeBytes is the multipart chunk size obelixd uses when it pushes
	// a streaming PUT's bytes to this backend itself (0 = the backend
	// package's 128MiB default; S3 requires at least 5MiB).
	// UploadConcurrency caps how many of those parts are in flight at once
	// (0 = the AWS SDK's default of 5). Both exist for modest hosts - a
	// Raspberry Pi running RustFS on the same box has to buffer every
	// in-flight part on the receiving side, and 5 x 128MiB is a lot to ask
	// of it; smaller parts also fail and retry at a finer grain.
	PartSizeBytes     int64 `yaml:"part_size_bytes,omitempty"`
	UploadConcurrency int   `yaml:"upload_concurrency,omitempty"`
}

// MinMultipartPartSize is S3's lower bound for a non-final multipart part.
const MinMultipartPartSize = 5 * 1024 * 1024

type BackendConfig struct {
	Kind BackendKind     `yaml:"kind"`
	S3   S3BackendConfig `yaml:"s3,omitempty"`
}

type PlacementRuleConfig struct {
	MaxSizeBytes int64  `yaml:"max_size_bytes"` // 0 = no limit
	Backend      string `yaml:"backend"`
}

type PlacementConfig struct {
	Rules   []PlacementRuleConfig `yaml:"rules"`
	Default string                `yaml:"default"`
}

type TLSConfig struct {
	CertFile     string `yaml:"cert_file"`
	KeyFile      string `yaml:"key_file"`
	ClientCAFile string `yaml:"client_ca_file"`
}

type PostgresConfig struct {
	DSN string `yaml:"dsn"`
}

type GCConfig struct {
	Interval                   Duration `yaml:"interval"`
	GracePeriod                Duration `yaml:"grace_period"`
	StuckVerificationThreshold Duration `yaml:"stuck_verification_threshold"`
	BatchSize                  int      `yaml:"batch_size"`
}

type QuotaConfig struct {
	MaxBytes int64 `yaml:"max_bytes"` // 0 = unlimited
	MaxBlobs int64 `yaml:"max_blobs"` // 0 = unlimited
	// MaxObjectBytes caps the size of any single upload from this namespace
	// (0 = unlimited) - independent of MaxBytes, which caps total usage
	// across all of the namespace's objects.
	MaxObjectBytes int64 `yaml:"max_object_bytes"`
}

type RateLimitConfig struct {
	RequestsPerSecond float64 `yaml:"requests_per_second"`
	Burst             int     `yaml:"burst"`
}

type UploadConfig struct {
	PresignTTL       Duration `yaml:"presign_ttl"`
	DownloadTTL      Duration `yaml:"download_ttl"`
	MaxDirectPutSize int64    `yaml:"max_direct_put_size_bytes"` // presign upload cap; see design.md §9
	// TempDir is where the streaming PUT handler spools an upload's bytes
	// while hashing them, before pushing them to the backend - it needs as
	// much free space as the largest upload. Empty means the OS default
	// ($TMPDIR, else /tmp), which inside a container is the writable
	// overlay layer on Docker's data-root: on a small host that's the boot
	// disk, so a multi-GB upload would hit the SD card before it ever
	// reaches the real storage disk. Point it at a volume on the same disk
	// the backend lives on instead (deploy/docker-compose.yml's obelix-tmp
	// volume). Must already exist and be writable by obelixd at startup.
	TempDir string `yaml:"temp_dir,omitempty"`
}

type Config struct {
	Addr        string                   `yaml:"addr"`
	MetricsAddr string                   `yaml:"metrics_addr"`
	TLS         TLSConfig                `yaml:"tls"`
	Postgres    PostgresConfig           `yaml:"postgres"`
	Backends    map[string]BackendConfig `yaml:"backends"`
	Placement   PlacementConfig          `yaml:"placement"`
	GC          GCConfig                 `yaml:"gc"`
	Quotas      map[string]QuotaConfig   `yaml:"quotas"` // keyed by namespace; absent = unlimited
	RateLimit   RateLimitConfig          `yaml:"rate_limit"`
	Upload      UploadConfig             `yaml:"upload"`
}

func defaults() *Config {
	return &Config{
		Addr:        ":8443",
		MetricsAddr: ":9090",
		TLS: TLSConfig{
			CertFile:     "certs/server.crt",
			KeyFile:      "certs/server.key",
			ClientCAFile: "certs/ca.crt",
		},
		Postgres: PostgresConfig{
			DSN: "postgres://obelix:obelix@localhost:5432/obelix?sslmode=disable",
		},
		// Mirrors deploy/config.rustfs.yaml: obelixd has no storage of its own
		// to fall back to, so the zero-config default assumes the same
		// self-hosted RustFS every docker-compose deployment starts by
		// default - see deploy/docker-compose.yml's "rustfs" service.
		Backends: map[string]BackendConfig{
			"rustfs": {
				Kind: BackendKindS3,
				S3: S3BackendConfig{
					Endpoint:           "http://rustfs:9000",
					Region:             "us-east-1",
					Bucket:             "obelix",
					UsePathStyle:       true,
					AccessKeyIDEnv:     "RUSTFS_ACCESS_KEY_ID",
					SecretAccessKeyEnv: "RUSTFS_SECRET_ACCESS_KEY",
				},
			},
		},
		Placement: PlacementConfig{Default: "rustfs"},
		GC: GCConfig{
			Interval:                   Duration(5 * time.Minute),
			GracePeriod:                Duration(24 * time.Hour),
			StuckVerificationThreshold: Duration(15 * time.Minute),
			BatchSize:                  100,
		},
		RateLimit: RateLimitConfig{RequestsPerSecond: 50, Burst: 100},
		Upload: UploadConfig{
			PresignTTL:       Duration(15 * time.Minute),
			DownloadTTL:      Duration(15 * time.Minute),
			MaxDirectPutSize: 5 * 1024 * 1024 * 1024, // ~5 GiB single-PUT limit, see design.md §9
		},
	}
}

// postgresDSNEnvVar, if set, overrides postgres.dsn from the config file.
// The DSN normally embeds a password, so - unlike the rest of this file,
// which is fine to live in a plain ConfigMap - it must never be written to
// the YAML in a real deployment. The YAML value still works for local dev
// (see defaults()), where there's no secret of consequence.
const postgresDSNEnvVar = "OBELIX_POSTGRES_DSN"

// Load reads config from path if non-empty, layering it over the built-in
// zero-config defaults (self-hosted RustFS, permissive GC, dev-certs.sh's
// default cert paths). mTLS is always required - there is no toggle to
// disable it, even in the zero-config default, since auth is meant to be
// non-negotiable.
func Load(path string) (*Config, error) {
	cfg := defaults()
	if path != "" {
		// yaml.Unmarshal merges into an already-populated map rather than
		// replacing it, so the default backend would otherwise survive
		// alongside the file's own and fail at build time for lack of its
		// own credentials. Clear first so a file's backends/placement
		// always fully replace the zero-config default.
		cfg.Backends = nil
		cfg.Placement = PlacementConfig{}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config file: %w", err)
		}
		if err := yaml.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parse config file: %w", err)
		}
	}
	if dsn := os.Getenv(postgresDSNEnvVar); dsn != "" {
		cfg.Postgres.DSN = dsn
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Postgres.DSN == "" {
		return fmt.Errorf("config: postgres.dsn is required")
	}
	if len(c.Backends) == 0 {
		return fmt.Errorf("config: at least one backend must be configured")
	}
	if _, ok := c.Backends[c.Placement.Default]; !ok {
		return fmt.Errorf("config: placement.default %q is not a configured backend", c.Placement.Default)
	}
	for _, r := range c.Placement.Rules {
		if _, ok := c.Backends[r.Backend]; !ok {
			return fmt.Errorf("config: placement rule references unconfigured backend %q", r.Backend)
		}
	}
	for name, b := range c.Backends {
		switch b.Kind {
		case BackendKindS3:
			if b.S3.Bucket == "" {
				return fmt.Errorf("config: backend %q: s3.bucket is required", name)
			}
			if b.S3.PartSizeBytes != 0 && b.S3.PartSizeBytes < MinMultipartPartSize {
				return fmt.Errorf("config: backend %q: s3.part_size_bytes must be at least %d (S3's minimum multipart part size)", name, MinMultipartPartSize)
			}
			if b.S3.UploadConcurrency < 0 {
				return fmt.Errorf("config: backend %q: s3.upload_concurrency must not be negative", name)
			}
		default:
			return fmt.Errorf("config: backend %q: unknown kind %q", name, b.Kind)
		}
	}
	if c.TLS.CertFile == "" || c.TLS.KeyFile == "" || c.TLS.ClientCAFile == "" {
		return fmt.Errorf("config: tls cert_file, key_file and client_ca_file are all required (mTLS is not optional)")
	}
	if c.GC.Interval <= 0 {
		return fmt.Errorf("config: gc.interval must be positive")
	}
	if c.GC.GracePeriod <= 0 {
		return fmt.Errorf("config: gc.grace_period must be positive")
	}
	if c.GC.StuckVerificationThreshold <= 0 {
		return fmt.Errorf("config: gc.stuck_verification_threshold must be positive")
	}
	if c.GC.BatchSize <= 0 {
		// 0 would make every GC/verify sweep select nothing, silently.
		return fmt.Errorf("config: gc.batch_size must be positive")
	}
	if c.RateLimit.RequestsPerSecond <= 0 {
		return fmt.Errorf("config: rate_limit.requests_per_second must be positive")
	}
	if c.RateLimit.Burst <= 0 {
		return fmt.Errorf("config: rate_limit.burst must be positive")
	}
	if c.Upload.PresignTTL <= 0 {
		return fmt.Errorf("config: upload.presign_ttl must be positive")
	}
	if c.Upload.DownloadTTL <= 0 {
		return fmt.Errorf("config: upload.download_ttl must be positive")
	}
	if c.Upload.MaxDirectPutSize <= 0 {
		return fmt.Errorf("config: upload.max_direct_put_size_bytes must be positive")
	}
	if c.Upload.TempDir != "" {
		info, err := os.Stat(c.Upload.TempDir)
		if err != nil {
			return fmt.Errorf("config: upload.temp_dir %q: %w", c.Upload.TempDir, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("config: upload.temp_dir %q is not a directory", c.Upload.TempDir)
		}
	}
	return nil
}

// ResolveCredentials reads the actual secret values out of the
// environment at startup - they never live in the YAML file itself.
func (b S3BackendConfig) ResolveCredentials() (accessKeyID, secretAccessKey string, err error) {
	accessKeyID = os.Getenv(b.AccessKeyIDEnv)
	secretAccessKey = os.Getenv(b.SecretAccessKeyEnv)
	if accessKeyID == "" || secretAccessKey == "" {
		return "", "", fmt.Errorf("config: s3 credentials not found in env vars %q/%q", b.AccessKeyIDEnv, b.SecretAccessKeyEnv)
	}
	return accessKeyID, secretAccessKey, nil
}

// ResolvePresignEndpoint returns the base URL to use for presigned URLs:
// Endpoint by default, or - if PresignEndpointEnv is set - the value of
// that environment variable instead (see PresignEndpointEnv's doc comment).
func (b S3BackendConfig) ResolvePresignEndpoint() (string, error) {
	if b.PresignEndpointEnv == "" {
		return b.Endpoint, nil
	}
	v := os.Getenv(b.PresignEndpointEnv)
	if v == "" {
		return "", fmt.Errorf("config: s3 presign endpoint override env var %q is set in config but empty/unset in the environment", b.PresignEndpointEnv)
	}
	return v, nil
}

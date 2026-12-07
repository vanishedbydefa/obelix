// Command obelixd is the Obelix storage handler: a stateless HTTP service
// (see design.md) that can run as many identical, horizontally scaled
// instances behind a load balancer - every instance also runs the GC and
// presigned-upload verifier as background goroutines, coordinated across
// the fleet via Postgres advisory locks.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/vanishedbydefa/obelix/internal/api"
	"github.com/vanishedbydefa/obelix/internal/auth"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
	"github.com/vanishedbydefa/obelix/internal/gc"
	"github.com/vanishedbydefa/obelix/internal/registry"
	"github.com/vanishedbydefa/obelix/internal/verify"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run holds everything main() would otherwise do directly, minus the
// process-level concerns (signal handling, os.Exit) that can't be
// unit-tested without actually exiting the test binary. Every other branch
// - config loading, command dispatch, migrate, serve - is exercised by
// cmd/obelixd's tests via this function.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logger := slog.New(slog.NewJSONHandler(stdout, nil))

	cmd := "serve"
	if len(args) > 0 {
		cmd = args[0]
	}

	cfg, err := config.Load(os.Getenv("OBELIX_CONFIG"))
	if err != nil {
		logger.Error("load config failed", "error", err)
		return 1
	}

	switch cmd {
	case "migrate":
		if err := registry.Migrate(cfg.Postgres.DSN); err != nil {
			logger.Error("migration failed", "error", err)
			return 1
		}
		logger.Info("migrations applied")
		return 0
	case "serve":
		if err := serve(ctx, cfg, logger); err != nil {
			logger.Error("server exited with error", "error", err)
			return 1
		}
		return 0
	default:
		fmt.Fprintf(stderr, "usage: obelixd [serve|migrate]\n")
		return 2
	}
}

func serve(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	reg, err := registry.New(ctx, cfg.Postgres.DSN)
	if err != nil {
		return fmt.Errorf("connect to registry: %w", err)
	}
	defer reg.Close()

	backends, err := buildBackends(ctx, cfg.Backends)
	if err != nil {
		return fmt.Errorf("build backends: %w", err)
	}
	// Fail at startup, not on the first multi-GB upload, if the spool
	// directory (a bind-mounted volume in deploy/docker-compose.yml) isn't
	// writable by this process - config.Validate only checks it exists.
	if err := api.ProbeTempDir(cfg.Upload.TempDir); err != nil {
		return err
	}

	placement := buildPlacement(cfg.Placement)

	server := api.NewServer(reg, backends, placement, cfg.Upload, cfg.Quotas, cfg.RateLimit, logger)

	tlsConfig, err := auth.LoadServerTLSConfig(cfg.TLS.CertFile, cfg.TLS.KeyFile, cfg.TLS.ClientCAFile)
	if err != nil {
		return fmt.Errorf("load TLS config: %w", err)
	}

	// No ReadTimeout/WriteTimeout on the API listener: a streaming PUT or
	// streamed GET of a multi-GB object legitimately takes as long as it
	// takes. IdleTimeout still reclaims keep-alive connections nobody uses.
	apiSrv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           server.Router(),
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           server.MetricsRouter(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	gcRunner := gc.NewRunner(reg, backends,
		cfg.GC.Interval.AsDuration(), cfg.GC.GracePeriod.AsDuration(), cfg.GC.StuckVerificationThreshold.AsDuration(),
		cfg.GC.BatchSize, logger)
	verifyRunner := verify.NewRunner(reg, backends,
		cfg.GC.Interval.AsDuration(), cfg.GC.StuckVerificationThreshold.AsDuration(),
		cfg.GC.BatchSize, logger)

	// Own context, cancelled on any exit path (not just a signal), and
	// waited for before the deferred reg.Close() - otherwise a sweep still
	// running at shutdown uses a closed pool.
	bgCtx, stopBackground := context.WithCancel(ctx)
	var background sync.WaitGroup
	background.Go(func() { gcRunner.Run(bgCtx) })
	background.Go(func() { verifyRunner.Run(bgCtx) })
	defer background.Wait()
	defer stopBackground()

	errCh := make(chan error, 2)
	go func() {
		logger.Info("api listening", "addr", cfg.Addr)
		if err := apiSrv.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("api server: %w", err)
		}
	}()
	go func() {
		logger.Info("metrics/health listening", "addr", cfg.MetricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("metrics server: %w", err)
		}
	}()

	var listenerErr error
	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case listenerErr = <-errCh:
		logger.Error("listener failed, shutting down", "error", listenerErr)
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	_ = apiSrv.Shutdown(shutdownCtx)
	_ = metricsSrv.Shutdown(shutdownCtx)
	// Non-nil on a listener failure, so the process exits non-zero instead
	// of reporting a crash as a clean stop.
	return listenerErr
}

func buildBackends(ctx context.Context, cfgs map[string]config.BackendConfig) (backend.Set, error) {
	set := make(backend.Set, len(cfgs))
	for name, bc := range cfgs {
		switch bc.Kind {
		case config.BackendKindS3:
			accessKeyID, secretAccessKey, err := bc.S3.ResolveCredentials()
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", name, err)
			}
			presignEndpoint, err := bc.S3.ResolvePresignEndpoint()
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", name, err)
			}
			b, err := backend.NewS3Backend(ctx, backend.S3Config{
				Endpoint:        bc.S3.Endpoint,
				PresignEndpoint: presignEndpoint,
				Region:          bc.S3.Region,
				Bucket:          bc.S3.Bucket,
				AccessKeyID:     accessKeyID,
				SecretAccessKey: secretAccessKey,
				UsePathStyle:    bc.S3.UsePathStyle,
				PartSize:        bc.S3.PartSizeBytes,
				Concurrency:     bc.S3.UploadConcurrency,
			})
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", name, err)
			}
			set[name] = b
		default:
			return nil, fmt.Errorf("backend %q: unknown kind %q", name, bc.Kind)
		}
	}
	return set, nil
}

func buildPlacement(cfg config.PlacementConfig) backend.PlacementConfig {
	rules := make([]backend.PlacementRule, len(cfg.Rules))
	for i, r := range cfg.Rules {
		rules[i] = backend.PlacementRule{MaxSize: r.MaxSizeBytes, Backend: r.Backend}
	}
	return backend.PlacementConfig{Rules: rules, Default: cfg.Default}
}

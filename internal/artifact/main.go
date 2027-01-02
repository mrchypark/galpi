package artifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza"
)

const artifactShutdownTimeout = 10 * time.Second

// Main starts the standalone Artifact service. It accepts only ARTIFACT_* configuration.
func Main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Print(err)
		os.Exit(1)
	}
}

// Run opens the durable Rhiza and object backends before it starts HTTP serving.
func Run(ctx context.Context) error {
	managed, err := resolveManagedRhizaMode()
	if err != nil {
		return err
	}
	if managed {
		return runManaged(ctx)
	}
	cfg, prefix, err := revisionRuntimeConfig()
	if err != nil {
		return err
	}
	return RunWithConfig(ctx, cfg, prefix)
}

// RunWithConfig starts the service with explicit durable storage settings.
func RunWithConfig(ctx context.Context, cfg rhiza.Config, objectPrefix string) error {
	started := time.Now()
	if cfg.ObjStoreDurability == "" {
		cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityAsync
	}
	if !cfg.Local {
		return errors.New("standalone artifact runtime requires local mode")
	}
	if err := validateArtifactRuntimeConfig(cfg, objectPrefix); err != nil {
		return err
	}
	store, err := openRhizaConfiguredWithoutMigrations(ctx, cfg)
	if err != nil {
		return err
	}
	defer store.Close()
	return runArtifactService(ctx, started, store, cfg, objectPrefix)
}

// runManaged opens the operator-managed in-process Rhiza runtime. The operator
// supplies metadata storage, membership and identity; artifact bodies and
// control records reuse that object store under ARTIFACT_OBJECT_PREFIX.
func runManaged(ctx context.Context) error {
	started := time.Now()
	store, profile, err := openManagedRhizaStore(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	cfg := managedContentConfig(profile)
	if cfg.ObjStoreDurability == "" {
		cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	}
	objectPrefix := strings.Trim(os.Getenv("ARTIFACT_OBJECT_PREFIX"), "/")
	if !cfg.Local {
		return errors.New("standalone artifact runtime requires local mode")
	}
	if err := validateArtifactRuntimeConfig(cfg, objectPrefix); err != nil {
		return err
	}
	return runArtifactService(ctx, started, store, cfg, objectPrefix)
}

func runArtifactService(ctx context.Context, started time.Time, store *rhizaStore, cfg rhiza.Config, objectPrefix string) error {
	var index *revisionStore
	var releases *artifactReleaseStore
	var closer io.Closer
	var collector *generationScheduler
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), artifactShutdownTimeout)
		if collector != nil {
			if err := collector.Stop(shutdownCtx); err != nil {
				log.Printf("stop automatic collection: %v", err)
			}
		}
		cancel()
		if closer != nil {
			_ = closer.Close()
		}
	}()
	if err := store.migrate(ctx); err != nil {
		return err
	}
	index, closer, err := newSharedRevisionStore(ctx, store, cfg, objectPrefix)
	if err != nil {
		return err
	}
	blobHandler, err := newBlobHTTPHandler(index.objects)
	if err != nil {
		return err
	}
	defer blobHandler.Close()
	if dc, ok := blobHandler.(interface{ diskCache() *blobCache }); ok {
		index.diskCache = dc.diskCache()
	}
	var verifyBlob func(context.Context, string, string) (int64, error)
	if statter, ok := blobHandler.(interface {
		statBlob(context.Context, string, string) (int64, error)
	}); ok {
		verifyBlob = statter.statBlob
	}
	handler, releases, err := artifactServiceHandlerWithBlobs(ctx, index, store, blobHandler, verifyBlob)
	if err != nil {
		return err
	}
	api := http.NewServeMux()
	api.Handle("/api/v1/blobs/", blobHandler)
	api.Handle("/api/v1/maintenance/peers/", peerRecoveryHTTPHandler(index))
	api.Handle("/", handler)
	peerCtx, peerCancel := context.WithCancel(ctx)
	defer peerCancel()
	handler, err = wrapWithPeerCache(peerCtx, strings.TrimSpace(os.Getenv("ARTIFACT_LISTEN")), api)
	if err != nil {
		return err
	}
	// Managed Pods become voters asynchronously. Their readiness probe reports
	// the real state; direct modes keep the fail-fast startup check.
	if !store.managed {
		if err := artifactReady(ctx, store, index, releases); err != nil {
			return err
		}
	}
	gcInterval, configured := os.LookupEnv("ARTIFACT_GC_INTERVAL")
	if !configured {
		gcInterval = "1h"
	}
	gcConfig, gcEnabled, err := maintenanceGCConfig(gcInterval, os.Getenv("ARTIFACT_GC_LIMIT"))
	if err != nil {
		return err
	}
	if gcEnabled {
		collector, err = startGenerationScheduler(ctx, index, gcConfig)
		if err != nil {
			return err
		}
	}
	listen := strings.TrimSpace(os.Getenv("ARTIFACT_LISTEN"))
	if listen == "" {
		return errors.New("ARTIFACT_LISTEN is required")
	}
	server := &http.Server{Addr: listen, Handler: artifactRuntimeHandlerWithMetrics(handler, store, index, releases, time.Since(started)), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServe() }()
	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), artifactShutdownTimeout)
		err := server.Shutdown(shutdownCtx)
		cancel()
		if err != nil {
			_ = server.Close()
		}
		serveErr := <-serveErr
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		return errors.Join(err, serveErr)
	}
}

func validateArtifactRuntimeConfig(cfg rhiza.Config, objectPrefix string) error {
	if err := validateArtifactBlobCacheConfig(); err != nil {
		return err
	}
	if err := validatePeerCacheConfig(strings.TrimSpace(os.Getenv("ARTIFACT_LISTEN"))); err != nil {
		return err
	}
	if _, err := revisionUploadRuntimeLimitsFromEnv(); err != nil {
		return err
	}
	if _, err := artifactRevisionBodyLimit(); err != nil {
		return err
	}
	if _, err := artifactBlobBodyLimit(); err != nil {
		return err
	}
	if _, err := blobTransferConfigFromEnv(); err != nil {
		return err
	}
	if cfg.ObjStoreDurability != rhiza.ObjectStoreDurabilityBeforeAck && cfg.ObjStoreDurability != rhiza.ObjectStoreDurabilityAsync {
		return errors.New("artifact runtime requires async or before-ack Rhiza archive durability")
	}
	if strings.TrimSpace(cfg.ObjStoreProvider) == "" || strings.TrimSpace(cfg.ObjStoreBucket) == "" || strings.Trim(cfg.ObjStorePrefix, "/") == "" {
		return errors.New("artifact runtime requires an isolated Rhiza object archive")
	}
	prefix := strings.Trim(objectPrefix, "/")
	if prefix == "" {
		return errors.New("ARTIFACT_OBJECT_PREFIX is required")
	}
	if _, err := revisionObjectKey(prefix, strings.Repeat("0", 64)); err != nil {
		return err
	}
	if rhizaObjectPrefixesOverlap(prefix, cfg.ObjStorePrefix) {
		return errors.New("ARTIFACT_OBJECT_PREFIX must not overlap the Rhiza archive prefix")
	}
	return nil
}

func artifactRuntimeHandler(next http.Handler, store *rhizaStore, index *revisionStore, releases *artifactReleaseStore) http.Handler {
	return artifactRuntimeHandlerWithMetrics(next, store, index, releases, 0)
}

func artifactRuntimeHandlerWithMetrics(next http.Handler, store *rhizaStore, index *revisionStore, releases *artifactReleaseStore, startup time.Duration) http.Handler {
	mux := http.NewServeMux()
	metrics := &artifactMetrics{startup: startup, store: store}
	mux.Handle("/metrics", metrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if store == nil || store.db == nil || store.db.Ready(r.Context()) != nil {
			http.Error(w, "Rhiza is not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if err := artifactReady(r.Context(), store, index, releases); err != nil {
			http.Error(w, "artifact runtime is not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/", metrics.track(next))
	// The handoff middleware must see readiness checks while Blue drains.
	return store.guardProbeHandler(mux)
}

func artifactReady(ctx context.Context, store *rhizaStore, index *revisionStore, releases *artifactReleaseStore) error {
	if store == nil || store.db == nil {
		return errors.New("Rhiza is not ready")
	}
	if err := store.db.Ready(ctx); err != nil {
		return fmt.Errorf("Rhiza is not ready: %w", err)
	}
	// Managed Host.Ready checks voter admission and catch-up. Avoid issuing
	// an extra linearizable SQL read from every kubelet probe. The operator
	// checks quorum via GuardProbe and data requests keep their consistency.
	if !store.local && !store.managed {
		if err := store.CheckQuorum(ctx); err != nil {
			return fmt.Errorf("Rhiza quorum unavailable: %w", err)
		}
	}
	if index == nil {
		return errors.New("revision index is not open")
	}
	if err := index.Ready(ctx); err != nil {
		return err
	}
	if releases == nil {
		return errors.New("artifact release index is not open")
	}
	return releases.ensureReadyForRead(ctx)
}

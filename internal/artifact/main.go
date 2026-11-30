package artifact

import (
	"context"
	"errors"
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
	cfg, prefix, err := revisionRuntimeConfig()
	if err != nil {
		return err
	}
	return RunWithConfig(ctx, cfg, prefix)
}

// RunWithConfig starts the service with explicit durable storage settings.
func RunWithConfig(ctx context.Context, cfg rhiza.Config, objectPrefix string) error {
	if err := validateArtifactRuntimeConfig(cfg, objectPrefix); err != nil {
		return err
	}
	store, err := openRhizaConfigured(ctx, cfg)
	if err != nil {
		return err
	}
	defer store.Close()
	index, closer, err := newSharedRevisionStore(ctx, store, cfg, objectPrefix)
	if err != nil {
		return err
	}
	if closer != nil {
		defer closer.Close()
	}
	handler, releases, err := artifactServiceHandler(ctx, index, store)
	if err != nil {
		return err
	}
	if err := artifactReady(ctx, store, index, releases); err != nil {
		return err
	}
	listen := strings.TrimSpace(os.Getenv("ARTIFACT_LISTEN"))
	if listen == "" {
		return errors.New("ARTIFACT_LISTEN is required")
	}
	server := &http.Server{Addr: listen, Handler: artifactRuntimeHandler(handler, store, index, releases)}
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
	if !cfg.Local {
		return errors.New("artifact runtime requires one local Rhiza node")
	}
	if cfg.ObjStoreDurability != rhiza.ObjectStoreDurabilityBeforeAck {
		return errors.New("artifact runtime requires before-ack Rhiza archive durability")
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
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if store == nil || store.db == nil || !store.db.Ready() {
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
	mux.Handle("/", next)
	return mux
}

func artifactReady(ctx context.Context, store *rhizaStore, index *revisionStore, releases *artifactReleaseStore) error {
	if store == nil || store.db == nil || !store.db.Ready() {
		return errors.New("Rhiza is not ready")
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
	releases.mu.Lock()
	defer releases.mu.Unlock()
	return releases.ready(ctx)
}

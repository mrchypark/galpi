package artifact

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestRevisionRuntimeConfigUsesExactContentPrefix(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "archive.json")
	if err := os.WriteFile(configPath, []byte(`{"ObjStoreProvider":"s3","ObjStoreBucket":"artifact","ObjStorePrefix":"rhiza-archive"}`), 0o600); err != nil {
		t.Fatalf("write archive config: %v", err)
	}
	t.Setenv("ARTIFACT_RHIZA_DIR", t.TempDir())
	t.Setenv(rhizaObjectConfigEnv, configPath)
	t.Setenv("ARTIFACT_OBJECT_PREFIX", "artifact-content")
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "")
	config, prefix, err := revisionRuntimeConfig()
	if err != nil {
		t.Fatalf("runtime config: %v", err)
	}
	if prefix != "artifact-content" {
		t.Fatalf("content prefix = %q, want exact ARTIFACT_OBJECT_PREFIX", prefix)
	}
	if config.ObjStorePrefix != "rhiza-archive" {
		t.Fatalf("archive prefix = %q", config.ObjStorePrefix)
	}
	if config.ObjStoreDurability != rhiza.ObjectStoreDurabilityAsync {
		t.Fatalf("default durability = %q", config.ObjStoreDurability)
	}
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "before-ack")
	config, _, err = revisionRuntimeConfig()
	if err != nil || config.ObjStoreDurability != rhiza.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("before-ack durability = %q: %v", config.ObjStoreDurability, err)
	}
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "invalid")
	if _, _, err := revisionRuntimeConfig(); err == nil {
		t.Fatal("accepted invalid durability")
	}
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "")
	t.Setenv("ARTIFACT_OBJECT_PREFIX", "rhiza-archive/content")
	if _, _, err := revisionRuntimeConfig(); err == nil {
		t.Fatal("accepted content nested below the Rhiza archive prefix")
	}
}

func TestValidateArtifactRuntimeConfigRequiresIsolatedArchive(t *testing.T) {
	config := rhiza.Config{
		Local:              true,
		ObjStoreProvider:   rhiza.ObjectStoreProviderS3,
		ObjStoreBucket:     "artifact",
		ObjStorePrefix:     "rhiza-archive",
		ObjStoreDurability: rhiza.ObjectStoreDurabilityBeforeAck,
	}
	if err := validateArtifactRuntimeConfig(config, "artifact-content"); err != nil {
		t.Fatalf("validate isolated prefixes: %v", err)
	}
	config.ObjStorePrefix = ""
	if err := validateArtifactRuntimeConfig(config, "artifact-content"); err == nil {
		t.Fatal("accepted an archive at the object-store root")
	}
	config.ObjStorePrefix = "artifact-content"
	if err := validateArtifactRuntimeConfig(config, "artifact-content"); err == nil {
		t.Fatal("accepted equal archive and content prefixes")
	}
	config.ObjStorePrefix = "artifact-content/rhiza"
	if err := validateArtifactRuntimeConfig(config, "artifact-content"); err == nil {
		t.Fatal("accepted nested archive and content prefixes")
	}
}

func TestExistingMigrationLedgerOpensWithoutChange(t *testing.T) {
	ctx := context.Background()
	config, err := rhizaConfigForPaths(t.TempDir(), "")
	if err != nil {
		t.Fatalf("rhiza config: %v", err)
	}
	db, err := rhiza.Open(ctx, config)
	if err != nil {
		t.Fatalf("open Rhiza: %v", err)
	}
	legacy := append(artifactMigrations(), rhiza.Migration{
		Version: 3,
		Name:    "legacy_artifact_metadata",
		Statements: []rhiza.SQLStatement{
			{SQL: "CREATE TABLE legacy_artifact_metadata (id TEXT PRIMARY KEY)"},
		},
	})
	if err := db.Migrate(ctx, legacy); err != nil {
		t.Fatalf("create legacy migration ledger: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close Rhiza: %v", err)
	}
	store, err := openRhizaConfigured(ctx, config)
	if err != nil {
		t.Fatalf("open existing artifact archive: %v", err)
	}
	defer store.Close()
	if err := store.db.Migrate(ctx, legacy); err != nil {
		t.Fatalf("legacy migration ledger changed: %v", err)
	}
}

func TestObjectPrefixRootOverlapsContent(t *testing.T) {
	if !rhizaObjectPrefixesOverlap("artifact-content", "") {
		t.Fatal("object-store root must overlap every content prefix")
	}
	if rhizaObjectPrefixesOverlap("artifact-content", "other-content") {
		t.Fatal("distinct object prefixes overlap")
	}
	if !rhizaObjectPrefixesOverlap("artifact-content", "artifact-content/revisions") {
		t.Fatal("nested object prefixes must overlap")
	}
}

func TestHealthEndpointDoesNotRequireLoopback(t *testing.T) {
	handler := artifactRuntimeHandler(http.NotFoundHandler(), nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "http://artifact/healthz", nil)
	request.RemoteAddr = "10.42.0.15:8080"
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("health status = %d, want Rhiza readiness failure without loopback denial", response.Code)
	}
}

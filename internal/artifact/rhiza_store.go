package artifact

// Rhiza is the embedded standalone artifact store. This file opens one local
// Rhiza node, applies only the artifact runtime schema, and exposes the small
// key/value surface the runtime needs.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

const (
	rhizaBackupDirEnv    = "ARTIFACT_RHIZA_BACKUP_DIR"
	rhizaObjectConfigEnv = "ARTIFACT_RHIZA_OBJECT_CONFIG"
	rhizaModeEnv         = "ARTIFACT_RHIZA_MODE"

	// rhizaDefaultDir is the default durable location when ARTIFACT_RHIZA_DIR
	// is not set.
	rhizaDefaultDir = ".galpi/rhiza"

	// rhizaNodeID is the identity written to local archives and pending journal
	// entries.
	rhizaNodeID = "galpi-1"

	// rhizaReadyTimeout bounds how long startup waits for the local engine to
	// report readiness.
	rhizaReadyTimeout = 30 * time.Second

	// managedRhizaReadyTimeout bounds startup while the operator admits a new
	// voter and catches it up with the existing quorum.
	managedRhizaReadyTimeout = 5 * time.Minute
)

// rhizaRuntime is the subset of Rhiza used by the artifact service. Direct
// embedded modes wrap *rhiza.DB; operator-managed pods wrap the in-process
// managedruntime.App.
type rhizaRuntime interface {
	Ready(ctx context.Context) error
	Migrate(ctx context.Context, migrations []rhiza.Migration) error
	Execute(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	Query(ctx context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error)
	ResolveExecute(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
	MembershipStatus() (rhiza.MembershipStatus, error)
	Close() error
}

type directRhizaRuntime struct {
	*rhiza.DB
}

func (r directRhizaRuntime) Ready(ctx context.Context) error {
	if !r.DB.Ready() {
		return errors.New("rhiza is not ready")
	}
	return ctx.Err()
}

type managedRhizaRuntime struct {
	app managedruntime.App
}

func (r managedRhizaRuntime) Ready(ctx context.Context) error {
	return r.app.Ready(ctx)
}

func (r managedRhizaRuntime) Migrate(ctx context.Context, migrations []rhiza.Migration) error {
	return r.app.Migrate(ctx, migrations)
}

func (r managedRhizaRuntime) Execute(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	return r.app.Execute(ctx, req)
}

func (r managedRhizaRuntime) Query(ctx context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	resp, err := r.app.Query(ctx, req)
	if err != nil {
		// A sealed Blue can no longer serve managed queries. Rhiza's drain
		// middleware retries a read on Green only for HTTP 503.
		return resp, errors.Join(errManagedQueryUnavailable, err)
	}
	return resp, nil
}

// ResolveExecute uses the managed Host's retained-original recovery, which
// verifies the stored original with the configured durability barrier. A plain
// RequestStatus observation lacks that barrier and stays fail-closed.
func (r managedRhizaRuntime) ResolveExecute(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
	selector := rhiza.RequestStatusRequest{Kind: "sql", RequestID: req.RequestID}
	if recoverer, ok := r.app.(interface {
		RecoverRequest(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error)
	}); ok {
		result, err := recoverer.RecoverRequest(ctx, selector)
		if err == nil {
			if result.SQL == nil || result.SQL.MutationReceipt.Slot == 0 {
				return rhiza.ResolveExecuteResult{
					State:      network.ResolveExecuteUnknownOrExpired,
					Durability: network.ResolveExecuteDurabilityUnknown,
				}, nil
			}
			receipt := result.SQL.MutationReceipt
			return rhiza.ResolveExecuteResult{
				State:      network.ResolveExecuteRetained,
				Receipt:    &receipt,
				Statements: result.SQL.Statements,
				Durability: network.ResolveExecuteDurabilityConfirmed,
			}, nil
		}
		// RecoverRequest rejects a missing or expired original. Confirm that
		// with the local observation before classifying; barrier, quorum, and
		// admission failures stay errors so callers remain fail-closed.
		status, statusErr := r.app.RequestStatus(ctx, selector)
		if statusErr == nil && (status.State == "unknown_or_expired" || status.Receipt == nil) {
			return rhiza.ResolveExecuteResult{
				State:      network.ResolveExecuteUnknownOrExpired,
				Durability: network.ResolveExecuteDurabilityUnknown,
			}, nil
		}
		return rhiza.ResolveExecuteResult{}, err
	}
	status, err := r.app.RequestStatus(ctx, selector)
	if err != nil {
		return rhiza.ResolveExecuteResult{}, err
	}
	if status.State == "unknown_or_expired" || status.Receipt == nil {
		return rhiza.ResolveExecuteResult{
			State:      network.ResolveExecuteUnknownOrExpired,
			Durability: network.ResolveExecuteDurabilityUnknown,
		}, nil
	}
	return rhiza.ResolveExecuteResult{
		State:      network.ResolveExecuteRetained,
		Receipt:    status.Receipt,
		Durability: network.ResolveExecuteDurabilityUnknown,
	}, nil
}

func (r managedRhizaRuntime) MembershipStatus() (rhiza.MembershipStatus, error) {
	return rhiza.MembershipStatus{}, errors.New("membership is managed by the Rhiza operator")
}

func (r managedRhizaRuntime) WatchTip() (<-chan uint64, func(), error) {
	watcher, ok := r.app.(interface {
		WatchTip() (<-chan uint64, func(), error)
	})
	if !ok {
		return nil, nil, errors.New("managed rhiza runtime does not support WatchTip")
	}
	return watcher.WatchTip()
}

func (r managedRhizaRuntime) WatchTables(tables ...string) (<-chan uint64, func(), error) {
	watcher, ok := r.app.(interface {
		WatchTables(tables ...string) (<-chan uint64, func(), error)
	})
	if !ok {
		return nil, nil, errors.New("managed rhiza runtime does not support WatchTables")
	}
	return watcher.WatchTables(tables...)
}

func (r managedRhizaRuntime) EphemeralPublish(ctx context.Context, topic string, payload []byte) error {
	pub, ok := r.app.(interface {
		EphemeralPublish(context.Context, string, []byte) error
	})
	if !ok {
		return errors.New("managed rhiza runtime does not support EphemeralPublish")
	}
	return pub.EphemeralPublish(ctx, topic, payload)
}

func (r managedRhizaRuntime) EphemeralSubscribe(topic string) (<-chan []byte, func(), error) {
	sub, ok := r.app.(interface {
		EphemeralSubscribe(string) (<-chan []byte, func(), error)
	})
	if !ok {
		return nil, nil, errors.New("managed rhiza runtime does not support EphemeralSubscribe")
	}
	return sub.EphemeralSubscribe(topic)
}

func (r managedRhizaRuntime) EphemeralDrops() uint64 {
	drops, ok := r.app.(interface {
		EphemeralDrops() uint64
	})
	if !ok {
		return 0
	}
	return drops.EphemeralDrops()
}

func (r managedRhizaRuntime) ObjectStoreStats() (rhiza.ObjectStoreStats, bool) {
	stats, ok := r.app.(interface {
		ObjectStoreStats() (rhiza.ObjectStoreStats, bool)
	})
	if !ok {
		return rhiza.ObjectStoreStats{}, false
	}
	return stats.ObjectStoreStats()
}

func (r managedRhizaRuntime) SQLRetentionBarriers() rhiza.SQLRetentionBarrierStatus {
	barriers, ok := r.app.(interface {
		SQLRetentionBarriers() rhiza.SQLRetentionBarrierStatus
	})
	if !ok {
		return rhiza.SQLRetentionBarrierStatus{}
	}
	return barriers.SQLRetentionBarriers()
}

func (r managedRhizaRuntime) Close() error {
	return r.app.Close()
}

// rhizaStore is the artifact store backed by an embedded Rhiza node.
type rhizaStore struct {
	db                      rhizaRuntime
	dir                     string
	nodeID                  string
	local                   bool
	managed                 bool
	reconfiguration         bool
	durability              rhiza.ObjectStoreDurability
	journalFenceMu          sync.Mutex
	journalFenceReady       bool
	bodyKeyFenceReady       bool
	releaseLedgerFenceReady bool
	referenceAuditMu        sync.Mutex
	referenceAuditValid     bool
	referenceAuditEpoch     int64
	referenceAuditStop      func()
	referenceAuditWatchOnce sync.Once
	quorumFlight            singleflightGroup[struct{}]
}

func (s *rhizaStore) usableResolution(result rhiza.ResolveExecuteResult) bool {
	if result.State != network.ResolveExecuteRetained || result.Receipt == nil || result.Receipt.Status != rhiza.MutationCommitted {
		return false
	}
	return result.Durability == network.ResolveExecuteDurabilityConfirmed ||
		(s.durability == rhiza.ObjectStoreDurabilityAsync && result.Durability == network.ResolveExecuteDurabilityNotConfigured)
}

func (s *rhizaStore) readConsistency() string {
	if !s.local {
		return rhiza.ConsistencyLinearizable
	}
	return rhiza.ConsistencyLocal
}

// queryImmutable performs a two-phase read for immutable rows (such as
// content-addressed revisions and immutable release manifests): it first
// queries local SQLite with ConsistencyLocal to avoid a ReadIndex quorum
// roundtrip on cache hits, and falls back to s.readConsistency()
// (ConsistencyLinearizable in HA) only when the local read misses or fails.
func (s *rhizaStore) queryImmutable(ctx context.Context, sql string, args ...any) (rhiza.QueryResponse, error) {
	if s == nil || s.db == nil {
		return rhiza.QueryResponse{}, errors.New("rhiza store is not open")
	}
	localResp, localErr := s.db.Query(ctx, rhiza.QueryRequest{
		SQL:         sql,
		Args:        args,
		Consistency: rhiza.ConsistencyLocal,
	})
	if localErr == nil && len(localResp.Rows) > 0 {
		return localResp, nil
	}
	consistency := s.readConsistency()
	if consistency == rhiza.ConsistencyLocal {
		return localResp, localErr
	}
	return s.db.Query(ctx, rhiza.QueryRequest{
		SQL:         sql,
		Args:        args,
		Consistency: consistency,
	})
}

// ensureReferenceAuditWatch subscribes to reference-bearing tables via
// zero-consensus WatchTables so local referenceAuditValid is invalidated
// immediately when any peer updates those tables.
func (s *rhizaStore) ensureReferenceAuditWatch() {
	if s == nil || s.db == nil {
		return
	}
	s.referenceAuditWatchOnce.Do(func() {
		ch, stop, err := s.WatchTables(
			"galpi_revision_body_reference",
			"galpi_revision_reference_epoch",
			"galpi_revision_history",
			"galpi_artifact_release",
			"galpi_upload_generation",
		)
		if err != nil {
			return
		}
		s.referenceAuditMu.Lock()
		s.referenceAuditStop = stop
		s.referenceAuditMu.Unlock()
		go func() {
			for range ch {
				s.referenceAuditMu.Lock()
				s.referenceAuditValid = false
				s.referenceAuditMu.Unlock()
			}
		}()
	})
}

// CheckQuorum verifies readiness. Non-local stores use a linearizable read as
// a quorum barrier, coalescing concurrent probes via singleflight.
func (s *rhizaStore) CheckQuorum(ctx context.Context) error {
	if s == nil || s.db == nil {
		return errors.New("rhiza store is not open")
	}
	_, err := s.quorumFlight.Do(ctx, "quorum", func(flightCtx context.Context) (struct{}, error) {
		if err := s.db.Ready(flightCtx); err != nil {
			return struct{}{}, errors.Join(rhiza.ErrNotReady, err)
		}
		_, err := s.db.Query(flightCtx, rhiza.QueryRequest{
			SQL:         "SELECT 1",
			Consistency: s.readConsistency(),
		})
		return struct{}{}, err
	})
	return err
}

// openRhizaStore opens the local Rhiza engine in the given directory and
// applies the artifact schema. The engine runs in local mode: it
// needs no peer address and owns its own durable files.
func openRhizaStore(ctx context.Context, dir string) (*rhizaStore, error) {
	return openRhizaStoreWithBackup(ctx, dir, "")
}

func rhizaBackupDirFromEnv() (string, error) {
	rawBackupDir, configured := os.LookupEnv(rhizaBackupDirEnv)
	if !configured || rawBackupDir == "" {
		return "", nil
	}
	backupDir := strings.TrimSpace(rawBackupDir)
	if backupDir == "" {
		return "", fmt.Errorf("%s must name a directory when set", rhizaBackupDirEnv)
	}
	return backupDir, nil
}

// openRhizaStoreWithBackup opens the local store and optionally configures a
// filesystem archive. A separate archive is required to recover after losing
// the complete local data directory.
func openRhizaStoreWithBackup(ctx context.Context, dir, backupDir string) (*rhizaStore, error) {
	config, err := rhizaConfigForPaths(dir, backupDir)
	if err != nil {
		return nil, err
	}
	return openRhizaConfigured(ctx, config)
}

func openRhizaConfigured(ctx context.Context, config rhiza.Config) (*rhizaStore, error) {
	return openRhizaConfiguredWithMigrations(ctx, config, true)
}

// openRhizaConfiguredWithoutMigrations opens a ready Rhiza store without
// writing application metadata before the caller applies migrations and starts
// journal recovery.
func openRhizaConfiguredWithoutMigrations(ctx context.Context, config rhiza.Config) (*rhizaStore, error) {
	return openRhizaConfiguredWithMigrations(ctx, config, false)
}

func openRhizaConfiguredWithMigrations(ctx context.Context, config rhiza.Config, migrate bool) (*rhizaStore, error) {
	db, err := rhiza.Open(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open rhiza: %w", err)
	}
	nodeID := strings.TrimSpace(config.NodeID)
	if nodeID == "" && config.Local {
		nodeID = rhizaNodeID
	}
	store := &rhizaStore{
		db:              directRhizaRuntime{db},
		dir:             config.DataDir,
		nodeID:          nodeID,
		local:           config.Local,
		durability:      config.ObjStoreDurability,
		reconfiguration: config.EnableReconfiguration,
	}
	if err := store.waitReady(ctx); err != nil {
		_ = store.Close()
		return nil, err
	}
	if migrate {
		if err := store.migrate(ctx); err != nil {
			_ = store.Close()
			return nil, err
		}
	}
	return store, nil
}

var (
	managedRhizaIdentityEnv = []string{"RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID", "POD_NAMESPACE"}
	directOnlyRhizaEnv      = []string{
		"ARTIFACT_RHIZA_DIR", "ARTIFACT_RHIZA_BACKUP_DIR", "ARTIFACT_RHIZA_OBJECT_CONFIG", "ARTIFACT_RHIZA_MODE",
		"RHIZA_LOCAL", "RHIZA_CLUSTER_ID", "RHIZA_NODE_ID", "RHIZA_CLUSTER_MEMBERS", "RHIZA_DATA_DIR",
		"RHIZA_PEER_ADDR", "RHIZA_LEARNER", "RHIZA_PEER_TOKEN", "RHIZA_PEER_TOKENS", "RHIZA_ADMIN_TOKEN",
	}
)

// resolveManagedRhizaMode reports whether this process must open the
// operator-managed runtime. It fails closed on invalid modes, partial operator
// identity, or direct settings mixed with managed mode.
func resolveManagedRhizaMode() (bool, error) {
	mode := strings.TrimSpace(os.Getenv("RHIZA_APP_MODE"))
	switch mode {
	case "", "managed", "direct":
	default:
		return false, errors.New("RHIZA_APP_MODE must be managed or direct")
	}
	operatorMarker := false
	for _, key := range []string{"RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "RHIZA_GENERATION_GUARD"} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			operatorMarker = true
			break
		}
	}
	managed := mode == "managed" || (mode == "" && operatorMarker)
	if !managed {
		if operatorMarker {
			return false, errors.New("direct Rhiza mode conflicts with operator-managed identity")
		}
		return false, nil
	}
	var missing []string
	for _, key := range managedRhizaIdentityEnv {
		if strings.TrimSpace(os.Getenv(key)) == "" {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		return false, fmt.Errorf("managed Rhiza identity is incomplete: %s", strings.Join(missing, ", "))
	}
	var conflicts []string
	for _, key := range directOnlyRhizaEnv {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			conflicts = append(conflicts, key)
		}
	}
	if len(conflicts) > 0 {
		return false, fmt.Errorf("managed Rhiza mode conflicts with direct settings: %s", strings.Join(conflicts, ", "))
	}
	return true, nil
}

// openManagedRhizaStore opens the operator-managed in-process runtime.
// The caller must complete Migrate before serving requests.
func openManagedRhizaStore(ctx context.Context) (*rhizaStore, operator.V1Alpha2RuntimeProfile, error) {
	profile, err := readManagedRuntimeProfile()
	if err != nil {
		return nil, operator.V1Alpha2RuntimeProfile{}, err
	}
	app, err := managedruntime.OpenAppFromEnvironment(ctx)
	if err != nil {
		return nil, operator.V1Alpha2RuntimeProfile{}, fmt.Errorf("open managed rhiza: %w", err)
	}
	durability := profile.Storage.ObjStoreDurability
	if durability == "" {
		durability = rhiza.ObjectStoreDurabilityBeforeAck
	}
	store := &rhizaStore{
		db:              managedRhizaRuntime{app: app},
		dir:             profile.Storage.DataDir,
		nodeID:          strings.TrimSpace(os.Getenv("POD_NAME")),
		local:           false,
		managed:         true,
		durability:      durability,
		reconfiguration: profile.Storage.EnableReconfiguration,
	}
	return store, profile, nil
}

// guardProbeHandler reserves Rhiza control routes only on managed hosts.
func (s *rhizaStore) guardProbeHandler(next http.Handler) http.Handler {
	if s == nil || !s.managed {
		return next
	}
	runtime, ok := s.db.(managedRhizaRuntime)
	if !ok {
		return next
	}
	// Include multipart framing for a default revision. Bound the aggregate
	// queued payload per Pod to 256 MiB under the example 1 GiB limit.
	return managedruntime.WithLiveHandoff(next, runtime.app, managedruntime.LiveHandoffOptions{
		MaxBodyBytes: 4 << 20,
		MaxPending:   64,
	})
}

func readManagedRuntimeProfile() (operator.V1Alpha2RuntimeProfile, error) {
	file, err := os.Open(operator.V1Alpha2ManagedRuntimeProfilePath)
	if err != nil {
		return operator.V1Alpha2RuntimeProfile{}, errors.New("managed runtime profile is unavailable")
	}
	defer file.Close()
	profile, err := operator.DecodeV1Alpha2RuntimeProfile(file)
	if err != nil {
		return operator.V1Alpha2RuntimeProfile{}, errors.New("managed runtime profile is invalid")
	}
	return profile, nil
}

// managedContentConfig reuses the operator-profile object store for artifact
// bodies and control records. The artifact object prefix stays separate from
// the Rhiza metadata prefix.
func managedContentConfig(profile operator.V1Alpha2RuntimeProfile) rhiza.Config {
	storage := profile.Storage
	return rhiza.Config{
		Local:                          true,
		DataDir:                        storage.DataDir,
		ObjStoreProvider:               storage.ObjStoreProvider,
		ObjStoreEndpoint:               storage.ObjStoreEndpoint,
		ObjStoreBucket:                 storage.ObjStoreBucket,
		ObjStorePrefix:                 storage.ObjStorePrefix,
		ObjStoreRegion:                 storage.ObjStoreRegion,
		ObjStoreInsecure:               storage.ObjStoreInsecure,
		ObjStoreRetries:                storage.ObjStoreRetries,
		ObjStoreAccessKey:              storage.ObjStoreAccessKey,
		ObjStoreSecretKey:              storage.ObjStoreSecretKey,
		ObjStoreSessionToken:           storage.ObjStoreSessionToken,
		ObjStoreServiceAccount:         storage.ObjStoreServiceAccount,
		ObjStoreAzureTenantID:          storage.ObjStoreAzureTenantID,
		ObjStoreAzureClientID:          storage.ObjStoreAzureClientID,
		ObjStoreAzureClientSecret:      storage.ObjStoreAzureClientSecret,
		ObjStoreAzureStorageAccount:    storage.ObjStoreAzureStorageAccount,
		ObjStoreAzureStorageAccountKey: storage.ObjStoreAzureStorageAccountKey,
		ObjStoreAzureConnectionString:  storage.ObjStoreAzureConnectionString,
		ObjStoreAzureUserAssignedID:    storage.ObjStoreAzureUserAssignedID,
		ObjStoreDurability:             storage.ObjStoreDurability,
	}
}

func applyRhizaObjectConfigFile(config *rhiza.Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", rhizaObjectConfigEnv, err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return fmt.Errorf("%s must contain a JSON object", rhizaObjectConfigEnv)
	}
	allowed := map[string]bool{
		"ObjStoreProvider": true, "ObjStoreEndpoint": true, "ObjStoreBucket": true,
		"ObjStorePrefix": true, "ObjStoreRegion": true, "ObjStoreInsecure": true,
		"ObjStoreRetries": true, "ObjStoreAccessKey": true, "ObjStoreSecretKey": true,
		"ObjStoreSessionToken": true, "ObjStoreServiceAccount": true,
		"ObjStoreAzureTenantID": true, "ObjStoreAzureClientID": true,
		"ObjStoreAzureClientSecret": true, "ObjStoreAzureStorageAccount": true,
		"ObjStoreAzureStorageAccountKey": true, "ObjStoreAzureConnectionString": true,
		"ObjStoreAzureUserAssignedID": true,
	}
	for key := range fields {
		if !allowed[key] {
			return fmt.Errorf("%s contains unsupported field %q", rhizaObjectConfigEnv, key)
		}
	}
	if err := json.Unmarshal(data, config); err != nil {
		return fmt.Errorf("%s contains an invalid field type", rhizaObjectConfigEnv)
	}
	if config.ObjStoreProvider != "s3" && config.ObjStoreProvider != "gcs" && config.ObjStoreProvider != "azure" {
		return fmt.Errorf("%s requires an s3, gcs, or azure provider", rhizaObjectConfigEnv)
	}
	if strings.TrimSpace(config.ObjStoreBucket) == "" {
		return fmt.Errorf("%s requires ObjStoreBucket", rhizaObjectConfigEnv)
	}
	return nil
}

// rhizaConfigFromEnv resolves the standalone service's single-node Rhiza configuration.
func rhizaConfigFromEnv() (rhiza.Config, error) {
	mode := strings.TrimSpace(os.Getenv(rhizaModeEnv))
	if mode != "" && mode != "local" {
		return rhiza.Config{}, fmt.Errorf("%s must be \"local\" when set", rhizaModeEnv)
	}
	for _, key := range []string{"RHIZA_CLUSTER_ID", "RHIZA_NODE_ID", "RHIZA_PEER_ADDR", "RHIZA_ADMIN_TOKEN", "RHIZA_CLUSTER_MEMBERS", "RHIZA_LEARNER", "RHIZA_PEER_TOKEN", "RHIZA_PEER_TOKENS"} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return rhiza.Config{}, fmt.Errorf("standalone artifact service does not support %s", key)
		}
	}
	backupDir, err := rhizaBackupDirFromEnv()
	if err != nil {
		return rhiza.Config{}, err
	}
	rawPath, pathSet := os.LookupEnv(rhizaObjectConfigEnv)
	if pathSet && rawPath != "" && strings.TrimSpace(rawPath) == "" {
		return rhiza.Config{}, fmt.Errorf("%s must name a file when set", rhizaObjectConfigEnv)
	}
	path := strings.TrimSpace(rawPath)
	configured := path != ""
	if configured && backupDir != "" {
		return rhiza.Config{}, errors.New("Rhiza filesystem and cloud backup configuration conflict")
	}
	config, err := rhizaConfigForPaths(rhizaDataDir(), backupDir)
	if err != nil || !configured {
		return config, err
	}
	if err := applyRhizaObjectConfigFile(&config, path); err != nil {
		return rhiza.Config{}, err
	}
	if strings.Trim(config.ObjStorePrefix, "/") == "" {
		return rhiza.Config{}, errors.New("Rhiza archive requires a dedicated object prefix")
	}
	config.ObjStoreDurability, err = artifactRhizaDurability()
	if err != nil {
		return rhiza.Config{}, err
	}
	return config, nil
}

func artifactRhizaDurability() (rhiza.ObjectStoreDurability, error) {
	switch strings.TrimSpace(os.Getenv("RHIZA_OBJSTORE_DURABILITY")) {
	case "", "async":
		return rhiza.ObjectStoreDurabilityAsync, nil
	case "before-ack":
		return rhiza.ObjectStoreDurabilityBeforeAck, nil
	default:
		return "", errors.New("RHIZA_OBJSTORE_DURABILITY must be async or before-ack")
	}
}

// rhizaConfigForPaths builds the shared Local configuration used by the app
// and its optional init command.
func rhizaConfigForPaths(dir, backupDir string) (rhiza.Config, error) {
	if strings.TrimSpace(dir) == "" {
		return rhiza.Config{}, errors.New("rhiza data directory is required")
	}
	var dataPath string
	if backupDir == "" {
		absolute, err := filepath.Abs(dir)
		if err != nil {
			return rhiza.Config{}, fmt.Errorf("rhiza data directory: %w", err)
		}
		if err := os.MkdirAll(absolute, 0o700); err != nil {
			return rhiza.Config{}, fmt.Errorf("rhiza data directory: %w", err)
		}
		dataPath = absolute
	} else {
		var err error
		dataPath, err = canonicalDirectoryPath(dir)
		if err != nil {
			return rhiza.Config{}, fmt.Errorf("rhiza data directory: %w", err)
		}
		backupPath, err := canonicalDirectoryPath(backupDir)
		if err != nil {
			return rhiza.Config{}, fmt.Errorf("%s: %w", rhizaBackupDirEnv, err)
		}
		if rhizaPathsOverlap(dataPath, backupPath) {
			return rhiza.Config{}, fmt.Errorf("%s must be outside the Rhiza data directory", rhizaBackupDirEnv)
		}
		if err := os.MkdirAll(dataPath, 0o700); err != nil {
			return rhiza.Config{}, fmt.Errorf("rhiza data directory: %w", err)
		}
		if err := os.MkdirAll(backupPath, 0o700); err != nil {
			return rhiza.Config{}, fmt.Errorf("%s: %w", rhizaBackupDirEnv, err)
		}
		dataPath, err = canonicalDirectoryPath(dataPath)
		if err != nil {
			return rhiza.Config{}, fmt.Errorf("rhiza data directory: %w", err)
		}
		backupPath, err = canonicalDirectoryPath(backupPath)
		if err != nil {
			return rhiza.Config{}, fmt.Errorf("%s: %w", rhizaBackupDirEnv, err)
		}
		if rhizaPathsOverlap(dataPath, backupPath) {
			return rhiza.Config{}, fmt.Errorf("%s must be outside the Rhiza data directory", rhizaBackupDirEnv)
		}
	}
	config := rhiza.Config{
		Local:   true,
		NodeID:  rhizaNodeID,
		DataDir: dataPath,
	}
	if backupDir != "" {
		backupPath, err := canonicalDirectoryPath(backupDir)
		if err != nil {
			return rhiza.Config{}, fmt.Errorf("%s: %w", rhizaBackupDirEnv, err)
		}
		config.ObjStoreProvider = rhiza.ObjectStoreProviderFilesystem
		config.ObjStoreDir = backupPath
		config.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	}
	return config, nil
}

// initializeRhizaForHandoff opens and closes the configured database without
// running application migrations or serving requests.
func initializeRhizaForHandoff(ctx context.Context) error {
	if !rhizaBackupConfigured() {
		return fmt.Errorf("%s or %s is required for -rhiza-init", rhizaBackupDirEnv, rhizaObjectConfigEnv)
	}
	config, err := rhizaConfigFromEnv()
	if err != nil {
		return err
	}
	db, err := rhiza.Open(ctx, config)
	if err != nil {
		return fmt.Errorf("open rhiza for init handoff: %w", err)
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("close rhiza after init handoff: %w", err)
	}
	return nil
}

// openRhizaStoreFromEnv opens the store at ARTIFACT_RHIZA_DIR, or at the
// default directory when unset, and enables the configured backup.
func openRhizaStoreFromEnv(ctx context.Context) (*rhizaStore, error) {
	config, err := rhizaConfigFromEnv()
	if err != nil {
		return nil, err
	}
	return openRhizaConfigured(ctx, config)
}

func rhizaBackupConfigured() bool {
	return strings.TrimSpace(os.Getenv(rhizaBackupDirEnv)) != "" || strings.TrimSpace(os.Getenv(rhizaObjectConfigEnv)) != ""
}

func canonicalDirectoryPath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("directory is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	current := abs
	var suffix []string
	for {
		resolved, resolveErr := filepath.EvalSymlinks(current)
		if resolveErr == nil {
			info, statErr := os.Stat(resolved)
			if statErr != nil {
				return "", statErr
			}
			if !info.IsDir() {
				return "", fmt.Errorf("%q is not a directory", current)
			}
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return filepath.Clean(resolved), nil
		}
		if _, lstatErr := os.Lstat(current); lstatErr == nil {
			return "", fmt.Errorf("resolve %q: %w", current, resolveErr)
		}
		if !errors.Is(resolveErr, os.ErrNotExist) {
			return "", resolveErr
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", resolveErr
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}

func rhizaPathsOverlap(left, right string) bool {
	return rhizaPathContains(left, right) || rhizaPathContains(right, left)
}

func rhizaObjectPrefixesOverlap(left, right string) bool {
	left = strings.Trim(left, "/")
	right = strings.Trim(right, "/")
	if left == "" || right == "" {
		return true
	}
	return left == right || strings.HasPrefix(left, right+"/") || strings.HasPrefix(right, left+"/")
}

func rhizaPathContains(parent, child string) bool {
	relative, err := filepath.Rel(parent, child)
	return err == nil && (relative == "." || (relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))))
}

// rhizaDataDir returns the configured data directory.
func rhizaDataDir() string {
	if dir := strings.TrimSpace(os.Getenv("ARTIFACT_RHIZA_DIR")); dir != "" {
		return dir
	}
	return rhizaDefaultDir
}

// waitReady waits until the local engine reports readiness.
func (s *rhizaStore) waitReady(ctx context.Context) error {
	timeout := rhizaReadyTimeout
	if s.managed {
		timeout = managedRhizaReadyTimeout
	}
	deadline := time.Now().Add(timeout)
	for {
		if err := s.db.Ready(ctx); err == nil {
			if s.local {
				return nil
			}
			probe, cancel := context.WithTimeout(ctx, time.Second)
			err := s.CheckQuorum(probe)
			cancel()
			if err == nil {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return errors.New("rhiza did not become ready in time")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// WatchTip returns a zero-consensus coalescing channel emitting the latest
// applied slot when backed by Rhiza v0.52+ direct or managed runtimes.
func (s *rhizaStore) WatchTip() (<-chan uint64, func(), error) {
	if s == nil || s.db == nil {
		return nil, nil, errors.New("rhiza store is not open")
	}
	watcher, ok := s.db.(interface {
		WatchTip() (<-chan uint64, func(), error)
	})
	if !ok {
		return nil, nil, errors.New("rhiza runtime does not support WatchTip")
	}
	return watcher.WatchTip()
}

// WatchTables returns a zero-consensus coalescing channel emitting the latest
// applied slot whenever any named SQLite table is modified.
func (s *rhizaStore) WatchTables(tables ...string) (<-chan uint64, func(), error) {
	if s == nil || s.db == nil {
		return nil, nil, errors.New("rhiza store is not open")
	}
	watcher, ok := s.db.(interface {
		WatchTables(tables ...string) (<-chan uint64, func(), error)
	})
	if !ok {
		return nil, nil, errors.New("rhiza runtime does not support WatchTables")
	}
	return watcher.WatchTables(tables...)
}

// EphemeralPublish delivers a best-effort, non-replicated message on topic to
// local subscribers and active peers over the existing QUIC peer pool without
// consensus, QLog, SQLite, or object-store traffic.
func (s *rhizaStore) EphemeralPublish(ctx context.Context, topic string, payload []byte) error {
	if s == nil || s.db == nil {
		return errors.New("rhiza store is not open")
	}
	pub, ok := s.db.(interface {
		EphemeralPublish(context.Context, string, []byte) error
	})
	if !ok {
		return errors.New("rhiza runtime does not support EphemeralPublish")
	}
	return pub.EphemeralPublish(ctx, topic, payload)
}

// EphemeralSubscribe subscribes to best-effort, non-replicated messages on
// topic delivered locally or from peers over QUIC.
func (s *rhizaStore) EphemeralSubscribe(topic string) (<-chan []byte, func(), error) {
	if s == nil || s.db == nil {
		return nil, nil, errors.New("rhiza store is not open")
	}
	sub, ok := s.db.(interface {
		EphemeralSubscribe(string) (<-chan []byte, func(), error)
	})
	if !ok {
		return nil, nil, errors.New("rhiza runtime does not support EphemeralSubscribe")
	}
	return sub.EphemeralSubscribe(topic)
}

// EphemeralDrops reports ephemeral messages dropped due to full subscriber buffers.
func (s *rhizaStore) EphemeralDrops() (uint64, bool) {
	if s == nil || s.db == nil {
		return 0, false
	}
	drops, ok := s.db.(interface {
		EphemeralDrops() uint64
	})
	if !ok {
		return 0, false
	}
	return drops.EphemeralDrops(), true
}

// ObjectStoreStats returns Rhiza's internal object-store counters when
// available on the backing runtime.
func (s *rhizaStore) ObjectStoreStats() (rhiza.ObjectStoreStats, bool) {
	if s == nil || s.db == nil {
		return rhiza.ObjectStoreStats{}, false
	}
	stats, ok := s.db.(interface {
		ObjectStoreStats() (rhiza.ObjectStoreStats, bool)
	})
	if !ok {
		return rhiza.ObjectStoreStats{}, false
	}
	return stats.ObjectStoreStats()
}

// SQLRetentionBarriers returns Rhiza's local SQL retention maintenance snapshot
// when available on the backing runtime.
func (s *rhizaStore) SQLRetentionBarriers() (rhiza.SQLRetentionBarrierStatus, bool) {
	if s == nil || s.db == nil {
		return rhiza.SQLRetentionBarrierStatus{}, false
	}
	barriers, ok := s.db.(interface {
		SQLRetentionBarriers() rhiza.SQLRetentionBarrierStatus
	})
	if !ok {
		return rhiza.SQLRetentionBarrierStatus{}, false
	}
	return barriers.SQLRetentionBarriers(), true
}

// hasSchemaObjects checks whether every named SQLite table, index, or trigger
// already exists via a single read-only query, letting startup skip redundant
// DDL consensus rounds on already-initialized clusters while keeping legacy
// Rhiza migration ledgers unchanged.
func (s *rhizaStore) hasSchemaObjects(ctx context.Context, names ...string) (bool, error) {
	if s == nil || s.db == nil || len(names) == 0 {
		return false, nil
	}
	placeholders := strings.Repeat("?,", len(names))
	placeholders = placeholders[:len(placeholders)-1]
	args := make([]any, len(names))
	for i, name := range names {
		args[i] = name
	}
	rows, err := s.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT COUNT(DISTINCT name) FROM sqlite_master WHERE type IN ('table','index','trigger') AND name IN (` + placeholders + `)`,
		Args:        args,
		Consistency: s.readConsistency(),
	})
	if err != nil {
		return false, err
	}
	if len(rows.Rows) == 0 || len(rows.Rows[0]) == 0 {
		return false, nil
	}
	switch count := rows.Rows[0][0].(type) {
	case int64:
		return count == int64(len(names)), nil
	case float64:
		return int64(count) == int64(len(names)), nil
	default:
		return false, nil
	}
}

// migrate applies the stable artifact metadata migrations. Version 1 and 2
// match existing archives exactly. Later legacy migration versions may remain
// in an archive ledger and Rhiza accepts this prefix of the migration history.
func (s *rhizaStore) migrate(ctx context.Context) error {
	err := s.db.Migrate(ctx, artifactMigrations())
	if err != nil {
		return fmt.Errorf("rhiza migration: %w", err)
	}
	return nil
}

func artifactMigrations() []rhiza.Migration {
	return []rhiza.Migration{
		{
			Version: 1,
			Name:    "galpi_core",
			Statements: []rhiza.SQLStatement{
				{SQL: "CREATE TABLE IF NOT EXISTS galpi_core (id TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)"},
			},
		},
		{
			Version: 2,
			Name:    "galpi_outbox",
			Statements: []rhiza.SQLStatement{
				{SQL: `CREATE TABLE IF NOT EXISTS galpi_outbox (
    event_id      TEXT PRIMARY KEY,
    kind          TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    workspace_id  TEXT NOT NULL,
    resource_id   TEXT NOT NULL DEFAULT '',
    operation_id  TEXT NOT NULL,
    digest        TEXT NOT NULL,
    payload       TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending',
    attempts      INTEGER NOT NULL DEFAULT 0,
    locked_by     TEXT NOT NULL DEFAULT '',
    lease_until   TEXT NOT NULL DEFAULT '',
    next_retry_at TEXT NOT NULL,
    last_error    TEXT NOT NULL DEFAULT '',
    created_at    TEXT NOT NULL,
    published_at  TEXT NOT NULL DEFAULT ''
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS galpi_outbox_pending_idx ON galpi_outbox(status, next_retry_at, lease_until, created_at, event_id)`},
				{SQL: `CREATE INDEX IF NOT EXISTS galpi_outbox_resource_idx ON galpi_outbox(workspace_id, resource_id, status, created_at, event_id)`},
				{SQL: `CREATE INDEX IF NOT EXISTS galpi_outbox_published_idx ON galpi_outbox(published_at) WHERE status = 'published'`},
			},
		},
	}
}

// Get returns the value stored under id. A missing id is reported as an error
// so that callers cannot mistake an absent record for an empty value.
func (s *rhizaStore) Get(ctx context.Context, id string) (string, error) {
	if s == nil || s.db == nil {
		return "", errors.New("rhiza store is not open")
	}
	if id == "" {
		return "", errors.New("rhiza record id is required")
	}
	response, err := s.db.Query(ctx, rhiza.QueryRequest{
		SQL:         "SELECT value FROM galpi_core WHERE id = ?",
		Args:        []any{id},
		Consistency: s.readConsistency(),
	})
	if err != nil {
		return "", fmt.Errorf("rhiza get %q: %w", id, err)
	}
	if len(response.Rows) == 0 {
		return "", fmt.Errorf("rhiza record %q not found", id)
	}
	if len(response.Rows[0]) == 0 {
		return "", fmt.Errorf("rhiza record %q has no value", id)
	}
	value, ok := response.Rows[0][0].(string)
	if !ok {
		return "", fmt.Errorf("rhiza record %q has an unexpected value type", id)
	}
	return value, nil
}

// Put writes the value under id, replacing any previous value.
func (s *rhizaStore) Put(ctx context.Context, id, value string) error {
	if s == nil || s.db == nil {
		return errors.New("rhiza store is not open")
	}
	if id == "" {
		return errors.New("rhiza record id is required")
	}
	response, err := s.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("put", id),
		SQL:       "INSERT INTO galpi_core (id, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
		Args:      []any{id, value, time.Now().UTC().Format(time.RFC3339Nano)},
	})
	if err != nil {
		return fmt.Errorf("rhiza put %q: %w", id, err)
	}
	if response.Status != rhiza.MutationCommitted {
		return fmt.Errorf("rhiza put %q: mutation status %q is not committed", id, response.Status)
	}
	return nil
}

// Close releases the engine resources.
func (s *rhizaStore) Close() error {
	if s == nil {
		return nil
	}
	s.referenceAuditMu.Lock()
	stop := s.referenceAuditStop
	s.referenceAuditStop = nil
	s.referenceAuditMu.Unlock()
	if stop != nil {
		stop()
	}
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

// rhizaRequestID builds a unique request id for a mutation. The engine
// deduplicates retries by request id, so every call gets a fresh one.
func rhizaRequestID(kind, id string) string {
	buffer := make([]byte, 8)
	if _, err := rand.Read(buffer); err != nil {
		return fmt.Sprintf("%s-%s-%d", kind, id, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s-%s", kind, id, hex.EncodeToString(buffer))
}

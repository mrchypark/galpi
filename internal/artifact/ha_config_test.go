package artifact

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestRhizaHAConfigFromEnv(t *testing.T) {
	for _, k := range []string{"RHIZA_PEER_TOKEN", "RHIZA_PEER_TOKENS", "RHIZA_LEARNER", "RHIZA_OBJSTORE_DURABILITY", rhizaBackupDirEnv} {
		t.Setenv(k, "")
	}
	const cluster = "test-cluster"
	members := []rhiza.Member{
		{ID: "n1", PeerURL: "quic://127.0.0.1:11001", PublicKey: rhiza.PeerPublicKey(cluster, "n1", "peer1")},
		{ID: "n2", PeerURL: "quic://127.0.0.1:11002", PublicKey: rhiza.PeerPublicKey(cluster, "n2", "peer2")},
		{ID: "n3", PeerURL: "quic://127.0.0.1:11003", PublicKey: rhiza.PeerPublicKey(cluster, "n3", "peer3")},
	}
	raw, err := json.Marshal(members)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "object.json")
	if err := os.WriteFile(path, []byte(`{"ObjStoreProvider":"s3","ObjStoreBucket":"test","ObjStorePrefix":"archive"}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(rhizaModeEnv, "cluster")
	t.Setenv("RHIZA_CLUSTER_ID", cluster)
	t.Setenv("RHIZA_NODE_ID", "n1")
	t.Setenv("RHIZA_PEER_ADDR", "127.0.0.1:11001")
	t.Setenv("RHIZA_CLUSTER_MEMBERS", string(raw))
	t.Setenv("RHIZA_PEER_TOKEN", "peer1")
	t.Setenv("RHIZA_ADMIN_TOKEN", "admin")
	t.Setenv("ARTIFACT_RHIZA_DIR", t.TempDir())
	t.Setenv(rhizaObjectConfigEnv, path)
	t.Setenv("ARTIFACT_OBJECT_PREFIX", "content")
	cfg, prefix, err := revisionRuntimeConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Local || cfg.NodeID != "n1" || len(cfg.Members) != 3 || cfg.ObjStoreDurability != rhiza.ObjectStoreDurabilityAsync || prefix != "content" {
		t.Fatalf("invalid cluster config")
	}
	if err := validateArtifactRuntimeConfig(cfg, prefix); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RHIZA_ENABLE_RECONFIGURATION", "true")
	managed, _, err := revisionRuntimeConfig()
	if err != nil || !managed.EnableReconfiguration {
		t.Fatalf("reconfiguration setting was lost: %v", err)
	}
	t.Setenv("RHIZA_ENABLE_RECONFIGURATION", "false")
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "before-ack")
	strict, _, err := revisionRuntimeConfig()
	if err != nil || strict.ObjStoreDurability != rhiza.ObjectStoreDurabilityBeforeAck {
		t.Fatalf("before-ack configuration: %v", err)
	}
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "invalid")
	if _, _, err := revisionRuntimeConfig(); err == nil {
		t.Fatal("accepted invalid durability")
	}
	t.Setenv("RHIZA_OBJSTORE_DURABILITY", "")
	t.Setenv("RHIZA_PEER_TOKEN", "wrong")
	if _, err := rhizaHAConfigFromEnv(); err == nil {
		t.Fatal("accepted mismatched peer identity")
	}
	t.Setenv("RHIZA_PEER_TOKEN", "peer1")
	t.Setenv("RHIZA_CLUSTER_MEMBERS", "[]")
	if _, err := rhizaHAConfigFromEnv(); err == nil {
		t.Fatal("accepted fewer than three voters")
	}
}

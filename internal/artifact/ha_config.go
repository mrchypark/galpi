package artifact

import (
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/mrchypark/rhiza"
)

// rhizaHAConfigFromEnv constructs an isolated three-voter Rhiza configuration.
func rhizaHAConfigFromEnv() (rhiza.Config, error) {
	for _, key := range []string{"RHIZA_CLUSTER_ID", "RHIZA_NODE_ID", "RHIZA_PEER_ADDR", "RHIZA_CLUSTER_MEMBERS", "RHIZA_ADMIN_TOKEN", "ARTIFACT_RHIZA_DIR", rhizaObjectConfigEnv} {
		if strings.TrimSpace(os.Getenv(key)) == "" {
			return rhiza.Config{}, errors.New("Rhiza cluster configuration is incomplete: " + key)
		}
	}
	if strings.TrimSpace(os.Getenv(rhizaBackupDirEnv)) != "" {
		return rhiza.Config{}, errors.New("cluster mode does not support a local backup directory")
	}
	source, err := rhiza.ConfigFromEnv()
	if err != nil {
		return rhiza.Config{}, err
	}
	if err := validateRhizaHAIdentity(source); err != nil {
		return rhiza.Config{}, err
	}
	dataDir, err := filepath.Abs(strings.TrimSpace(os.Getenv("ARTIFACT_RHIZA_DIR")))
	if err != nil {
		return rhiza.Config{}, errors.New("invalid Rhiza data directory")
	}
	durability, err := artifactRhizaDurability()
	if err != nil {
		return rhiza.Config{}, err
	}
	cfg := rhiza.Config{ClusterID: source.ClusterID, NodeID: source.NodeID, DataDir: dataDir, BindAddr: source.BindAddr, PeerAddr: source.PeerAddr, AdminToken: source.AdminToken, PeerToken: source.PeerToken, Members: source.Members, EnableReconfiguration: source.EnableReconfiguration, Learner: source.Learner, ObjStoreDurability: durability, ObjStoreSyncInterval: source.ObjStoreSyncInterval, ObjStoreBatchDelay: source.ObjStoreBatchDelay, CheckpointInterval: source.CheckpointInterval, CheckpointTailBytes: source.CheckpointTailBytes, MaxWALBytes: source.MaxWALBytes}
	if err := applyRhizaObjectConfigFile(&cfg, strings.TrimSpace(os.Getenv(rhizaObjectConfigEnv))); err != nil {
		return rhiza.Config{}, err
	}
	if strings.Trim(cfg.ObjStorePrefix, "/") == "" {
		return rhiza.Config{}, errors.New("Rhiza archive requires a dedicated object prefix")
	}
	return cfg, nil
}

func validateRhizaHAIdentity(cfg rhiza.Config) error {
	if strings.TrimSpace(cfg.ClusterID) == "" || strings.TrimSpace(cfg.NodeID) == "" {
		return errors.New("Rhiza cluster and node IDs are required")
	}
	if len(cfg.Members) != 3 {
		return errors.New("cluster mode requires exactly three voters")
	}
	if cfg.PeerToken == "" || cfg.AdminToken == "" || cfg.PeerToken == cfg.AdminToken {
		return errors.New("cluster mode requires distinct peer and admin tokens")
	}
	if _, _, err := net.SplitHostPort(cfg.PeerAddr); err != nil {
		return errors.New("RHIZA_PEER_ADDR must be a bind address")
	}
	seenIDs := map[string]bool{}
	seenPeers := map[string]bool{}
	found := false
	for _, member := range cfg.Members {
		id := string(member.ID)
		u, err := url.Parse(member.PeerURL)
		if id == "" || seenIDs[id] || err != nil || u.Scheme != "quic" || u.Hostname() == "" || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || seenPeers[member.PeerURL] || member.PublicKey == (rhiza.PublicKey{}) {
			return errors.New("invalid Rhiza cluster membership")
		}
		seenIDs[id], seenPeers[member.PeerURL] = true, true
		if id == cfg.NodeID {
			found = true
			if member.PublicKey != rhiza.PeerPublicKey(cfg.ClusterID, cfg.NodeID, cfg.PeerToken) {
				return errors.New("Rhiza peer identity does not match membership")
			}
		}
	}
	if !found {
		return errors.New("Rhiza node is not a cluster member")
	}
	return nil
}

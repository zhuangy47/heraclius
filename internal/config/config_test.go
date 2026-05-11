package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestValidate_ValidCoordinator(t *testing.T) {
	cfg := validCoordinatorConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
}

func TestValidate_ValidShard(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.Role = RoleShard
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
}

func TestValidate_ZeroNodeID(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.NodeID = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for zero node ID")
	}
}

func TestValidate_EmptyClusterID(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.ClusterID = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for empty cluster ID")
	}
}

func TestValidate_InvalidRole(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.Role = "invalid"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for invalid role")
	}
}

func TestValidate_EmptyListenAddress(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.ListenAddress = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for empty listen address")
	}
}

func TestValidate_TooFewPeers(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.ClusterPeers = cfg.ClusterPeers[:3]
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for fewer than 4 peers")
	}
}

func TestValidate_ZeroShards(t *testing.T) {
	cfg := validCoordinatorConfig()
	cfg.NumShards = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for zero shards")
	}
}

func TestClusterNodeIDs(t *testing.T) {
	cfg := validCoordinatorConfig()
	ids := cfg.ClusterNodeIDs()
	if len(ids) != 4 {
		t.Fatalf("expected 4 node IDs, got %d", len(ids))
	}
	for i, id := range ids {
		expected := uint64(i + 1)
		if id != expected {
			t.Errorf("expected ID %d at index %d, got %d", expected, i, id)
		}
	}
}

func TestLoadNodeConfig(t *testing.T) {
	cfg := validCoordinatorConfig()
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}

	loaded, err := LoadNodeConfig(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if loaded.NodeID != cfg.NodeID {
		t.Errorf("NodeID: got %d, want %d", loaded.NodeID, cfg.NodeID)
	}
	if loaded.ClusterID != cfg.ClusterID {
		t.Errorf("ClusterID: got %s, want %s", loaded.ClusterID, cfg.ClusterID)
	}
	if loaded.Role != cfg.Role {
		t.Errorf("Role: got %s, want %s", loaded.Role, cfg.Role)
	}
	if len(loaded.ClusterPeers) != len(cfg.ClusterPeers) {
		t.Errorf("ClusterPeers: got %d, want %d", len(loaded.ClusterPeers), len(cfg.ClusterPeers))
	}
}

func TestLoadNodeConfig_FileNotFound(t *testing.T) {
	_, err := LoadNodeConfig("/nonexistent/config.json")
	if err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestLoadNodeConfig_InvalidJSON(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	os.WriteFile(path, []byte("not json"), 0644)

	_, err := LoadNodeConfig(path)
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestLoadPrivateKey(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "node.key")

	fakeKey := make([]byte, 64)
	for i := range fakeKey {
		fakeKey[i] = byte(i)
	}
	os.WriteFile(keyPath, fakeKey, 0600)

	cfg := &NodeConfig{PrivateKeyPath: keyPath}
	key, err := cfg.LoadPrivateKey()
	if err != nil {
		t.Fatalf("load private key: %v", err)
	}
	if len(key) != 64 {
		t.Fatalf("expected 64-byte key, got %d", len(key))
	}
}

func TestLoadPrivateKey_WrongSize(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "node.key")
	os.WriteFile(keyPath, []byte("too short"), 0600)

	cfg := &NodeConfig{PrivateKeyPath: keyPath}
	_, err := cfg.LoadPrivateKey()
	if err == nil {
		t.Fatal("expected error for wrong key size")
	}
}

func validCoordinatorConfig() *NodeConfig {
	peers := make([]Peer, 4)
	for i := range peers {
		peers[i] = Peer{
			NodeID:       uint64(i + 1),
			Address:      "127.0.0.1:9000",
			PublicKeyHex: "abcd",
		}
	}
	return &NodeConfig{
		NodeID:        1,
		ClusterID:     "coord-0",
		Role:          RoleCoordinator,
		ListenAddress: "0.0.0.0:9000",
		ClusterPeers:  peers,
		NumShards:     2,
	}
}

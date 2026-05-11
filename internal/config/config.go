package config

import (
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"os"

	"github.com/zhuangy47/heraclius/internal/fault"
)

type ClusterRole string

const (
	RoleCoordinator ClusterRole = "coordinator"
	RoleShard       ClusterRole = "shard"
)

type Peer struct {
	NodeID       uint64 `json:"node_id"`
	Address      string `json:"address"`
	PublicKeyHex string `json:"public_key_hex"`
	NoiseKeyHex  string `json:"noise_key_hex"`
}

type ClusterConfig struct {
	ClusterID string      `json:"cluster_id"`
	Role      ClusterRole `json:"role"`
	Peers     []Peer      `json:"peers"`
}

type NodeConfig struct {
	NodeID    uint64      `json:"node_id"`
	ClusterID string      `json:"cluster_id"`
	Role      ClusterRole `json:"role"`

	ListenAddress string `json:"listen_address"`

	PrivateKeyPath string `json:"private_key_path"`

	ClusterPeers []Peer `json:"cluster_peers"`

	CoordinatorClusters []ClusterConfig `json:"coordinator_clusters,omitempty"`
	ShardClusters       []ClusterConfig `json:"shard_clusters,omitempty"`

	NumShards int `json:"num_shards"`

	Faults *fault.Profile `json:"faults,omitempty"`
}

func LoadNodeConfig(path string) (*NodeConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}
	var cfg NodeConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	return &cfg, nil
}

func (c *NodeConfig) Validate() error {
	if c.NodeID == 0 {
		return fmt.Errorf("node_id must be > 0")
	}
	if c.ClusterID == "" {
		return fmt.Errorf("cluster_id is required")
	}
	if c.Role != RoleCoordinator && c.Role != RoleShard {
		return fmt.Errorf("role must be %q or %q", RoleCoordinator, RoleShard)
	}
	if c.ListenAddress == "" {
		return fmt.Errorf("listen_address is required")
	}
	if len(c.ClusterPeers) < 4 {
		return fmt.Errorf("need at least 4 cluster peers (3f+1 with f=1)")
	}
	if c.NumShards < 1 {
		return fmt.Errorf("num_shards must be >= 1")
	}
	return nil
}

func (c *NodeConfig) ClusterNodeIDs() []uint64 {
	ids := make([]uint64, len(c.ClusterPeers))
	for i, p := range c.ClusterPeers {
		ids[i] = p.NodeID
	}
	return ids
}

func (c *NodeConfig) MaxFaults() int {
	return (len(c.ClusterPeers) - 1) / 3
}

func (c *NodeConfig) LoadPrivateKey() (ed25519.PrivateKey, error) {
	data, err := os.ReadFile(c.PrivateKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read private key: %w", err)
	}
	if len(data) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("invalid private key size: got %d, want %d", len(data), ed25519.PrivateKeySize)
	}
	return ed25519.PrivateKey(data), nil
}

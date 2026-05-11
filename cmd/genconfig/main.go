// generates per-node ed25519 + Noise keys, config.json, and topology.json
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/flynn/noise"
	"github.com/zhuangy47/heraclius/internal/config"
	"github.com/zhuangy47/heraclius/internal/crypto"
)

type nodeIdentity struct {
	NodeID      uint64
	ClusterID   string
	Role        config.ClusterRole
	Ed25519Pub  ed25519.PublicKey
	Ed25519Priv ed25519.PrivateKey
	NoiseKey    noise.DHKey
	Address     string
}

func main() {
	numCoord := flag.Int("coordinators", 1, "number of coordinator clusters")
	numShards := flag.Int("shards", 1, "number of shard clusters")
	nodesPerCluster := flag.Int("nodes-per-cluster", 4, "nodes per BFT cluster (must be >= 4 for f=1)")
	outDir := flag.String("out", "./configs", "output directory for configs and keys")
	basePort := flag.Int("base-port", 9000, "starting port number (increments per node)")
	hostPattern := flag.String("host", "127.0.0.1", "host address pattern")
	useDocker := flag.Bool("docker", false, "use Docker Compose container names (e.g., coord-0-node-1:9000)")
	hostsFlag := flag.String("hosts", "", "comma-separated list of hostnames/IPs, one per node in globalNodeID order; all nodes use -base-port")
	keyPath := flag.String("key-path", "/opt/heraclius/node.key", "path to the ed25519 private key on the deployed node")
	flag.Parse()

	totalNodes := (*numCoord + *numShards) * *nodesPerCluster
	var hostList []string
	if *hostsFlag != "" {
		for _, h := range strings.Split(*hostsFlag, ",") {
			hostList = append(hostList, strings.TrimSpace(h))
		}
		if len(hostList) < totalNodes {
			log.Fatalf("-hosts needs %d entries, got %d", totalNodes, len(hostList))
		}
	}

	if *nodesPerCluster < 4 {
		log.Fatal("nodes-per-cluster must be >= 4 (3f+1 with f=1)")
	}

	if err := os.MkdirAll(*outDir, 0755); err != nil {
		log.Fatalf("create output dir: %v", err)
	}

	var allNodes []nodeIdentity
	port := *basePort
	globalNodeID := uint64(1)

	coordClusters := make([]clusterInfo, *numCoord)
	for c := 0; c < *numCoord; c++ {
		clusterID := fmt.Sprintf("coord-%d", c)
		ci := clusterInfo{ClusterID: clusterID, Role: config.RoleCoordinator}

		for n := 0; n < *nodesPerCluster; n++ {
			addr := pickAddress(hostList, *useDocker, *hostPattern, clusterID, port, *basePort, globalNodeID)
			ni := generateNode(globalNodeID, clusterID, config.RoleCoordinator, addr)
			ci.Nodes = append(ci.Nodes, ni)
			allNodes = append(allNodes, ni)
			globalNodeID++
			port++
		}
		coordClusters[c] = ci
	}

	shardClusters := make([]clusterInfo, *numShards)
	for s := 0; s < *numShards; s++ {
		clusterID := fmt.Sprintf("shard-%d", s)
		ci := clusterInfo{ClusterID: clusterID, Role: config.RoleShard}

		for n := 0; n < *nodesPerCluster; n++ {
			addr := pickAddress(hostList, *useDocker, *hostPattern, clusterID, port, *basePort, globalNodeID)
			ni := generateNode(globalNodeID, clusterID, config.RoleShard, addr)
			ci.Nodes = append(ci.Nodes, ni)
			allNodes = append(allNodes, ni)
			globalNodeID++
			port++
		}
		shardClusters[s] = ci
	}

	shardClusterConfigs := make([]config.ClusterConfig, len(shardClusters))
	for i, sc := range shardClusters {
		shardClusterConfigs[i] = sc.toClusterConfig()
	}
	coordClusterConfigs := make([]config.ClusterConfig, len(coordClusters))
	for i, cc := range coordClusters {
		coordClusterConfigs[i] = cc.toClusterConfig()
	}

	for _, ni := range allNodes {
		nodeDir := filepath.Join(*outDir, ni.ClusterID, fmt.Sprintf("node-%d", ni.NodeID))
		if err := os.MkdirAll(nodeDir, 0755); err != nil {
			log.Fatalf("mkdir %s: %v", nodeDir, err)
		}

		privKeyPath := filepath.Join(nodeDir, "node.key")
		if err := crypto.SavePrivateKey(privKeyPath, ni.Ed25519Priv); err != nil {
			log.Fatalf("save ed25519 key for node %d: %v", ni.NodeID, err)
		}

		noiseKeyPath := filepath.Join(nodeDir, "node.key.noise")
		if err := os.WriteFile(noiseKeyPath, ni.NoiseKey.Private, 0600); err != nil {
			log.Fatalf("save noise key for node %d: %v", ni.NodeID, err)
		}

		var clusterPeers []config.Peer
		for _, ci := range append(coordClusters, shardClusters...) {
			if ci.ClusterID == ni.ClusterID {
				for _, peer := range ci.Nodes {
					clusterPeers = append(clusterPeers, config.Peer{
						NodeID:       peer.NodeID,
						Address:      peer.Address,
						PublicKeyHex: crypto.PublicKeyToHex(peer.Ed25519Pub),
						NoiseKeyHex:  hex.EncodeToString(peer.NoiseKey.Public),
					})
				}
			}
		}

		nodeCfg := config.NodeConfig{
			NodeID:         ni.NodeID,
			ClusterID:      ni.ClusterID,
			Role:           ni.Role,
			ListenAddress:  ni.Address,
			PrivateKeyPath: *keyPath,
			ClusterPeers:   clusterPeers,
			NumShards:      *numShards,
		}

		if ni.Role == config.RoleCoordinator {
			nodeCfg.ShardClusters = shardClusterConfigs
		} else {
			nodeCfg.CoordinatorClusters = coordClusterConfigs
		}

		cfgPath := filepath.Join(nodeDir, "config.json")
		cfgData, err := json.MarshalIndent(nodeCfg, "", "  ")
		if err != nil {
			log.Fatalf("marshal config for node %d: %v", ni.NodeID, err)
		}
		if err := os.WriteFile(cfgPath, cfgData, 0644); err != nil {
			log.Fatalf("write config for node %d: %v", ni.NodeID, err)
		}
	}

	topo := topology{
		CoordinatorClusters: coordClusters,
		ShardClusters:       shardClusters,
		TotalNodes:          len(allNodes),
	}
	topoData, _ := json.MarshalIndent(topo, "", "  ")
	topoPath := filepath.Join(*outDir, "topology.json")
	os.WriteFile(topoPath, topoData, 0644)

	fmt.Printf("Generated %d nodes across %d clusters\n", len(allNodes), *numCoord+*numShards)
	fmt.Printf("  Coordinator clusters: %d (%d nodes each)\n", *numCoord, *nodesPerCluster)
	fmt.Printf("  Shard clusters:       %d (%d nodes each)\n", *numShards, *nodesPerCluster)
	fmt.Printf("  Output directory:     %s\n", *outDir)
	fmt.Printf("  Topology:             %s\n", topoPath)
}

func generateNode(nodeID uint64, clusterID string, role config.ClusterRole, address string) nodeIdentity {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		log.Fatalf("generate ed25519 key: %v", err)
	}
	noiseKey, err := noise.DH25519.GenerateKeypair(rand.Reader)
	if err != nil {
		log.Fatalf("generate noise key: %v", err)
	}
	return nodeIdentity{
		NodeID:      nodeID,
		ClusterID:   clusterID,
		Role:        role,
		Ed25519Pub:  pub,
		Ed25519Priv: priv,
		NoiseKey:    noiseKey,
		Address:     address,
	}
}

func pickAddress(hostList []string, docker bool, hostPattern, clusterID string, port, basePort int, globalNodeID uint64) string {
	if len(hostList) > 0 {
		return fmt.Sprintf("%s:%d", hostList[globalNodeID-1], basePort)
	}
	return nodeAddress(docker, hostPattern, clusterID, port, globalNodeID)
}

func nodeAddress(docker bool, hostPattern, clusterID string, port int, globalNodeID uint64) string {
	if docker {
		return fmt.Sprintf("%s-node-%d:9000", clusterID, globalNodeID)
	}
	return fmt.Sprintf("%s:%d", hostPattern, port)
}

type clusterInfo struct {
	ClusterID string             `json:"cluster_id"`
	Role      config.ClusterRole `json:"role"`
	Nodes     []nodeIdentity     `json:"nodes"`
}

func (ci clusterInfo) toClusterConfig() config.ClusterConfig {
	peers := make([]config.Peer, len(ci.Nodes))
	for i, n := range ci.Nodes {
		peers[i] = config.Peer{
			NodeID:       n.NodeID,
			Address:      n.Address,
			PublicKeyHex: crypto.PublicKeyToHex(n.Ed25519Pub),
			NoiseKeyHex:  hex.EncodeToString(n.NoiseKey.Public),
		}
	}
	return config.ClusterConfig{
		ClusterID: ci.ClusterID,
		Role:      ci.Role,
		Peers:     peers,
	}
}

type topology struct {
	CoordinatorClusters []clusterInfo `json:"coordinator_clusters"`
	ShardClusters       []clusterInfo `json:"shard_clusters"`
	TotalNodes          int           `json:"total_nodes"`
}

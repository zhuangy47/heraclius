package main

import (
	"crypto/ed25519"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/flynn/noise"
	"github.com/zhuangy47/heraclius/internal/bft"
	"github.com/zhuangy47/heraclius/internal/config"
	"github.com/zhuangy47/heraclius/internal/coordinator"
	"github.com/zhuangy47/heraclius/internal/crypto"
	"github.com/zhuangy47/heraclius/internal/decision"
	"github.com/zhuangy47/heraclius/internal/fault"
	"github.com/zhuangy47/heraclius/internal/network"
	"github.com/zhuangy47/heraclius/internal/shard"
	"golang.org/x/crypto/curve25519"
)

func main() {
	configPath := flag.String("config", "", "path to node configuration JSON file")
	genKeys := flag.Bool("generate-keys", false, "generate ed25519 key pair and exit")
	keyOutDir := flag.String("out", ".", "output directory for generated keys")
	peerConns := flag.Int("peer-conns", 8, "parallel Noise pipes per outbound peer; fans out around per-connection encrypt mutex")
	flag.Parse()

	if *genKeys {
		generateKeys(*keyOutDir)
		return
	}

	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "usage: heraclius -config <config.json>")
		os.Exit(1)
	}

	cfg, err := config.LoadNodeConfig(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid config: %v", err)
	}

	privKey, err := cfg.LoadPrivateKey()
	if err != nil {
		log.Fatalf("load private key: %v", err)
	}

	peerKeys := make(map[uint64]ed25519.PublicKey)
	peerAddrs := make(map[uint64]string)
	for _, peer := range cfg.ClusterPeers {
		pub, err := crypto.PublicKeyFromHex(peer.PublicKeyHex)
		if err != nil {
			log.Fatalf("parse public key for node %d: %v", peer.NodeID, err)
		}
		peerKeys[peer.NodeID] = pub
		peerAddrs[peer.NodeID] = peer.Address
	}

	allNodeIDs := cfg.ClusterNodeIDs()

	noiseKeyPath := cfg.PrivateKeyPath + ".noise"
	noiseKey, err := loadOrGenerateNoiseKey(noiseKeyPath)
	if err != nil {
		log.Fatalf("noise key: %v", err)
	}
	log.Printf("noise public key: %x", noiseKey.Public)

	noiseKeyToNodeID := buildNoiseKeyMap(cfg)

	var (
		coord     *coordinator.Coordinator
		sh        *shard.Shard
		transport *network.Transport
	)

	handler := func(peerNoiseKey []byte, msg network.Message) {
		switch msg.Type {
		case network.MsgBFTConsensus, network.MsgBFTTransaction:
			senderID := noiseKeyToNodeID[string(peerNoiseKey)]
			if senderID == 0 {
				log.Printf("unknown peer noise key: %x", peerNoiseKey)
				return
			}
			switch cfg.Role {
			case config.RoleCoordinator:
				if coord != nil && coord.Node != nil {
					_ = coord.Node.HandleNetworkMessage(senderID, msg)
				}
			case config.RoleShard:
				if sh != nil && sh.Node != nil {
					_ = sh.Node.HandleNetworkMessage(senderID, msg)
				}
			}

		case network.MsgBFTConsensusR3, network.MsgBFTTransactionR3:
			senderID := noiseKeyToNodeID[string(peerNoiseKey)]
			if senderID == 0 {
				log.Printf("unknown peer noise key: %x", peerNoiseKey)
				return
			}
			if coord != nil && coord.NodeR3 != nil {
				_ = coord.NodeR3.HandleNetworkMessage(senderID, msg)
			}

		case network.MsgClientRequest:
			if coord != nil {
				handleClientRequest(coord, transport, peerNoiseKey, msg.Payload)
			}

		case network.MsgCompactDecision:
			handleCompactDecision(coord, sh, cfg.Role, msg.Payload)

		case network.MsgClientResponse:
			// handled by client library
		case network.MsgClearStore:
			switch cfg.Role {
			case config.RoleCoordinator:
				if coord != nil {
					coord.ForwardClearToShards()
				}
			case config.RoleShard:
				if sh != nil {
					sh.ClearKV()
				}
			}
		}
	}

	injector := fault.NewInjector(cfg.Faults)
	if injector != nil {
		log.Printf("byzantine fault injection enabled: %d rules", len(cfg.Faults.Rules))
		for _, r := range cfg.Faults.Rules {
			log.Printf("  rule: %s", r)
		}
	}

	transport = network.NewTransport(noiseKey, handler)
	transport.Injector = injector
	if err := transport.Listen(cfg.ListenAddress); err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer transport.Close()

	var dialTargets []string
	for _, peer := range cfg.ClusterPeers {
		if peer.NodeID == cfg.NodeID {
			continue
		}
		dialTargets = append(dialTargets, peer.Address)
	}
	for _, cluster := range cfg.ShardClusters {
		if len(cluster.Peers) > 0 {
			dialTargets = append(dialTargets, cluster.Peers[0].Address)
		}
	}
	for _, cluster := range cfg.CoordinatorClusters {
		if len(cluster.Peers) > 0 {
			dialTargets = append(dialTargets, cluster.Peers[0].Address)
		}
	}

	go retryDials(transport, dialTargets, *peerConns)

	switch cfg.Role {
	case config.RoleCoordinator:
		shardAddrs := buildRemoteClusterAddresses(cfg.ShardClusters)
		remoteKeys := buildCoordinatorRemoteKeys(cfg.ShardClusters)
		coordCfg := coordinator.CoordinatorConfig{
			ClusterID:             cfg.ClusterID,
			NodeID:                cfg.NodeID,
			NumShards:             cfg.NumShards,
			PrivKey:               privKey,
			PeerKeys:              peerKeys,
			PeerAddresses:         peerAddrs,
			AllNodeIDs:            allNodeIDs,
			Transport:             transport,
			ShardClusterAddresses: shardAddrs,
			RemoteClusterKeys:     remoteKeys,
			Injector:              injector,
		}
		coord, err = coordinator.New(coordCfg)
		if err != nil {
			log.Fatalf("create coordinator: %v", err)
		}
		if err := coord.Start(); err != nil {
			log.Fatalf("start coordinator: %v", err)
		}
		defer coord.Stop()
		log.Printf("coordinator node %d started (cluster %s)", cfg.NodeID, cfg.ClusterID)

	case config.RoleShard:
		coordAddrs := buildRemoteClusterAddresses(cfg.CoordinatorClusters)
		remoteKeys := buildShardRemoteKeys(cfg.CoordinatorClusters)
		shardCfg := shard.ShardConfig{
			ClusterID:                   cfg.ClusterID,
			NodeID:                      cfg.NodeID,
			PrivKey:                     privKey,
			PeerKeys:                    peerKeys,
			PeerAddresses:               peerAddrs,
			AllNodeIDs:                  allNodeIDs,
			Transport:                   transport,
			CoordinatorClusterAddresses: coordAddrs,
			RemoteClusterKeys:           remoteKeys,
			Injector:                    injector,
		}
		sh, err = shard.New(shardCfg)
		if err != nil {
			log.Fatalf("create shard: %v", err)
		}
		if err := sh.Start(); err != nil {
			log.Fatalf("start shard: %v", err)
		}
		defer sh.Stop()
		log.Printf("shard node %d started (cluster %s)", cfg.NodeID, cfg.ClusterID)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("shutting down")
}

func retryDials(transport *network.Transport, addrs []string, conns int) {
	if conns < 1 {
		conns = 1
	}
	pending := make(map[string]struct{}, len(addrs))
	for _, a := range addrs {
		pending[a] = struct{}{}
	}
	backoff := 250 * time.Millisecond
	for len(pending) > 0 {
		for addr := range pending {
			if err := transport.ConnectN(addr, conns); err == nil {
				delete(pending, addr)
			}
		}
		if len(pending) == 0 {
			return
		}
		time.Sleep(backoff)
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func generateKeys(outDir string) {
	pub, priv, err := crypto.GenerateKeyPair()
	if err != nil {
		log.Fatalf("generate key pair: %v", err)
	}

	privPath := filepath.Join(outDir, "node.key")
	if err := crypto.SavePrivateKey(privPath, priv); err != nil {
		log.Fatalf("save private key: %v", err)
	}

	pubHex := crypto.PublicKeyToHex(pub)
	fmt.Printf("public key (hex): %s\n", pubHex)
	fmt.Printf("private key written to: %s\n", privPath)
}

func handleClientRequest(coord *coordinator.Coordinator, transport *network.Transport, clientKey []byte, payload []byte) {
	reqID, err := decision.PeekRequestID(payload)
	if err != nil {
		log.Printf("bad client request: %v", err)
		return
	}

	// transport reuses its receive buffer; copy before handing to a goroutine
	payloadCopy := make([]byte, len(payload))
	copy(payloadCopy, payload)
	peerKey := make([]byte, len(clientKey))
	copy(peerKey, clientKey)

	go func() {
		resp, err := coord.SubmitClientRequest(reqID, payloadCopy)
		if err != nil {
			log.Printf("submit client request %s: %v", reqID, err)
			return
		}

		respData, err := resp.Serialize()
		if err != nil {
			log.Printf("serialize response for request %s: %v", reqID, err)
			return
		}

		if err := transport.SendToPeerKey(peerKey, network.Message{
			Type:    network.MsgClientResponse,
			Payload: respData,
		}); err != nil {
			log.Printf("send response to client for request %s: %v", reqID, err)
		}
	}()
}

func handleCompactDecision(coord *coordinator.Coordinator, sh *shard.Shard, role config.ClusterRole, payload []byte) {
	cd, err := decision.DeserializeCompactDecision(payload)
	if err != nil {
		log.Printf("bad compact decision: %v", err)
		return
	}

	switch role {
	case config.RoleShard:
		if sh != nil {
			if err := sh.SubmitCompactDecision(cd); err != nil {
				log.Printf("submit compact decision to shard: %v", err)
			}
		}
	case config.RoleCoordinator:
		if coord != nil {
			if err := coord.SubmitShardResponse(cd); err != nil {
				log.Printf("submit shard response to coordinator: %v", err)
			}
		}
	}
}

func buildRemoteClusterAddresses(clusters []config.ClusterConfig) map[string][]string {
	addrs := make(map[string][]string, len(clusters))
	for _, c := range clusters {
		nodeAddrs := make([]string, 0, len(c.Peers))
		for _, p := range c.Peers {
			nodeAddrs = append(nodeAddrs, p.Address)
		}
		addrs[c.ClusterID] = nodeAddrs
	}
	return addrs
}

func buildCoordinatorRemoteKeys(clusters []config.ClusterConfig) map[string]coordinator.ClusterKeyInfo {
	result := make(map[string]coordinator.ClusterKeyInfo)
	for _, c := range clusters {
		keys := make(map[uint64]ed25519.PublicKey)
		for _, p := range c.Peers {
			pub, err := crypto.PublicKeyFromHex(p.PublicKeyHex)
			if err != nil {
				log.Fatalf("parse public key for node %d in cluster %s: %v", p.NodeID, c.ClusterID, err)
			}
			keys[p.NodeID] = pub
		}
		result[c.ClusterID] = coordinator.ClusterKeyInfo{
			PublicKeys:  keys,
			ClusterSize: len(c.Peers),
		}
	}
	return result
}

func buildShardRemoteKeys(clusters []config.ClusterConfig) map[string]shard.ClusterKeyInfo {
	result := make(map[string]shard.ClusterKeyInfo)
	for _, c := range clusters {
		keys := make(map[uint64]ed25519.PublicKey)
		for _, p := range c.Peers {
			pub, err := crypto.PublicKeyFromHex(p.PublicKeyHex)
			if err != nil {
				log.Fatalf("parse public key for node %d in cluster %s: %v", p.NodeID, c.ClusterID, err)
			}
			keys[p.NodeID] = pub
		}
		result[c.ClusterID] = shard.ClusterKeyInfo{
			PublicKeys:  keys,
			ClusterSize: len(c.Peers),
		}
	}
	return result
}

func buildNoiseKeyMap(cfg *config.NodeConfig) map[string]uint64 {
	m := make(map[string]uint64)
	for _, peer := range cfg.ClusterPeers {
		if peer.NoiseKeyHex != "" {
			keyBytes, err := hex.DecodeString(peer.NoiseKeyHex)
			if err == nil {
				m[string(keyBytes)] = peer.NodeID
			}
		}
	}
	return m
}

func loadOrGenerateNoiseKey(path string) (noise.DHKey, error) {
	data, err := os.ReadFile(path)
	if err == nil && len(data) == 32 {
		var privBytes [32]byte
		copy(privBytes[:], data)
		pub, err := curve25519.X25519(privBytes[:], curve25519.Basepoint)
		if err != nil {
			return noise.DHKey{}, fmt.Errorf("derive noise public key: %w", err)
		}
		return noise.DHKey{Private: privBytes[:], Public: pub}, nil
	}

	key, err := network.GenerateStaticKey()
	if err != nil {
		return noise.DHKey{}, fmt.Errorf("generate noise key: %w", err)
	}

	if err := os.WriteFile(path, key.Private, 0600); err != nil {
		return noise.DHKey{}, fmt.Errorf("save noise key: %w", err)
	}

	return key, nil
}

var _ = bft.NewNode

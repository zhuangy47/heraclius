package bft

import (
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"time"

	"github.com/SmartBFT-Go/consensus/pkg/consensus"
	"github.com/SmartBFT-Go/consensus/pkg/types"
	"github.com/SmartBFT-Go/consensus/smartbftprotos"
	"github.com/golang/protobuf/proto"
	"github.com/zhuangy47/heraclius/internal/fault"
	"github.com/zhuangy47/heraclius/internal/network"
)

type Node struct {
	ID        uint64
	ClusterID string
	Consensus *consensus.Consensus

	transport *network.Transport
	logic     ClusterLogic
	comm      *Comm
	app       *Application
	logger    *Logger
}

type NodeConfig struct {
	NodeID    uint64
	ClusterID string
	PrivKey   ed25519.PrivateKey

	PeerKeys      map[uint64]ed25519.PublicKey
	PeerAddresses map[uint64]string
	AllNodeIDs    []uint64

	Transport *network.Transport
	Logic     ClusterLogic

	BFTConfig *types.Configuration

	// zero -> MsgBFTConsensus / MsgBFTTransaction. Use R3 variants for coord r3
	// so r1 and r3 traffic don't intermix
	ConsensusType   network.MessageType
	TransactionType network.MessageType

	Injector *fault.Injector
}

func NewNode(cfg NodeConfig) (*Node, error) {
	logger := &Logger{Prefix: fmt.Sprintf("node-%d/cluster-%s", cfg.NodeID, cfg.ClusterID)}

	comm := &Comm{
		Transport:       cfg.Transport,
		Logger:          logger,
		NodeAddresses:   cfg.PeerAddresses,
		NodeIDs:         cfg.AllNodeIDs,
		ConsensusType:   cfg.ConsensusType,
		TransactionType: cfg.TransactionType,
		Injector:        cfg.Injector,
	}

	signer := &Signer{
		NodeID:   cfg.NodeID,
		PrivKey:  cfg.PrivKey,
		Logic:    cfg.Logic,
		Injector: cfg.Injector,
	}

	verifier := &Verifier{
		Logic:      cfg.Logic,
		PublicKeys: cfg.PeerKeys,
		NodeID:     cfg.NodeID,
	}

	assembler := &Assembler{
		Logic:    cfg.Logic,
		Verifier: verifier,
	}

	inspector := &RequestInspector{
		Logic: cfg.Logic,
	}

	wal := &WAL{}
	sync := &Synchronizer{}
	memberNotifier := &MembershipNotifier{}

	app := NewApplication(cfg.Logic, cfg.AllNodeIDs, cfg.NodeID, sync)

	var bftConfig types.Configuration
	if cfg.BFTConfig != nil {
		bftConfig = *cfg.BFTConfig
	} else {
		bftConfig = types.DefaultConfig
		bftConfig.LeaderRotation = false
		bftConfig.DecisionsPerLeader = 0
		bftConfig.RequestForwardTimeout = 5 * time.Second
		bftConfig.RequestBatchMaxInterval = 20 * time.Millisecond
		bftConfig.RequestBatchMaxCount = 16384
		bftConfig.RequestBatchMaxBytes = 64 * 1024 * 1024
		bftConfig.RequestPoolSize = 262144
		bftConfig.IncomingMessageBufferSize = 8192
	}
	bftConfig.SelfID = cfg.NodeID

	c := &consensus.Consensus{
		Logger:             logger,
		WAL:                wal,
		Comm:               comm,
		Signer:             signer,
		Verifier:           verifier,
		Application:        app,
		Assembler:          assembler,
		RequestInspector:   inspector,
		Synchronizer:       sync,
		MembershipNotifier: memberNotifier,
		Metadata:           smartbftprotos.ViewMetadata{},
		LastProposal:       types.Proposal{},
		LastSignatures:     nil,
		Config:             bftConfig,
	}

	return &Node{
		ID:        cfg.NodeID,
		ClusterID: cfg.ClusterID,
		Consensus: c,
		transport: cfg.Transport,
		logic:     cfg.Logic,
		comm:      comm,
		app:       app,
		logger:    logger,
	}, nil
}

func (n *Node) Start() error {
	if err := n.Consensus.Start(); err != nil {
		return fmt.Errorf("start consensus: %w", err)
	}
	n.logger.Infof("BFT node started (id=%d, cluster=%s)", n.ID, n.ClusterID)
	return nil
}

func (n *Node) Stop() {
	n.Consensus.Stop()
	n.logger.Infof("BFT node stopped (id=%d, cluster=%s)", n.ID, n.ClusterID)
}

func (n *Node) SubmitRequest(request []byte) error {
	return n.Consensus.SubmitRequest(request)
}

func (n *Node) IsLeader() bool {
	return n.Consensus.GetLeaderID() == n.ID
}

func (n *Node) HandleMessage(senderID uint64, msg *smartbftprotos.Message) {
	n.Consensus.HandleMessage(senderID, msg)
}

func (n *Node) HandleRequest(senderID uint64, request []byte) {
	n.Consensus.HandleRequest(senderID, request)
}

// HandleNetworkMessage accepts both r1 (MsgBFTConsensus/Transaction) and r3 wire types
func (n *Node) HandleNetworkMessage(senderID uint64, msg network.Message) error {
	switch msg.Type {
	case network.MsgBFTConsensus, network.MsgBFTConsensusR3:
		var m smartbftprotos.Message
		if err := proto.Unmarshal(msg.Payload, &m); err != nil {
			return fmt.Errorf("unmarshal consensus message: %w", err)
		}
		n.HandleMessage(senderID, &m)
	case network.MsgBFTTransaction, network.MsgBFTTransactionR3:
		n.HandleRequest(senderID, msg.Payload)
	default:
		return fmt.Errorf("unexpected message type %d for BFT node", msg.Type)
	}
	return nil
}

func SerializeRequests(requests [][]byte) ([]byte, error) {
	return json.Marshal(requests)
}

func DeserializeRequests(data []byte) ([][]byte, error) {
	var requests [][]byte
	if err := json.Unmarshal(data, &requests); err != nil {
		return nil, err
	}
	return requests, nil
}

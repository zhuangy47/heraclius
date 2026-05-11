package bft

import (
	"crypto/ed25519"
	"fmt"
	"log"
	"sync"
	"sync/atomic"

	"github.com/SmartBFT-Go/consensus/pkg/types"
	"github.com/SmartBFT-Go/consensus/smartbftprotos"
	"github.com/golang/protobuf/proto"
	"github.com/zhuangy47/heraclius/internal/fault"
	"github.com/zhuangy47/heraclius/internal/network"
)

// ClusterLogic is the coordinator/shard behaviour that runs on top of BFT
type ClusterLogic interface {
	AssemblePayload(requests [][]byte) ([]byte, error)
	VerifyPayload(payload []byte) error
	ProposalDigest(payload []byte) [32]byte
	Deliver(seqNum uint64, payload []byte, signatures []types.Signature)
	InspectRequest(req []byte) (clientID, requestID string)
	RequestsFromPayload(payload []byte) []types.RequestInfo
}

type Comm struct {
	Transport     *network.Transport
	Logger        *Logger
	NodeAddresses map[uint64]string
	NodeIDs       []uint64

	// zero values fall back to MsgBFTConsensus / MsgBFTTransaction
	ConsensusType   network.MessageType
	TransactionType network.MessageType

	Injector *fault.Injector
}

func (c *Comm) SendConsensus(targetID uint64, m *smartbftprotos.Message) {
	addr, ok := c.NodeAddresses[targetID]
	if !ok {
		return
	}

	if c.Injector != nil {
		m = c.Injector.TamperConsensus(targetID, m)
		if m == nil {
			return
		}
	}

	data, err := proto.Marshal(m)
	if err != nil {
		c.Logger.Errorf("marshal consensus message for node %d: %v", targetID, err)
		return
	}
	msgType := c.ConsensusType
	if msgType == 0 {
		msgType = network.MsgBFTConsensus
	}
	if err := c.Transport.Send(addr, network.Message{
		Type:    msgType,
		Payload: data,
	}); err != nil {
		c.Logger.Errorf("send consensus message to node %d: %v", targetID, err)
	}
}

func (c *Comm) SendTransaction(targetID uint64, request []byte) {
	addr, ok := c.NodeAddresses[targetID]
	if !ok {
		return
	}
	msgType := c.TransactionType
	if msgType == 0 {
		msgType = network.MsgBFTTransaction
	}
	if err := c.Transport.Send(addr, network.Message{
		Type:    msgType,
		Payload: request,
	}); err != nil {
		c.Logger.Errorf("send transaction to node %d: %v", targetID, err)
	}
}

func (c *Comm) Nodes() []uint64 {
	return c.NodeIDs
}

type Assembler struct {
	Logic    ClusterLogic
	Verifier *Verifier
}

func (a *Assembler) AssembleProposal(metadata []byte, requests [][]byte) types.Proposal {
	payload, err := a.Logic.AssemblePayload(requests)
	if err != nil {
		log.Printf("[assembler] AssemblePayload failed: %v", err)
		payload = []byte(`{"error":"assembly failed"}`)
	}

	// VerificationSequence must match the Verifier's; static membership => 0
	var verSeq uint64
	if a.Verifier != nil {
		verSeq = a.Verifier.VerificationSequence()
	}

	return types.Proposal{
		Header:               metadata,
		Payload:              payload,
		Metadata:             metadata,
		VerificationSequence: int64(verSeq),
	}
}

type Signer struct {
	NodeID  uint64
	PrivKey ed25519.PrivateKey
	Logic   ClusterLogic

	Injector *fault.Injector
}

func (s *Signer) Sign(msg []byte) []byte {
	sig := ed25519.Sign(s.PrivKey, msg)
	if s.Injector != nil {
		sig = s.Injector.TamperSignature(sig)
	}
	return sig
}

func (s *Signer) SignProposal(proposal types.Proposal, auxiliaryInput []byte) *types.Signature {
	digest := s.Logic.ProposalDigest(proposal.Payload)
	if s.Injector != nil {
		digest = s.Injector.TamperDigest(digest)
	}
	sig := ed25519.Sign(s.PrivKey, digest[:])
	if s.Injector != nil {
		sig = s.Injector.TamperSignature(sig)
	}
	// Msg = [32B digest | ViewMetadata]; digest is what was signed
	msg := make([]byte, 32+len(proposal.Metadata))
	copy(msg[:32], digest[:])
	copy(msg[32:], proposal.Metadata)
	return &types.Signature{
		ID:    s.NodeID,
		Value: sig,
		Msg:   msg,
	}
}

type Verifier struct {
	Logic      ClusterLogic
	PublicKeys map[uint64]ed25519.PublicKey
	NodeID     uint64
	seq        atomic.Uint64
}

func (v *Verifier) VerifyProposal(proposal types.Proposal) ([]types.RequestInfo, error) {
	if err := v.Logic.VerifyPayload(proposal.Payload); err != nil {
		return nil, fmt.Errorf("payload verification failed: %w", err)
	}
	infos := v.Logic.RequestsFromPayload(proposal.Payload)
	return infos, nil
}

func (v *Verifier) VerifyRequest(rawRequest []byte) (types.RequestInfo, error) {
	clientID, reqID := v.Logic.InspectRequest(rawRequest)
	return types.RequestInfo{ClientID: clientID, ID: reqID}, nil
}

func (v *Verifier) VerifyConsenterSig(sig types.Signature, proposal types.Proposal) ([]byte, error) {
	pubKey, ok := v.PublicKeys[sig.ID]
	if !ok {
		return nil, fmt.Errorf("unknown node %d", sig.ID)
	}
	digest := v.Logic.ProposalDigest(proposal.Payload)
	if !ed25519.Verify(pubKey, digest[:], sig.Value) {
		return nil, fmt.Errorf("invalid signature from node %d", sig.ID)
	}
	if len(sig.Msg) > 32 {
		return sig.Msg[32:], nil
	}
	return nil, nil
}

func (v *Verifier) VerifySignature(sig types.Signature) error {
	pubKey, ok := v.PublicKeys[sig.ID]
	if !ok {
		return fmt.Errorf("unknown node %d", sig.ID)
	}
	if !ed25519.Verify(pubKey, sig.Msg, sig.Value) {
		return fmt.Errorf("invalid signature from node %d", sig.ID)
	}
	return nil
}

func (v *Verifier) VerificationSequence() uint64 {
	return v.seq.Load()
}

func (v *Verifier) RequestsFromProposal(proposal types.Proposal) []types.RequestInfo {
	return v.Logic.RequestsFromPayload(proposal.Payload)
}

func (v *Verifier) AuxiliaryData(msg []byte) []byte {
	return nil
}

type WAL struct {
	mu      sync.Mutex
	entries [][]byte
}

func (w *WAL) Append(entry []byte, truncate bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if truncate {
		w.entries = nil
	}
	w.entries = append(w.entries, entry)
	return nil
}

type RequestInspector struct {
	Logic ClusterLogic
}

func (ri *RequestInspector) RequestID(req []byte) types.RequestInfo {
	clientID, reqID := ri.Logic.InspectRequest(req)
	return types.RequestInfo{ClientID: clientID, ID: reqID}
}

type Synchronizer struct {
	mu           sync.Mutex
	LastDecision types.Decision
}

// Sync returns local state — no peer fetch since we don't test crash-faults directly
func (s *Synchronizer) Sync() types.SyncResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return types.SyncResponse{
		Latest: s.LastDecision,
		Reconfig: types.ReconfigSync{
			InReplicatedDecisions: false,
		},
	}
}

func (s *Synchronizer) UpdateLastDecision(proposal types.Proposal, signatures []types.Signature) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastDecision = types.Decision{
		Proposal:   proposal,
		Signatures: signatures,
	}
}

type Application struct {
	Logic     ClusterLogic
	Sync      *Synchronizer
	NodeIDs   []uint64
	SelfID    uint64
	SeqNum    atomic.Uint64
	delivered chan struct{}
}

func NewApplication(logic ClusterLogic, nodeIDs []uint64, selfID uint64, sync *Synchronizer) *Application {
	return &Application{
		Logic:     logic,
		Sync:      sync,
		NodeIDs:   nodeIDs,
		SelfID:    selfID,
		delivered: make(chan struct{}, 1),
	}
}

func (a *Application) Deliver(proposal types.Proposal, signatures []types.Signature) types.Reconfig {
	seq := a.SeqNum.Add(1)
	a.Sync.UpdateLastDecision(proposal, signatures)
	a.Logic.Deliver(seq, proposal.Payload, signatures)

	select {
	case a.delivered <- struct{}{}:
	default:
	}

	return types.Reconfig{
		InLatestDecision: false,
		CurrentNodes:     a.NodeIDs,
		CurrentConfig: types.Configuration{
			SelfID: a.SelfID,
		},
	}
}

type MembershipNotifier struct{}

// MembershipChange: Heraclius uses static membership
func (m *MembershipNotifier) MembershipChange() bool {
	return false
}

type Logger struct {
	Prefix string
}

func (l *Logger) Debugf(format string, args ...interface{}) {
}

func (l *Logger) Infof(format string, args ...interface{}) {
	fmt.Printf("[%s INFO] %s\n", l.Prefix, fmt.Sprintf(format, args...))
}

func (l *Logger) Errorf(format string, args ...interface{}) {
	fmt.Printf("[%s ERROR] %s\n", l.Prefix, fmt.Sprintf(format, args...))
}

func (l *Logger) Warnf(format string, args ...interface{}) {
	fmt.Printf("[%s WARN] %s\n", l.Prefix, fmt.Sprintf(format, args...))
}

func (l *Logger) Panicf(format string, args ...interface{}) {
	panic(fmt.Sprintf("[%s PANIC] %s", l.Prefix, fmt.Sprintf(format, args...)))
}

// r1: batch client reqs, decide, dispatch to shards
// r3: receive shard responses, decide, forward to clients
package coordinator

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SmartBFT-Go/consensus/pkg/types"
	"github.com/zhuangy47/heraclius/internal/bft"
	"github.com/zhuangy47/heraclius/internal/crypto"
	"github.com/zhuangy47/heraclius/internal/decision"
	"github.com/zhuangy47/heraclius/internal/fault"
	"github.com/zhuangy47/heraclius/internal/network"
)

type ClusterKeyInfo struct {
	PublicKeys  map[uint64]ed25519.PublicKey
	ClusterSize int
}

type Coordinator struct {
	ClusterID string
	NodeID    uint64
	NumShards int
	PrivKey   ed25519.PrivateKey

	// separate r1/r3 nodes so client requests can't FIFO-starve shard responses
	Node   *bft.Node
	NodeR3 *bft.Node

	Transport *network.Transport

	ShardClusterAddresses map[string][]string

	PeerPublicKeys map[uint64]ed25519.PublicKey

	RemoteClusterKeys map[string]ClusterKeyInfo

	// sync.Map: hundreds of thousands of concurrent submit/deliver pairs
	pendingClients sync.Map

	lastDeliverTime atomic.Int64
	r3Count         atomic.Int64

	digestCache atomic.Pointer[proposalDigestEntry]
}

type proposalDigestEntry struct {
	payloadHash [32]byte
	digest      [32]byte
}

type CoordinatorConfig struct {
	ClusterID             string
	NodeID                uint64
	NumShards             int
	PrivKey               ed25519.PrivateKey
	PeerKeys              map[uint64]ed25519.PublicKey
	PeerAddresses         map[uint64]string
	AllNodeIDs            []uint64
	Transport             *network.Transport
	ShardClusterAddresses map[string][]string
	RemoteClusterKeys     map[string]ClusterKeyInfo

	Injector *fault.Injector
}

func New(cfg CoordinatorConfig) (*Coordinator, error) {
	remoteKeys := cfg.RemoteClusterKeys
	if remoteKeys == nil {
		remoteKeys = make(map[string]ClusterKeyInfo)
	}

	c := &Coordinator{
		ClusterID:             cfg.ClusterID,
		NodeID:                cfg.NodeID,
		NumShards:             cfg.NumShards,
		PrivKey:               cfg.PrivKey,
		Transport:             cfg.Transport,
		ShardClusterAddresses: cfg.ShardClusterAddresses,
		PeerPublicKeys:        cfg.PeerKeys,
		RemoteClusterKeys:     remoteKeys,
	}

	nodeCfg := bft.NodeConfig{
		NodeID:        cfg.NodeID,
		ClusterID:     cfg.ClusterID,
		PrivKey:       cfg.PrivKey,
		PeerKeys:      cfg.PeerKeys,
		PeerAddresses: cfg.PeerAddresses,
		AllNodeIDs:    cfg.AllNodeIDs,
		Transport:     cfg.Transport,
		Logic:         c,
		Injector:      cfg.Injector,
	}

	node, err := bft.NewNode(nodeCfg)
	if err != nil {
		return nil, fmt.Errorf("create r1 BFT node: %w", err)
	}
	c.Node = node

	r3NodeCfg := bft.NodeConfig{
		NodeID:          cfg.NodeID,
		ClusterID:       cfg.ClusterID,
		PrivKey:         cfg.PrivKey,
		PeerKeys:        cfg.PeerKeys,
		PeerAddresses:   cfg.PeerAddresses,
		AllNodeIDs:      cfg.AllNodeIDs,
		Transport:       cfg.Transport,
		Logic:           &r3Logic{c: c},
		Injector:        cfg.Injector,
		ConsensusType:   network.MsgBFTConsensusR3,
		TransactionType: network.MsgBFTTransactionR3,
	}
	nodeR3, err := bft.NewNode(r3NodeCfg)
	if err != nil {
		return nil, fmt.Errorf("create r3 BFT node: %w", err)
	}
	c.NodeR3 = nodeR3

	return c, nil
}

func (c *Coordinator) Start() error {
	if err := c.Node.Start(); err != nil {
		return err
	}
	return c.NodeR3.Start()
}

func (c *Coordinator) Stop() {
	c.Node.Stop()
	c.NodeR3.Stop()
}

// SubmitClientRequest submits and blocks on the shard reply
func (c *Coordinator) SubmitClientRequest(reqID string, payload []byte) (*decision.Response, error) {
	ch := make(chan *decision.Response, 1)
	c.pendingClients.Store(reqID, ch)
	defer c.pendingClients.Delete(reqID)

	if err := c.Node.SubmitRequest(payload); err != nil {
		return nil, fmt.Errorf("submit to BFT: %w", err)
	}

	const serverTimeout = 60 * time.Second
	timer := time.NewTimer(serverTimeout)
	defer timer.Stop()

	select {
	case resp := <-ch:
		return resp, nil
	case <-timer.C:
		return nil, fmt.Errorf("request %s: server-side timeout waiting for shard response", reqID)
	}
}

// ForwardClearToShards is benchmark-only; bypasses BFT
func (c *Coordinator) ForwardClearToShards() {
	for shardID, addrs := range c.ShardClusterAddresses {
		for _, addr := range addrs {
			if err := c.Transport.Send(addr, network.Message{Type: network.MsgClearStore}); err != nil {
				log.Printf("[coordinator %s] clear: send to shard %s (%s): %v", c.ClusterID, shardID, addr, err)
			}
		}
	}
}

func (c *Coordinator) SubmitShardResponse(cd *decision.CompactDecision) error {
	data, err := cd.Serialize()
	if err != nil {
		return fmt.Errorf("serialize compact decision: %w", err)
	}
	return c.NodeR3.SubmitRequest(data)
}

func (c *Coordinator) AssemblePayload(requests [][]byte) ([]byte, error) {
	return encodeRequestEnvelope(requests), nil
}

func (c *Coordinator) VerifyPayload(payload []byte) error {
	reqs, err := parseCoordinatorPayload(payload)
	if err != nil {
		return err
	}
	for _, req := range reqs {
		if req.ID == "" {
			return fmt.Errorf("client request missing ID")
		}
		if req.Op != decision.OpGet && req.Op != decision.OpPut {
			return fmt.Errorf("invalid operation type %d for request %s", req.Op, req.ID)
		}
	}
	return nil
}

func (c *Coordinator) Deliver(seqNum uint64, payload []byte, signatures []types.Signature) {
	c.lastDeliverTime.Store(time.Now().UnixNano())

	reqs, err := parseCoordinatorPayload(payload)
	if err != nil {
		log.Printf("[coordinator %s] deliver: %v", c.ClusterID, err)
		return
	}
	if len(reqs) > 0 {
		c.handleClientRequestDecision(seqNum, reqs, signatures)
	}
}

// ProposalDigest is the Merkle root over shard-grouped batches; cached per payload
func (c *Coordinator) ProposalDigest(payload []byte) [32]byte {
	hash := sha256.Sum256(payload)
	if entry := c.digestCache.Load(); entry != nil && entry.payloadHash == hash {
		return entry.digest
	}

	digest := c.computeProposalDigest(payload)
	c.digestCache.Store(&proposalDigestEntry{payloadHash: hash, digest: digest})
	return digest
}

func (c *Coordinator) computeProposalDigest(payload []byte) [32]byte {
	reqs, err := parseCoordinatorPayload(payload)
	if err != nil || len(reqs) == 0 {
		return sha256.Sum256(payload)
	}

	shardBatches := make(map[string]*decision.ClusterBatch)
	for _, req := range reqs {
		shardID := c.shardForKey(req.Key)
		batch, ok := shardBatches[shardID]
		if !ok {
			batch = &decision.ClusterBatch{TargetClusterID: shardID}
			shardBatches[shardID] = batch
		}
		batch.Requests = append(batch.Requests, *req)
	}

	batches := make([]decision.ClusterBatch, 0, len(shardBatches))
	for _, b := range shardBatches {
		batches = append(batches, *b)
	}
	sort.Slice(batches, func(i, j int) bool {
		return batches[i].TargetClusterID < batches[j].TargetClusterID
	})

	root, err := computeBatchesRoot(batches)
	if err != nil {
		return sha256.Sum256(payload)
	}
	return root
}

func (c *Coordinator) InspectRequest(req []byte) (clientID, requestID string) {
	id, err := decision.PeekRequestID(req)
	if err != nil {
		return "unknown", fmt.Sprintf("%x", sha256.Sum256(req))
	}
	return "client", id
}

func (c *Coordinator) RequestsFromPayload(payload []byte) []types.RequestInfo {
	raws, err := decodeRequestEnvelope(payload)
	if err != nil {
		return nil
	}
	infos := make([]types.RequestInfo, 0, len(raws))
	for _, raw := range raws {
		id, err := decision.PeekRequestID(raw)
		if err != nil || id == "" {
			continue
		}
		infos = append(infos, types.RequestInfo{ClientID: "client", ID: id})
	}
	return infos
}

// r1 envelope: [4B count]( [4B len][raw request bytes] )*. Inner is JSON; envelope is binary

func encodeRequestEnvelope(reqs [][]byte) []byte {
	size := 4
	for _, r := range reqs {
		size += 4 + len(r)
	}
	buf := make([]byte, size)
	binary.BigEndian.PutUint32(buf[:4], uint32(len(reqs)))
	off := 4
	for _, r := range reqs {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(r)))
		off += 4
		copy(buf[off:off+len(r)], r)
		off += len(r)
	}
	return buf
}

func decodeRequestEnvelope(data []byte) ([][]byte, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("envelope too short: %d bytes", len(data))
	}
	n := binary.BigEndian.Uint32(data[:4])
	out := make([][]byte, 0, n)
	off := 4
	for i := uint32(0); i < n; i++ {
		if off+4 > len(data) {
			return nil, fmt.Errorf("truncated envelope at entry %d header", i)
		}
		l := int(binary.BigEndian.Uint32(data[off : off+4]))
		off += 4
		if off+l > len(data) {
			return nil, fmt.Errorf("truncated envelope at entry %d body", i)
		}
		out = append(out, data[off:off+l])
		off += l
	}
	return out, nil
}

func parseCoordinatorPayload(payload []byte) ([]*decision.Request, error) {
	raws, err := decodeRequestEnvelope(payload)
	if err != nil {
		return nil, err
	}
	reqs := make([]*decision.Request, 0, len(raws))
	for _, raw := range raws {
		req, err := decision.DeserializeRequest(raw)
		if err != nil {
			return nil, fmt.Errorf("deserialize request: %w", err)
		}
		reqs = append(reqs, req)
	}
	return reqs, nil
}

func (c *Coordinator) validateCompactDecision(cd *decision.CompactDecision) error {
	info, ok := c.RemoteClusterKeys[cd.OriginClusterID]
	if !ok {
		return fmt.Errorf("unknown shard cluster %q", cd.OriginClusterID)
	}

	return cd.Verify(info.PublicKeys, info.ClusterSize)
}

// r1: bucket client requests by shard, sign a CompactDecision per shard, dispatch
func (c *Coordinator) handleClientRequestDecision(seqNum uint64, reqs []*decision.Request, sigs []types.Signature) {
	shardBatches := make(map[string]*decision.ClusterBatch)
	for _, req := range reqs {
		shardID := c.shardForKey(req.Key)
		batch, ok := shardBatches[shardID]
		if !ok {
			batch = &decision.ClusterBatch{TargetClusterID: shardID}
			shardBatches[shardID] = batch
		}
		batch.Requests = append(batch.Requests, *req)
	}

	batches := make([]decision.ClusterBatch, 0, len(shardBatches))
	for _, b := range shardBatches {
		batches = append(batches, *b)
	}
	sort.Slice(batches, func(i, j int) bool {
		return batches[i].TargetClusterID < batches[j].TargetClusterID
	})

	root, err := computeBatchesRoot(batches)
	if err != nil {
		log.Printf("[coordinator %s] compute merkle root: %v", c.ClusterID, err)
		return
	}
	qcSigs := make([]crypto.NodeSignature, 0, len(sigs))
	for _, s := range sigs {
		qcSigs = append(qcSigs, crypto.NodeSignature{
			NodeID:    s.ID,
			Signature: s.Value,
		})
	}
	qc := crypto.NewQuorumCert(c.ClusterID, root, qcSigs)

	dec, err := decision.BuildDecision(seqNum, c.ClusterID, batches, qc)
	if err != nil {
		log.Printf("[coordinator %s] build decision: %v", c.ClusterID, err)
		return
	}

	// only the leader dispatches; followers run Deliver but stay silent
	if !c.Node.IsLeader() {
		return
	}

	for i, batch := range dec.Batches {
		cd, err := dec.ExtractCompact(i)
		if err != nil {
			log.Printf("[coordinator %s] extract compact for shard %s: %v",
				c.ClusterID, batch.TargetClusterID, err)
			continue
		}

		addrs, ok := c.ShardClusterAddresses[batch.TargetClusterID]
		if !ok || len(addrs) == 0 {
			log.Printf("[coordinator %s] no addresses for shard %s", c.ClusterID, batch.TargetClusterID)
			continue
		}

		data, err := cd.Serialize()
		if err != nil {
			log.Printf("[coordinator %s] serialize compact for %s: %v",
				c.ClusterID, batch.TargetClusterID, err)
			continue
		}

		// fan out to every node in the destination shard cluster
		// deduped at reciever
		for _, addr := range addrs {
			if err := c.Transport.Send(addr, network.Message{
				Type:    network.MsgCompactDecision,
				Payload: data,
			}); err != nil {
				log.Printf("[coordinator %s] send compact to shard %s (%s): %v",
					c.ClusterID, batch.TargetClusterID, addr, err)
			}
		}
	}
}

// r3: match shard CompactDecisions back to pending client requests, reply
func (c *Coordinator) handleShardResponseDecision(shardCDs []*decision.CompactDecision) {
	for _, cd := range shardCDs {
		delivered := 0
		for _, resp := range cd.Payload.Responses {
			v, ok := c.pendingClients.Load(resp.RequestID)
			if !ok {
				continue
			}
			respCopy := resp
			select {
			case v.(chan *decision.Response) <- &respCopy:
				delivered++
			default:
			}
		}
		c.r3Count.Add(int64(delivered))
	}
}

func (c *Coordinator) shardForKey(key []byte) string {
	h := sha256.Sum256(key)
	idx := binary.BigEndian.Uint64(h[:8]) % uint64(c.NumShards)
	return fmt.Sprintf("shard-%d", idx)
}

func computeBatchesRoot(batches []decision.ClusterBatch) ([32]byte, error) {
	items := make([][]byte, len(batches))
	for i, b := range batches {
		data, err := b.Serialize()
		if err != nil {
			return [32]byte{}, fmt.Errorf("serialize batch %d: %w", i, err)
		}
		items[i] = data
	}
	tree := crypto.BuildMerkleTree(items)
	return tree.Root(), nil
}

// r3 payload: [1B ver][4B count]( [4B len][CompactDecision bytes] )*
type r3Logic struct {
	c *Coordinator
}

const r3PayloadVersion = 1

func encodeR3Payload(cdBytes [][]byte) []byte {
	size := 1 + 4
	for _, b := range cdBytes {
		size += 4 + len(b)
	}
	buf := make([]byte, 0, size)
	buf = append(buf, r3PayloadVersion)
	var u32 [4]byte
	binary.BigEndian.PutUint32(u32[:], uint32(len(cdBytes)))
	buf = append(buf, u32[:]...)
	for _, b := range cdBytes {
		binary.BigEndian.PutUint32(u32[:], uint32(len(b)))
		buf = append(buf, u32[:]...)
		buf = append(buf, b...)
	}
	return buf
}

func decodeR3PayloadBodies(data []byte) ([][]byte, error) {
	if len(data) < 1 {
		return nil, fmt.Errorf("payload too short")
	}
	if data[0] != r3PayloadVersion {
		return nil, fmt.Errorf("unsupported r3 payload version: %d", data[0])
	}
	if len(data) < 5 {
		return nil, fmt.Errorf("truncated r3 envelope")
	}
	count := binary.BigEndian.Uint32(data[1:5])
	off := 5
	out := make([][]byte, 0, count)
	for i := uint32(0); i < count; i++ {
		if off+4 > len(data) {
			return nil, fmt.Errorf("truncated r3 entry %d header", i)
		}
		l := int(binary.BigEndian.Uint32(data[off : off+4]))
		off += 4
		if off+l > len(data) {
			return nil, fmt.Errorf("truncated r3 entry %d body", i)
		}
		out = append(out, data[off:off+l])
		off += l
	}
	return out, nil
}

func decodeR3Payload(data []byte) ([]*decision.CompactDecision, error) {
	bodies, err := decodeR3PayloadBodies(data)
	if err != nil {
		return nil, err
	}
	cds := make([]*decision.CompactDecision, len(bodies))
	for i, body := range bodies {
		cd, err := decision.DeserializeCompactDecision(body)
		if err != nil {
			return nil, fmt.Errorf("shard response %d: %w", i, err)
		}
		cds[i] = cd
	}
	return cds, nil
}

func (l *r3Logic) AssemblePayload(requests [][]byte) ([]byte, error) {
	for i, raw := range requests {
		cd, err := decision.DeserializeCompactDecision(raw)
		if err != nil {
			return nil, fmt.Errorf("deserialize shard compact decision: %w", err)
		}
		if err := l.c.validateCompactDecision(cd); err != nil {
			return nil, fmt.Errorf("validate shard compact decision %d from %s: %w", i, cd.OriginClusterID, err)
		}
	}
	return encodeR3Payload(requests), nil
}

func (l *r3Logic) VerifyPayload(payload []byte) error {
	cds, err := decodeR3Payload(payload)
	if err != nil {
		return fmt.Errorf("decode r3 payload: %w", err)
	}
	for i, cd := range cds {
		if err := l.c.validateCompactDecision(cd); err != nil {
			return fmt.Errorf("validate shard response %d from %s: %w", i, cd.OriginClusterID, err)
		}
	}
	return nil
}

func (l *r3Logic) Deliver(seqNum uint64, payload []byte, _ []types.Signature) {
	cds, err := decodeR3Payload(payload)
	if err != nil {
		log.Printf("[coordinator %s] r3 deliver seq=%d: %v", l.c.ClusterID, seqNum, err)
		return
	}
	l.c.handleShardResponseDecision(cds)
}

func (l *r3Logic) ProposalDigest(payload []byte) [32]byte {
	return sha256.Sum256(payload)
}

func (l *r3Logic) InspectRequest(req []byte) (clientID, requestID string) {
	cd, err := decision.DeserializeCompactDecision(req)
	if err != nil {
		h := sha256.Sum256(req)
		return "shard", fmt.Sprintf("%x", h)
	}
	return cd.OriginClusterID, fmt.Sprintf("cd-%d", cd.SequenceNum)
}

// TODO: peek seq+origin without full decode if this becomes hot
func (l *r3Logic) RequestsFromPayload(payload []byte) []types.RequestInfo {
	cds, err := decodeR3Payload(payload)
	if err != nil {
		return nil
	}
	infos := make([]types.RequestInfo, 0, len(cds))
	for _, cd := range cds {
		infos = append(infos, types.RequestInfo{
			ClientID: cd.OriginClusterID,
			ID:       fmt.Sprintf("cd-%d", cd.SequenceNum),
		})
	}
	return infos
}

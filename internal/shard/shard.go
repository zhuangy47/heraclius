// r2: consume CompactDecisions from coordinators, apply PUTs / derive GET
// responses under BFT, then dispatch results back to coordinators (r3 input)
package shard

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"log"
	"sort"
	"sync/atomic"
	"time"

	"github.com/SmartBFT-Go/consensus/pkg/types"
	"github.com/zhuangy47/heraclius/internal/bft"
	"github.com/zhuangy47/heraclius/internal/crypto"
	"github.com/zhuangy47/heraclius/internal/decision"
	"github.com/zhuangy47/heraclius/internal/fault"
	"github.com/zhuangy47/heraclius/internal/network"
	"github.com/zhuangy47/heraclius/internal/store"
)

type Shard struct {
	ClusterID string
	NodeID    uint64
	PrivKey   ed25519.PrivateKey

	Node *bft.Node

	KV *store.KVStore

	Transport *network.Transport

	CoordinatorClusterAddresses map[string][]string

	PeerPublicKeys map[uint64]ed25519.PublicKey

	RemoteClusterKeys map[string]ClusterKeyInfo

	lastDeliverTime atomic.Int64

	// single-slot ProposalDigest cache: SmartBFT calls it many times per proposal
	digestCache atomic.Pointer[shardDigestEntry]
}

type shardDigestEntry struct {
	payloadHash [32]byte
	digest      [32]byte
}

type ClusterKeyInfo struct {
	PublicKeys  map[uint64]ed25519.PublicKey
	ClusterSize int
}

type ShardConfig struct {
	ClusterID                   string
	NodeID                      uint64
	PrivKey                     ed25519.PrivateKey
	PeerKeys                    map[uint64]ed25519.PublicKey
	PeerAddresses               map[uint64]string
	AllNodeIDs                  []uint64
	Transport                   *network.Transport
	CoordinatorClusterAddresses map[string][]string
	RemoteClusterKeys           map[string]ClusterKeyInfo

	Injector *fault.Injector
}

func New(cfg ShardConfig) (*Shard, error) {
	remoteKeys := cfg.RemoteClusterKeys
	if remoteKeys == nil {
		remoteKeys = make(map[string]ClusterKeyInfo)
	}

	s := &Shard{
		ClusterID:                   cfg.ClusterID,
		NodeID:                      cfg.NodeID,
		PrivKey:                     cfg.PrivKey,
		KV:                          store.New(),
		Transport:                   cfg.Transport,
		CoordinatorClusterAddresses: cfg.CoordinatorClusterAddresses,
		PeerPublicKeys:              cfg.PeerKeys,
		RemoteClusterKeys:           remoteKeys,
	}

	nodeCfg := bft.NodeConfig{
		NodeID:        cfg.NodeID,
		ClusterID:     cfg.ClusterID,
		PrivKey:       cfg.PrivKey,
		PeerKeys:      cfg.PeerKeys,
		PeerAddresses: cfg.PeerAddresses,
		AllNodeIDs:    cfg.AllNodeIDs,
		Transport:     cfg.Transport,
		Logic:         s,
		Injector:      cfg.Injector,
	}

	node, err := bft.NewNode(nodeCfg)
	if err != nil {
		return nil, fmt.Errorf("create BFT node: %w", err)
	}
	s.Node = node

	return s, nil
}

func (s *Shard) Start() error {
	return s.Node.Start()
}

func (s *Shard) Stop() {
	s.Node.Stop()
}

// ClearKV is benchmark-only; bypasses BFT consensus
func (s *Shard) ClearKV() {
	s.KV.Clear()
	log.Printf("[shard %s] KV store cleared", s.ClusterID)
}

func (s *Shard) SubmitCompactDecision(cd *decision.CompactDecision) error {
	data, err := cd.Serialize()
	if err != nil {
		return fmt.Errorf("serialize compact decision: %w", err)
	}
	return s.Node.SubmitRequest(data)
}

// AssemblePayload validates each compact decision, derives read-only responses,
// and records PUT intentions. PUTs are committed in Deliver
func (s *Shard) AssemblePayload(requests [][]byte) ([]byte, error) {
	cds := make([]*decision.CompactDecision, 0, len(requests))
	cdBytes := make([][]byte, 0, len(requests))
	allResponses := make([]coordinatorResponse, 0, len(requests))

	for _, raw := range requests {
		cd, err := decision.DeserializeCompactDecision(raw)
		if err != nil {
			return nil, fmt.Errorf("deserialize compact decision: %w", err)
		}
		if err := s.validateCompactDecision(cd); err != nil {
			return nil, fmt.Errorf("validate compact decision from %s: %w", cd.OriginClusterID, err)
		}
		cds = append(cds, cd)
		cdBytes = append(cdBytes, raw)
		allResponses = append(allResponses, coordinatorResponse{
			CoordinatorClusterID: cd.OriginClusterID,
			Responses:            s.deriveResponses(cd.Payload.Requests),
		})
	}

	return encodeShardPayload(cdBytes, allResponses), nil
}

// VerifyPayload re-derives responses and compares field-by-field against the leader's
func (s *Shard) VerifyPayload(payload []byte) error {
	p, err := decodeShardPayload(payload)
	if err != nil {
		return fmt.Errorf("decode payload: %w", err)
	}

	if len(p.CompactDecisions) != len(p.CoordinatorResponses) {
		return fmt.Errorf("compact decisions (%d) and responses (%d) count mismatch",
			len(p.CompactDecisions), len(p.CoordinatorResponses))
	}

	for i, cd := range p.CompactDecisions {
		if err := s.validateCompactDecision(cd); err != nil {
			return fmt.Errorf("validate compact decision %d from %s: %w", i, cd.OriginClusterID, err)
		}

		expected := s.deriveResponses(cd.Payload.Requests)
		actual := p.CoordinatorResponses[i]

		if actual.CoordinatorClusterID != cd.OriginClusterID {
			return fmt.Errorf("response %d: coordinator ID mismatch: got %s, want %s",
				i, actual.CoordinatorClusterID, cd.OriginClusterID)
		}
		if len(actual.Responses) != len(expected) {
			return fmt.Errorf("response %d: count mismatch (got %d want %d)",
				i, len(actual.Responses), len(expected))
		}
		for j := range expected {
			a := &actual.Responses[j]
			e := &expected[j]
			if a.RequestID != e.RequestID || a.Found != e.Found || a.Applied != e.Applied {
				return fmt.Errorf("response %d/%d: scalar mismatch", i, j)
			}
			if !bytes.Equal(a.Value, e.Value) {
				return fmt.Errorf("response %d/%d: value mismatch", i, j)
			}
		}
	}

	return nil
}

func (s *Shard) Deliver(seqNum uint64, payload []byte, signatures []types.Signature) {
	s.lastDeliverTime.Store(time.Now().UnixNano())

	p, err := decodeShardPayload(payload)
	if err != nil {
		log.Printf("[shard %s] deliver: %v", s.ClusterID, err)
		return
	}

	for _, cd := range p.CompactDecisions {
		for _, req := range cd.Payload.Requests {
			if req.Op == decision.OpPut {
				s.KV.Put(req.Key, req.Value)
			}
		}
	}

	batches := make([]decision.ClusterBatch, 0, len(p.CoordinatorResponses))
	for _, cr := range p.CoordinatorResponses {
		batch := decision.ClusterBatch{
			TargetClusterID: cr.CoordinatorClusterID,
		}
		for _, sr := range cr.Responses {
			batch.Responses = append(batch.Responses, decision.Response{
				RequestID: sr.RequestID,
				Value:     sr.Value,
				Found:     sr.Found,
			})
		}
		batches = append(batches, batch)
	}

	// deterministic leaf order for the Merkle tree
	sort.Slice(batches, func(i, j int) bool {
		return batches[i].TargetClusterID < batches[j].TargetClusterID
	})

	root, err := computeBatchesRoot(batches)
	if err != nil {
		log.Printf("[shard %s] compute merkle root: %v", s.ClusterID, err)
		return
	}
	qcSigs := make([]crypto.NodeSignature, 0, len(signatures))
	for _, sig := range signatures {
		qcSigs = append(qcSigs, crypto.NodeSignature{
			NodeID:    sig.ID,
			Signature: sig.Value,
		})
	}
	qc := crypto.NewQuorumCert(s.ClusterID, root, qcSigs)

	dec, err := decision.BuildDecision(seqNum, s.ClusterID, batches, qc)
	if err != nil {
		log.Printf("[shard %s] build decision: %v", s.ClusterID, err)
		return
	}

	// r2 -> r3: only the leader dispatches to coordinators; followers stay silent
	if !s.Node.IsLeader() {
		return
	}

	for i, batch := range dec.Batches {
		cd, err := dec.ExtractCompact(i)
		if err != nil {
			log.Printf("[shard %s] extract compact for coordinator %s: %v",
				s.ClusterID, batch.TargetClusterID, err)
			continue
		}

		addrs, ok := s.CoordinatorClusterAddresses[batch.TargetClusterID]
		if !ok || len(addrs) == 0 {
			log.Printf("[shard %s] no addresses for coordinator %s",
				s.ClusterID, batch.TargetClusterID)
			continue
		}

		data, err := cd.Serialize()
		if err != nil {
			log.Printf("[shard %s] serialize compact for %s: %v",
				s.ClusterID, batch.TargetClusterID, err)
			continue
		}

		// fan out to all nodes in coord cluster
		for _, addr := range addrs {
			if err := s.Transport.Send(addr, network.Message{
				Type:    network.MsgCompactDecision,
				Payload: data,
			}); err != nil {
				log.Printf("[shard %s] send compact to %s (%s): %v",
					s.ClusterID, batch.TargetClusterID, addr, err)
			}
		}
	}
}

// ProposalDigest is the Merkle root over response batches; cached per payload
func (s *Shard) ProposalDigest(payload []byte) [32]byte {
	hash := sha256.Sum256(payload)
	if entry := s.digestCache.Load(); entry != nil && entry.payloadHash == hash {
		return entry.digest
	}
	digest := s.computeProposalDigest(payload)
	s.digestCache.Store(&shardDigestEntry{payloadHash: hash, digest: digest})
	return digest
}

func (s *Shard) computeProposalDigest(payload []byte) [32]byte {
	p, err := decodeShardPayload(payload)
	if err != nil {
		return sha256.Sum256(payload)
	}

	if len(p.CoordinatorResponses) > 0 {
		batches := make([]decision.ClusterBatch, 0, len(p.CoordinatorResponses))
		for _, cr := range p.CoordinatorResponses {
			batch := decision.ClusterBatch{
				TargetClusterID: cr.CoordinatorClusterID,
			}
			for _, sr := range cr.Responses {
				batch.Responses = append(batch.Responses, decision.Response{
					RequestID: sr.RequestID,
					Value:     sr.Value,
					Found:     sr.Found,
				})
			}
			batches = append(batches, batch)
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

	return sha256.Sum256(payload)
}

func (s *Shard) InspectRequest(req []byte) (clientID, requestID string) {
	cd, err := decision.DeserializeCompactDecision(req)
	if err != nil {
		h := sha256.Sum256(req)
		return "coordinator", fmt.Sprintf("%x", h)
	}
	return cd.OriginClusterID, fmt.Sprintf("cd-%d", cd.SequenceNum)
}

func (s *Shard) RequestsFromPayload(payload []byte) []types.RequestInfo {
	p, err := decodeShardPayload(payload)
	if err != nil {
		return nil
	}
	infos := make([]types.RequestInfo, 0, len(p.CompactDecisions))
	for _, cd := range p.CompactDecisions {
		infos = append(infos, types.RequestInfo{
			ClientID: cd.OriginClusterID,
			ID:       fmt.Sprintf("cd-%d", cd.SequenceNum),
		})
	}
	return infos
}

// binary shardPayload codec
//   [1B ver][4B cdCount]( per CD: [4B len][bytes] )[4B crCount]
//   per group: [2B idLen][id][4B respCount]
//     per resp: [2B ridLen][rid][4B vLen][v][1B found][1B applied]

const shardPayloadVersion = 1

func encodeShardPayload(cdBytes [][]byte, crs []coordinatorResponse) []byte {
	size := 1 + 4
	for _, b := range cdBytes {
		size += 4 + len(b)
	}
	size += 4
	for _, cr := range crs {
		size += 2 + len(cr.CoordinatorClusterID) + 4
		for _, r := range cr.Responses {
			size += 2 + len(r.RequestID) + 4 + len(r.Value) + 1 + 1
		}
	}

	buf := make([]byte, 0, size)
	buf = append(buf, shardPayloadVersion)

	var u32 [4]byte
	binary.BigEndian.PutUint32(u32[:], uint32(len(cdBytes)))
	buf = append(buf, u32[:]...)
	for _, b := range cdBytes {
		binary.BigEndian.PutUint32(u32[:], uint32(len(b)))
		buf = append(buf, u32[:]...)
		buf = append(buf, b...)
	}

	binary.BigEndian.PutUint32(u32[:], uint32(len(crs)))
	buf = append(buf, u32[:]...)
	var u16 [2]byte
	for _, cr := range crs {
		binary.BigEndian.PutUint16(u16[:], uint16(len(cr.CoordinatorClusterID)))
		buf = append(buf, u16[:]...)
		buf = append(buf, cr.CoordinatorClusterID...)
		binary.BigEndian.PutUint32(u32[:], uint32(len(cr.Responses)))
		buf = append(buf, u32[:]...)
		for _, r := range cr.Responses {
			binary.BigEndian.PutUint16(u16[:], uint16(len(r.RequestID)))
			buf = append(buf, u16[:]...)
			buf = append(buf, r.RequestID...)
			binary.BigEndian.PutUint32(u32[:], uint32(len(r.Value)))
			buf = append(buf, u32[:]...)
			buf = append(buf, r.Value...)
			if r.Found {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
			if r.Applied {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		}
	}
	return buf
}

type decodedShardPayload struct {
	CompactDecisions     []*decision.CompactDecision
	CoordinatorResponses []coordinatorResponse
}

func decodeShardPayload(data []byte) (*decodedShardPayload, error) {
	if len(data) < 1 {
		return nil, fmt.Errorf("payload too short")
	}
	if data[0] != shardPayloadVersion {
		return nil, fmt.Errorf("unsupported shard payload version: %d", data[0])
	}
	off := 1

	read32 := func(field string) (uint32, error) {
		if off+4 > len(data) {
			return 0, fmt.Errorf("truncated %s at %d", field, off)
		}
		v := binary.BigEndian.Uint32(data[off : off+4])
		off += 4
		return v, nil
	}
	read16 := func(field string) (uint16, error) {
		if off+2 > len(data) {
			return 0, fmt.Errorf("truncated %s at %d", field, off)
		}
		v := binary.BigEndian.Uint16(data[off : off+2])
		off += 2
		return v, nil
	}
	readBytes := func(n int, field string) ([]byte, error) {
		if off+n > len(data) {
			return nil, fmt.Errorf("truncated %s at %d", field, off)
		}
		b := data[off : off+n]
		off += n
		return b, nil
	}
	readByte := func(field string) (byte, error) {
		if off >= len(data) {
			return 0, fmt.Errorf("truncated %s at %d", field, off)
		}
		b := data[off]
		off++
		return b, nil
	}

	cdCount, err := read32("compact decision count")
	if err != nil {
		return nil, err
	}
	cds := make([]*decision.CompactDecision, cdCount)
	for i := range cds {
		l, err := read32("compact decision len")
		if err != nil {
			return nil, err
		}
		body, err := readBytes(int(l), "compact decision body")
		if err != nil {
			return nil, err
		}
		cd, err := decision.DeserializeCompactDecision(body)
		if err != nil {
			return nil, fmt.Errorf("compact decision %d: %w", i, err)
		}
		cds[i] = cd
	}

	crCount, err := read32("coordinator response count")
	if err != nil {
		return nil, err
	}
	crs := make([]coordinatorResponse, crCount)
	for i := range crs {
		idLen, err := read16("coord id len")
		if err != nil {
			return nil, err
		}
		idBytes, err := readBytes(int(idLen), "coord id")
		if err != nil {
			return nil, err
		}
		respCount, err := read32("coord response count")
		if err != nil {
			return nil, err
		}
		responses := make([]shardResponse, respCount)
		for j := range responses {
			ridLen, err := read16("rid len")
			if err != nil {
				return nil, err
			}
			ridBytes, err := readBytes(int(ridLen), "rid")
			if err != nil {
				return nil, err
			}
			vLen, err := read32("value len")
			if err != nil {
				return nil, err
			}
			vBytes, err := readBytes(int(vLen), "value")
			if err != nil {
				return nil, err
			}
			found, err := readByte("found")
			if err != nil {
				return nil, err
			}
			applied, err := readByte("applied")
			if err != nil {
				return nil, err
			}
			responses[j] = shardResponse{
				RequestID: string(ridBytes),
				Value:     append([]byte(nil), vBytes...),
				Found:     found == 1,
				Applied:   applied == 1,
			}
		}
		crs[i] = coordinatorResponse{
			CoordinatorClusterID: string(idBytes),
			Responses:            responses,
		}
	}

	return &decodedShardPayload{CompactDecisions: cds, CoordinatorResponses: crs}, nil
}

type coordinatorResponse struct {
	CoordinatorClusterID string
	Responses            []shardResponse
}

type shardResponse struct {
	RequestID string
	Value     []byte
	Found     bool
	Applied   bool // PUT acked; write deferred to Deliver
}

func (s *Shard) deriveResponses(reqs []decision.Request) []shardResponse {
	responses := make([]shardResponse, 0, len(reqs))

	for _, req := range reqs {
		switch req.Op {
		case decision.OpGet:
			val, found := s.KV.Get(req.Key)
			responses = append(responses, shardResponse{
				RequestID: req.ID,
				Value:     val,
				Found:     found,
			})

		case decision.OpPut:
			// intention only; write deferred to Deliver
			responses = append(responses, shardResponse{
				RequestID: req.ID,
				Applied:   true,
			})

		default:
			responses = append(responses, shardResponse{
				RequestID: req.ID,
			})
		}
	}

	return responses
}

func (s *Shard) validateCompactDecision(cd *decision.CompactDecision) error {
	info, ok := s.RemoteClusterKeys[cd.OriginClusterID]
	if !ok {
		return fmt.Errorf("unknown coordinator cluster %q", cd.OriginClusterID)
	}
	return cd.Verify(info.PublicKeys, info.ClusterSize)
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

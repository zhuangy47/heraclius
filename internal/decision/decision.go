package decision

import (
	"crypto/ed25519"
	"encoding/binary"
	"fmt"

	"github.com/zhuangy47/heraclius/internal/crypto"
)

type OpType uint8

const (
	OpGet OpType = 1
	OpPut OpType = 2
)

type Request struct {
	ID    string `json:"id"`
	Op    OpType `json:"op"`
	Key   []byte `json:"key"`
	Value []byte `json:"value,omitempty"`
}

type Response struct {
	RequestID string `json:"request_id"`
	Value     []byte `json:"value,omitempty"`
	Found     bool   `json:"found"`
	Err       string `json:"error,omitempty"`
}

// Request: [1B ver][2B idLen][id][1B op][4B kLen][k][4B vLen][v]
// Response: [1B ver][2B ridLen][rid][4B vLen][v][1B found][2B errLen][err]
const requestSerializationVersion = 1
const responseSerializationVersion = 1

func (r *Request) Serialize() ([]byte, error) {
	if len(r.ID) > 0xFFFF {
		return nil, fmt.Errorf("request id too long: %d", len(r.ID))
	}
	size := 1 + 2 + len(r.ID) + 1 + 4 + len(r.Key) + 4 + len(r.Value)
	buf := make([]byte, 0, size)
	buf = append(buf, requestSerializationVersion)
	buf = appendString16(buf, r.ID)
	buf = append(buf, byte(r.Op))
	buf = appendBytes32(buf, r.Key)
	buf = appendBytes32(buf, r.Value)
	return buf, nil
}

func DeserializeRequest(data []byte) (*Request, error) {
	d := decoder{data: data}
	v, err := d.readByte()
	if err != nil {
		return nil, fmt.Errorf("read version: %w", err)
	}
	if v != requestSerializationVersion {
		return nil, fmt.Errorf("unsupported request version: %d", v)
	}
	r := &Request{}
	if r.ID, err = d.readString16(); err != nil {
		return nil, err
	}
	op, err := d.readByte()
	if err != nil {
		return nil, err
	}
	r.Op = OpType(op)
	if r.Key, err = d.readBytes32(); err != nil {
		return nil, err
	}
	if r.Value, err = d.readBytes32(); err != nil {
		return nil, err
	}
	return r, nil
}

// PeekRequestID reads the ID from a serialized Request without allocating the rest
func PeekRequestID(data []byte) (string, error) {
	if len(data) < 3 {
		return "", fmt.Errorf("request too short")
	}
	if data[0] != requestSerializationVersion {
		return "", fmt.Errorf("unsupported request version: %d", data[0])
	}
	idLen := int(binary.BigEndian.Uint16(data[1:3]))
	if 3+idLen > len(data) {
		return "", fmt.Errorf("truncated request id")
	}
	return string(data[3 : 3+idLen]), nil
}

func (r *Response) Serialize() ([]byte, error) {
	if len(r.RequestID) > 0xFFFF {
		return nil, fmt.Errorf("response rid too long: %d", len(r.RequestID))
	}
	if len(r.Err) > 0xFFFF {
		return nil, fmt.Errorf("response err too long: %d", len(r.Err))
	}
	size := 1 + 2 + len(r.RequestID) + 4 + len(r.Value) + 1 + 2 + len(r.Err)
	buf := make([]byte, 0, size)
	buf = append(buf, responseSerializationVersion)
	buf = appendString16(buf, r.RequestID)
	buf = appendBytes32(buf, r.Value)
	if r.Found {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendString16(buf, r.Err)
	return buf, nil
}

func DeserializeResponse(data []byte) (*Response, error) {
	d := decoder{data: data}
	v, err := d.readByte()
	if err != nil {
		return nil, fmt.Errorf("read version: %w", err)
	}
	if v != responseSerializationVersion {
		return nil, fmt.Errorf("unsupported response version: %d", v)
	}
	r := &Response{}
	if r.RequestID, err = d.readString16(); err != nil {
		return nil, err
	}
	if r.Value, err = d.readBytes32(); err != nil {
		return nil, err
	}
	found, err := d.readByte()
	if err != nil {
		return nil, err
	}
	r.Found = found == 1
	if r.Err, err = d.readString16(); err != nil {
		return nil, err
	}
	return r, nil
}

// ClusterBatch is one Merkle leaf: requests for coord->shard, responses for shard->coord
type ClusterBatch struct {
	TargetClusterID string     `json:"target_cluster_id"`
	Requests        []Request  `json:"requests,omitempty"`
	Responses       []Response `json:"responses,omitempty"`
}

// Serialize is deterministic; output is hashed as a Merkle leaf so all nodes must agree byte-for-byte
const clusterBatchSerializationVersion = 1

func (b *ClusterBatch) Serialize() ([]byte, error) {
	if len(b.TargetClusterID) > 0xFFFF {
		return nil, fmt.Errorf("target cluster id too long: %d", len(b.TargetClusterID))
	}

	size := 1 + 2 + len(b.TargetClusterID) + 4
	for i := range b.Requests {
		r := &b.Requests[i]
		if len(r.ID) > 0xFFFF {
			return nil, fmt.Errorf("request id too long: %d", len(r.ID))
		}
		size += 2 + len(r.ID) + 1 + 4 + len(r.Key) + 4 + len(r.Value)
	}
	size += 4
	for i := range b.Responses {
		r := &b.Responses[i]
		if len(r.RequestID) > 0xFFFF {
			return nil, fmt.Errorf("response request id too long: %d", len(r.RequestID))
		}
		if len(r.Err) > 0xFFFF {
			return nil, fmt.Errorf("response error too long: %d", len(r.Err))
		}
		size += 2 + len(r.RequestID) + 4 + len(r.Value) + 1 + 2 + len(r.Err)
	}

	buf := make([]byte, 0, size)
	buf = append(buf, clusterBatchSerializationVersion)
	buf = appendString16(buf, b.TargetClusterID)

	buf = appendUint32(buf, uint32(len(b.Requests)))
	for i := range b.Requests {
		r := &b.Requests[i]
		buf = appendString16(buf, r.ID)
		buf = append(buf, byte(r.Op))
		buf = appendBytes32(buf, r.Key)
		buf = appendBytes32(buf, r.Value)
	}

	buf = appendUint32(buf, uint32(len(b.Responses)))
	for i := range b.Responses {
		r := &b.Responses[i]
		buf = appendString16(buf, r.RequestID)
		buf = appendBytes32(buf, r.Value)
		if r.Found {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
		buf = appendString16(buf, r.Err)
	}
	return buf, nil
}

func appendUint32(buf []byte, v uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return append(buf, b[:]...)
}

func appendString16(buf []byte, s string) []byte {
	var hdr [2]byte
	binary.BigEndian.PutUint16(hdr[:], uint16(len(s)))
	buf = append(buf, hdr[:]...)
	return append(buf, s...)
}

func appendBytes32(buf []byte, b []byte) []byte {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(b)))
	buf = append(buf, hdr[:]...)
	return append(buf, b...)
}

type Decision struct {
	SequenceNum uint64            `json:"sequence_num"`
	ClusterID   string            `json:"cluster_id"`
	RootDigest  [32]byte          `json:"root_digest"`
	Batches     []ClusterBatch    `json:"batches"`
	QC          crypto.QuorumCert `json:"qc"`
}

// CompactDecision is one batch + inclusion proof + QC for a specific target
type CompactDecision struct {
	SequenceNum     uint64                   `json:"sequence_num"`
	OriginClusterID string                   `json:"origin_cluster_id"`
	MerkleRoot      [32]byte                 `json:"merkle_root"`
	MerkleProof     []crypto.MerkleProofNode `json:"merkle_proof"`
	LeafIndex       int                      `json:"leaf_index"`
	QC              crypto.QuorumCert        `json:"qc"`
	Payload         ClusterBatch             `json:"payload"`
}

func BuildDecision(seqNum uint64, clusterID string, batches []ClusterBatch, qc crypto.QuorumCert) (*Decision, error) {
	items := make([][]byte, len(batches))
	for i, batch := range batches {
		data, err := batch.Serialize()
		if err != nil {
			return nil, fmt.Errorf("serialize batch %d: %w", i, err)
		}
		items[i] = data
	}

	tree := crypto.BuildMerkleTree(items)
	root := tree.Root()

	return &Decision{
		SequenceNum: seqNum,
		ClusterID:   clusterID,
		RootDigest:  root,
		Batches:     batches,
		QC:          qc,
	}, nil
}

func (d *Decision) ExtractCompact(batchIndex int) (*CompactDecision, error) {
	if batchIndex < 0 || batchIndex >= len(d.Batches) {
		return nil, fmt.Errorf("batch index %d out of range [0, %d)", batchIndex, len(d.Batches))
	}

	items := make([][]byte, len(d.Batches))
	for i, batch := range d.Batches {
		data, err := batch.Serialize()
		if err != nil {
			return nil, fmt.Errorf("serialize batch %d: %w", i, err)
		}
		items[i] = data
	}

	tree := crypto.BuildMerkleTree(items)
	proof, err := tree.GenerateProof(batchIndex)
	if err != nil {
		return nil, fmt.Errorf("generate proof: %w", err)
	}

	return &CompactDecision{
		SequenceNum:     d.SequenceNum,
		OriginClusterID: d.ClusterID,
		MerkleRoot:      d.RootDigest,
		MerkleProof:     proof,
		LeafIndex:       batchIndex,
		QC:              d.QC,
		Payload:         d.Batches[batchIndex],
	}, nil
}

// Verify: Merkle proof, QC digest == root, then QC signatures
func (cd *CompactDecision) Verify(publicKeys map[uint64]ed25519.PublicKey, clusterSize int) error {
	leafData, err := cd.Payload.Serialize()
	if err != nil {
		return fmt.Errorf("serialize payload: %w", err)
	}

	if !crypto.VerifyMerkleProof(leafData, cd.MerkleProof, cd.MerkleRoot) {
		return fmt.Errorf("merkle proof verification failed")
	}

	if cd.QC.Digest != cd.MerkleRoot {
		return fmt.Errorf("QC digest does not match merkle root")
	}

	return cd.QC.Verify(publicKeys, clusterSize)
}

const compactDecisionSerializationVersion = 1

func (cd *CompactDecision) Serialize() ([]byte, error) {
	if len(cd.OriginClusterID) > 0xFFFF {
		return nil, fmt.Errorf("origin cluster id too long: %d", len(cd.OriginClusterID))
	}
	if cd.LeafIndex < 0 {
		return nil, fmt.Errorf("negative leaf index: %d", cd.LeafIndex)
	}
	if len(cd.MerkleProof) > 0xFFFF {
		return nil, fmt.Errorf("too many proof nodes: %d", len(cd.MerkleProof))
	}
	if len(cd.QC.ClusterID) > 0xFFFF {
		return nil, fmt.Errorf("qc cluster id too long: %d", len(cd.QC.ClusterID))
	}
	if len(cd.QC.Signatures) > 0xFFFF {
		return nil, fmt.Errorf("too many qc signatures: %d", len(cd.QC.Signatures))
	}

	payloadBytes, err := cd.Payload.Serialize()
	if err != nil {
		return nil, fmt.Errorf("serialize payload: %w", err)
	}

	size := 1 + 8 + 2 + len(cd.OriginClusterID) + 32 + 4 + 2
	for _, n := range cd.MerkleProof {
		size += 2 + len(n.Hash) + 1
	}
	size += 2 + len(cd.QC.ClusterID) + 32 + 2
	for _, s := range cd.QC.Signatures {
		size += 8 + 2 + len(s.Signature)
	}
	size += 4 + len(payloadBytes)

	buf := make([]byte, 0, size)
	buf = append(buf, compactDecisionSerializationVersion)
	buf = appendUint64(buf, cd.SequenceNum)
	buf = appendString16(buf, cd.OriginClusterID)
	buf = append(buf, cd.MerkleRoot[:]...)
	buf = appendUint32(buf, uint32(cd.LeafIndex))

	buf = appendUint16(buf, uint16(len(cd.MerkleProof)))
	for _, n := range cd.MerkleProof {
		if len(n.Hash) > 0xFFFF {
			return nil, fmt.Errorf("proof hash too long: %d", len(n.Hash))
		}
		buf = appendBytes16(buf, n.Hash)
		if n.IsRight {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}

	buf = appendString16(buf, cd.QC.ClusterID)
	buf = append(buf, cd.QC.Digest[:]...)
	buf = appendUint16(buf, uint16(len(cd.QC.Signatures)))
	for _, s := range cd.QC.Signatures {
		if len(s.Signature) > 0xFFFF {
			return nil, fmt.Errorf("signature too long: %d", len(s.Signature))
		}
		buf = appendUint64(buf, s.NodeID)
		buf = appendBytes16(buf, s.Signature)
	}

	buf = appendBytes32(buf, payloadBytes)
	return buf, nil
}

func DeserializeCompactDecision(data []byte) (*CompactDecision, error) {
	d := decoder{data: data}
	if v, err := d.readByte(); err != nil {
		return nil, fmt.Errorf("read version: %w", err)
	} else if v != compactDecisionSerializationVersion {
		return nil, fmt.Errorf("unsupported compact decision version: %d", v)
	}

	cd := &CompactDecision{}
	var err error
	if cd.SequenceNum, err = d.readUint64(); err != nil {
		return nil, fmt.Errorf("read seqnum: %w", err)
	}
	if cd.OriginClusterID, err = d.readString16(); err != nil {
		return nil, fmt.Errorf("read origin id: %w", err)
	}
	if err := d.readFull(cd.MerkleRoot[:]); err != nil {
		return nil, fmt.Errorf("read merkle root: %w", err)
	}
	leafIdx, err := d.readUint32()
	if err != nil {
		return nil, fmt.Errorf("read leaf idx: %w", err)
	}
	cd.LeafIndex = int(leafIdx)

	proofCount, err := d.readUint16()
	if err != nil {
		return nil, fmt.Errorf("read proof count: %w", err)
	}
	cd.MerkleProof = make([]crypto.MerkleProofNode, proofCount)
	for i := range cd.MerkleProof {
		hash, err := d.readBytes16()
		if err != nil {
			return nil, fmt.Errorf("read proof hash %d: %w", i, err)
		}
		isRight, err := d.readByte()
		if err != nil {
			return nil, fmt.Errorf("read proof side %d: %w", i, err)
		}
		cd.MerkleProof[i] = crypto.MerkleProofNode{Hash: hash, IsRight: isRight == 1}
	}

	if cd.QC.ClusterID, err = d.readString16(); err != nil {
		return nil, fmt.Errorf("read qc cluster: %w", err)
	}
	if err := d.readFull(cd.QC.Digest[:]); err != nil {
		return nil, fmt.Errorf("read qc digest: %w", err)
	}
	sigCount, err := d.readUint16()
	if err != nil {
		return nil, fmt.Errorf("read qc sig count: %w", err)
	}
	cd.QC.Signatures = make([]crypto.NodeSignature, sigCount)
	for i := range cd.QC.Signatures {
		nodeID, err := d.readUint64()
		if err != nil {
			return nil, fmt.Errorf("read qc sig nodeid %d: %w", i, err)
		}
		sig, err := d.readBytes16()
		if err != nil {
			return nil, fmt.Errorf("read qc sig %d: %w", i, err)
		}
		cd.QC.Signatures[i] = crypto.NodeSignature{NodeID: nodeID, Signature: sig}
	}

	payloadBytes, err := d.readBytes32()
	if err != nil {
		return nil, fmt.Errorf("read payload: %w", err)
	}
	if err := cd.Payload.deserialize(payloadBytes); err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}

	return cd, nil
}

func (b *ClusterBatch) deserialize(data []byte) error {
	d := decoder{data: data}
	v, err := d.readByte()
	if err != nil {
		return err
	}
	if v != clusterBatchSerializationVersion {
		return fmt.Errorf("unsupported cluster batch version: %d", v)
	}
	if b.TargetClusterID, err = d.readString16(); err != nil {
		return err
	}
	reqCount, err := d.readUint32()
	if err != nil {
		return err
	}
	b.Requests = make([]Request, reqCount)
	for i := range b.Requests {
		r := &b.Requests[i]
		if r.ID, err = d.readString16(); err != nil {
			return err
		}
		op, err := d.readByte()
		if err != nil {
			return err
		}
		r.Op = OpType(op)
		if r.Key, err = d.readBytes32(); err != nil {
			return err
		}
		if r.Value, err = d.readBytes32(); err != nil {
			return err
		}
	}
	respCount, err := d.readUint32()
	if err != nil {
		return err
	}
	b.Responses = make([]Response, respCount)
	for i := range b.Responses {
		r := &b.Responses[i]
		if r.RequestID, err = d.readString16(); err != nil {
			return err
		}
		if r.Value, err = d.readBytes32(); err != nil {
			return err
		}
		found, err := d.readByte()
		if err != nil {
			return err
		}
		r.Found = found == 1
		if r.Err, err = d.readString16(); err != nil {
			return err
		}
	}
	return nil
}

func appendUint16(buf []byte, v uint16) []byte {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	return append(buf, b[:]...)
}

func appendUint64(buf []byte, v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return append(buf, b[:]...)
}

func appendBytes16(buf []byte, b []byte) []byte {
	var hdr [2]byte
	binary.BigEndian.PutUint16(hdr[:], uint16(len(b)))
	buf = append(buf, hdr[:]...)
	return append(buf, b...)
}

type decoder struct {
	data []byte
	off  int
}

func (d *decoder) readFull(dst []byte) error {
	if d.off+len(dst) > len(d.data) {
		return fmt.Errorf("short read: need %d at %d", len(dst), d.off)
	}
	copy(dst, d.data[d.off:d.off+len(dst)])
	d.off += len(dst)
	return nil
}

func (d *decoder) readByte() (byte, error) {
	if d.off >= len(d.data) {
		return 0, fmt.Errorf("short read at %d", d.off)
	}
	b := d.data[d.off]
	d.off++
	return b, nil
}

func (d *decoder) readUint16() (uint16, error) {
	if d.off+2 > len(d.data) {
		return 0, fmt.Errorf("short uint16 at %d", d.off)
	}
	v := binary.BigEndian.Uint16(d.data[d.off : d.off+2])
	d.off += 2
	return v, nil
}

func (d *decoder) readUint32() (uint32, error) {
	if d.off+4 > len(d.data) {
		return 0, fmt.Errorf("short uint32 at %d", d.off)
	}
	v := binary.BigEndian.Uint32(d.data[d.off : d.off+4])
	d.off += 4
	return v, nil
}

func (d *decoder) readUint64() (uint64, error) {
	if d.off+8 > len(d.data) {
		return 0, fmt.Errorf("short uint64 at %d", d.off)
	}
	v := binary.BigEndian.Uint64(d.data[d.off : d.off+8])
	d.off += 8
	return v, nil
}

func (d *decoder) readString16() (string, error) {
	n, err := d.readUint16()
	if err != nil {
		return "", err
	}
	if d.off+int(n) > len(d.data) {
		return "", fmt.Errorf("short string at %d", d.off)
	}
	s := string(d.data[d.off : d.off+int(n)])
	d.off += int(n)
	return s, nil
}

func (d *decoder) readBytes16() ([]byte, error) {
	n, err := d.readUint16()
	if err != nil {
		return nil, err
	}
	if d.off+int(n) > len(d.data) {
		return nil, fmt.Errorf("short bytes at %d", d.off)
	}
	b := make([]byte, n)
	copy(b, d.data[d.off:d.off+int(n)])
	d.off += int(n)
	return b, nil
}

func (d *decoder) readBytes32() ([]byte, error) {
	n, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	if d.off+int(n) > len(d.data) {
		return nil, fmt.Errorf("short bytes at %d", d.off)
	}
	b := make([]byte, n)
	copy(b, d.data[d.off:d.off+int(n)])
	d.off += int(n)
	return b, nil
}

// DecisionQueue is an append-only log with a cap-1 notify channel
type DecisionQueue struct {
	decisions []*CompactDecision
	notify    chan struct{}
}

func NewDecisionQueue() *DecisionQueue {
	return &DecisionQueue{
		notify: make(chan struct{}, 1),
	}
}

func (q *DecisionQueue) Append(cd *CompactDecision) {
	q.decisions = append(q.decisions, cd)
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *DecisionQueue) Get(index int) *CompactDecision {
	if index < 0 || index >= len(q.decisions) {
		return nil
	}
	return q.decisions[index]
}

func (q *DecisionQueue) Len() int {
	return len(q.decisions)
}

func (q *DecisionQueue) Notify() <-chan struct{} {
	return q.notify
}

package coordinator

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"testing"

	"github.com/zhuangy47/heraclius/internal/crypto"
	"github.com/zhuangy47/heraclius/internal/decision"
)

func TestShardForKey(t *testing.T) {
	c := &Coordinator{NumShards: 4}

	shard1 := c.shardForKey([]byte("key1"))
	shard2 := c.shardForKey([]byte("key1"))
	if shard1 != shard2 {
		t.Fatal("same key should map to same shard")
	}

	for i := 0; i < 100; i++ {
		key := []byte{byte(i), byte(i + 1), byte(i + 2)}
		shard := c.shardForKey(key)
		var idx int
		if _, err := fmt.Sscanf(shard, "shard-%d", &idx); err != nil {
			t.Fatalf("unexpected shard format: %s", shard)
		}
		if idx < 0 || idx >= 4 {
			t.Fatalf("shard index %d out of range", idx)
		}
	}
}

func TestAssemblePayload_ClientRequests(t *testing.T) {
	c := &Coordinator{
		NumShards:         2,
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}

	req1 := decision.Request{ID: "r1", Op: decision.OpGet, Key: []byte("key1")}
	req2 := decision.Request{ID: "r2", Op: decision.OpPut, Key: []byte("key2"), Value: []byte("val2")}

	raw1, _ := req1.Serialize()
	raw2, _ := req2.Serialize()

	payload, err := c.AssemblePayload([][]byte{raw1, raw2})
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}

	raws, err := decodeRequestEnvelope(payload)
	if err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if len(raws) != 2 {
		t.Fatalf("expected 2 client requests, got %d", len(raws))
	}
	got1, err := decision.DeserializeRequest(raws[0])
	if err != nil {
		t.Fatalf("deserialize req[0]: %v", err)
	}
	got2, err := decision.DeserializeRequest(raws[1])
	if err != nil {
		t.Fatalf("deserialize req[1]: %v", err)
	}
	if got1.ID != "r1" || got2.ID != "r2" {
		t.Error("request IDs don't match")
	}
}

func TestVerifyPayload_ValidClientRequests(t *testing.T) {
	c := &Coordinator{
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}

	req1 := decision.Request{ID: "r1", Op: decision.OpGet, Key: []byte("k1")}
	req2 := decision.Request{ID: "r2", Op: decision.OpPut, Key: []byte("k2"), Value: []byte("v2")}
	r1, _ := req1.Serialize()
	r2, _ := req2.Serialize()
	data, _ := c.AssemblePayload([][]byte{r1, r2})

	if err := c.VerifyPayload(data); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

func TestVerifyPayload_MissingRequestID(t *testing.T) {
	c := &Coordinator{
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}

	req := decision.Request{ID: "", Op: decision.OpGet, Key: []byte("k1")}
	r, _ := req.Serialize()
	data, _ := c.AssemblePayload([][]byte{r})

	if err := c.VerifyPayload(data); err == nil {
		t.Fatal("should reject request with empty ID")
	}
}

func TestVerifyPayload_InvalidOp(t *testing.T) {
	c := &Coordinator{
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}

	req := decision.Request{ID: "r1", Op: 99, Key: []byte("k1")}
	r, _ := req.Serialize()
	data, _ := c.AssemblePayload([][]byte{r})

	if err := c.VerifyPayload(data); err == nil {
		t.Fatal("should reject invalid operation type")
	}
}

func TestVerifyPayload_TruncatedEnvelope(t *testing.T) {
	c := &Coordinator{}
	if err := c.VerifyPayload([]byte{0x00}); err == nil {
		t.Fatal("should reject truncated envelope")
	}
}

func TestR3VerifyPayload_ShardResponseWithValidQC(t *testing.T) {
	keys, privKeys := generateTestKeys(4)

	c := &Coordinator{
		RemoteClusterKeys: map[string]ClusterKeyInfo{
			"shard-0": {PublicKeys: keys, ClusterSize: 4},
		},
	}
	logic := &r3Logic{c: c}

	cd := buildTestCompactDecision(t, "shard-0", keys, privKeys)
	cdBytes, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize cd: %v", err)
	}
	data := encodeR3Payload([][]byte{cdBytes})

	if err := logic.VerifyPayload(data); err != nil {
		t.Fatalf("verify shard response: %v", err)
	}
}

func TestR3VerifyPayload_ShardResponseUnknownCluster(t *testing.T) {
	keys, privKeys := generateTestKeys(4)

	c := &Coordinator{
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}
	logic := &r3Logic{c: c}

	cd := buildTestCompactDecision(t, "shard-unknown", keys, privKeys)
	cdBytes, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize cd: %v", err)
	}
	data := encodeR3Payload([][]byte{cdBytes})

	if err := logic.VerifyPayload(data); err == nil {
		t.Fatal("should reject compact decision from unknown cluster")
	}
}

func TestInspectRequest_ClientRequest(t *testing.T) {
	c := &Coordinator{}
	req := decision.Request{ID: "req-42", Op: decision.OpGet, Key: []byte("k")}
	data, _ := req.Serialize()

	clientID, reqID := c.InspectRequest(data)
	if clientID != "client" {
		t.Errorf("expected clientID 'client', got %q", clientID)
	}
	if reqID != "req-42" {
		t.Errorf("expected reqID 'req-42', got %q", reqID)
	}
}

func TestR3InspectRequest_ShardResponse(t *testing.T) {
	keys, privKeys := generateTestKeys(4)
	cd := buildTestCompactDecision(t, "shard-0", keys, privKeys)
	data, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize compact decision: %v", err)
	}

	logic := &r3Logic{c: &Coordinator{}}
	clientID, reqID := logic.InspectRequest(data)
	if clientID != "shard-0" {
		t.Errorf("expected clientID 'shard-0', got %q", clientID)
	}
	if reqID != fmt.Sprintf("cd-%d", cd.SequenceNum) {
		t.Errorf("unexpected reqID %q", reqID)
	}
}

func TestInspectRequest_InvalidData(t *testing.T) {
	c := &Coordinator{}
	clientID, _ := c.InspectRequest([]byte("not json"))
	if clientID != "unknown" {
		t.Errorf("expected clientID 'unknown', got %q", clientID)
	}
}

func generateTestKeys(n int) (map[uint64]ed25519.PublicKey, map[uint64]ed25519.PrivateKey) {
	pubKeys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)
	for i := uint64(1); i <= uint64(n); i++ {
		pub, priv, _ := ed25519.GenerateKey(rand.Reader)
		pubKeys[i] = pub
		privKeys[i] = priv
	}
	return pubKeys, privKeys
}

func buildTestCompactDecision(t *testing.T, clusterID string, pubKeys map[uint64]ed25519.PublicKey, privKeys map[uint64]ed25519.PrivateKey) *decision.CompactDecision {
	t.Helper()

	batches := []decision.ClusterBatch{
		{
			TargetClusterID: "coord-0",
			Responses: []decision.Response{
				{RequestID: "r1", Value: []byte("v1"), Found: true},
			},
		},
	}

	items := make([][]byte, len(batches))
	for i, b := range batches {
		data, _ := b.Serialize()
		items[i] = data
	}
	tree := crypto.BuildMerkleTree(items)
	root := tree.Root()

	sigs := make([]crypto.NodeSignature, 0, 3)
	for i := uint64(1); i <= 3; i++ {
		sigs = append(sigs, crypto.SignDigest(i, privKeys[i], root))
	}
	qc := crypto.NewQuorumCert(clusterID, root, sigs)

	dec, err := decision.BuildDecision(1, clusterID, batches, qc)
	if err != nil {
		t.Fatalf("build decision: %v", err)
	}

	cd, err := dec.ExtractCompact(0)
	if err != nil {
		t.Fatalf("extract compact: %v", err)
	}

	return cd
}

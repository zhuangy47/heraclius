package shard

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/zhuangy47/heraclius/internal/crypto"
	"github.com/zhuangy47/heraclius/internal/decision"
	"github.com/zhuangy47/heraclius/internal/store"
)

func TestDeriveResponses_Get(t *testing.T) {
	s := &Shard{KV: store.New()}
	s.KV.Put([]byte("existing"), []byte("value1"))

	reqs := []decision.Request{
		{ID: "r1", Op: decision.OpGet, Key: []byte("existing")},
		{ID: "r2", Op: decision.OpGet, Key: []byte("missing")},
	}

	responses := s.deriveResponses(reqs)

	if len(responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(responses))
	}

	if responses[0].RequestID != "r1" {
		t.Errorf("expected request ID 'r1', got %q", responses[0].RequestID)
	}
	if !responses[0].Found {
		t.Error("expected found=true for existing key")
	}
	if string(responses[0].Value) != "value1" {
		t.Errorf("expected value 'value1', got %q", responses[0].Value)
	}

	if responses[1].Found {
		t.Error("expected found=false for missing key")
	}
}

func TestDeriveResponses_Put(t *testing.T) {
	s := &Shard{KV: store.New()}

	reqs := []decision.Request{
		{ID: "r1", Op: decision.OpPut, Key: []byte("key1"), Value: []byte("val1")},
	}

	responses := s.deriveResponses(reqs)

	if len(responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(responses))
	}
	if !responses[0].Applied {
		t.Error("PUT response should have Applied=true")
	}

	_, found := s.KV.Get([]byte("key1"))
	if found {
		t.Fatal("PUT should not be applied during deriveResponses")
	}
}

func TestDeriveResponses_UnknownOp(t *testing.T) {
	s := &Shard{KV: store.New()}

	reqs := []decision.Request{
		{ID: "r1", Op: 99, Key: []byte("key1")},
	}

	responses := s.deriveResponses(reqs)
	if len(responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(responses))
	}
	if responses[0].Found || responses[0].Applied {
		t.Error("unknown op should produce empty response")
	}
}

func TestVerifyPayload_Valid(t *testing.T) {
	coordKeys, coordPrivKeys := generateTestKeys(4)

	s := &Shard{
		KV: store.New(),
		RemoteClusterKeys: map[string]ClusterKeyInfo{
			"coord-0": {PublicKeys: coordKeys, ClusterSize: 4},
		},
	}
	s.KV.Put([]byte("key1"), []byte("value1"))

	cd := buildCoordCompactDecision(t, "coord-0", coordKeys, coordPrivKeys, []decision.Request{
		{ID: "r1", Op: decision.OpGet, Key: []byte("key1")},
	})

	responses := s.deriveResponses(cd.Payload.Requests)
	cdBytes, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize cd: %v", err)
	}
	data := encodeShardPayload([][]byte{cdBytes}, []coordinatorResponse{{
		CoordinatorClusterID: cd.OriginClusterID,
		Responses:            responses,
	}})

	if err := s.VerifyPayload(data); err != nil {
		t.Fatalf("verify payload: %v", err)
	}
}

func TestVerifyPayload_MismatchedResponses(t *testing.T) {
	coordKeys, coordPrivKeys := generateTestKeys(4)

	s := &Shard{
		KV: store.New(),
		RemoteClusterKeys: map[string]ClusterKeyInfo{
			"coord-0": {PublicKeys: coordKeys, ClusterSize: 4},
		},
	}

	cd := buildCoordCompactDecision(t, "coord-0", coordKeys, coordPrivKeys, []decision.Request{
		{ID: "r1", Op: decision.OpGet, Key: []byte("key1")},
	})

	cdBytes, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize cd: %v", err)
	}
	data := encodeShardPayload([][]byte{cdBytes}, []coordinatorResponse{{
		CoordinatorClusterID: cd.OriginClusterID,
		Responses: []shardResponse{
			{RequestID: "r1", Value: []byte("fake"), Found: true},
		},
	}})

	if err := s.VerifyPayload(data); err == nil {
		t.Fatal("should reject mismatched responses")
	}
}

func TestVerifyPayload_CountMismatch(t *testing.T) {
	s := &Shard{
		KV:                store.New(),
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}

	data := encodeShardPayload(
		[][]byte{nil, nil},
		[]coordinatorResponse{{CoordinatorClusterID: "x"}},
	)

	if err := s.VerifyPayload(data); err == nil {
		t.Fatal("should reject count mismatch")
	}
}

func TestVerifyPayload_InvalidEnvelope(t *testing.T) {
	s := &Shard{}
	if err := s.VerifyPayload([]byte("not a valid envelope")); err == nil {
		t.Fatal("should reject invalid envelope")
	}
}

func TestVerifyPayload_UnknownCoordinator(t *testing.T) {
	coordKeys, coordPrivKeys := generateTestKeys(4)

	s := &Shard{
		KV:                store.New(),
		RemoteClusterKeys: make(map[string]ClusterKeyInfo),
	}

	cd := buildCoordCompactDecision(t, "coord-unknown", coordKeys, coordPrivKeys, []decision.Request{
		{ID: "r1", Op: decision.OpGet, Key: []byte("k")},
	})

	responses := s.deriveResponses(cd.Payload.Requests)
	cdBytes, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize cd: %v", err)
	}
	data := encodeShardPayload([][]byte{cdBytes}, []coordinatorResponse{{
		CoordinatorClusterID: cd.OriginClusterID,
		Responses:            responses,
	}})

	if err := s.VerifyPayload(data); err == nil {
		t.Fatal("should reject compact decision from unknown coordinator")
	}
}

func TestInspectRequest_ValidCompactDecision(t *testing.T) {
	coordKeys, coordPrivKeys := generateTestKeys(4)
	cd := buildCoordCompactDecision(t, "coord-0", coordKeys, coordPrivKeys, []decision.Request{
		{ID: "r1", Op: decision.OpGet, Key: []byte("k")},
	})

	data, _ := cd.Serialize()
	s := &Shard{}

	clientID, reqID := s.InspectRequest(data)
	if clientID != "coord-0" {
		t.Errorf("expected clientID 'coord-0', got %q", clientID)
	}
	if reqID != "cd-1" {
		t.Errorf("expected reqID 'cd-1', got %q", reqID)
	}
}

func TestInspectRequest_InvalidData(t *testing.T) {
	s := &Shard{}
	clientID, _ := s.InspectRequest([]byte("not valid"))
	if clientID != "coordinator" {
		t.Errorf("expected clientID 'coordinator', got %q", clientID)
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

func buildCoordCompactDecision(t *testing.T, clusterID string, pubKeys map[uint64]ed25519.PublicKey, privKeys map[uint64]ed25519.PrivateKey, reqs []decision.Request) *decision.CompactDecision {
	t.Helper()

	batches := []decision.ClusterBatch{
		{
			TargetClusterID: "shard-0",
			Requests:        reqs,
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

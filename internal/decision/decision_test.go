package decision

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/zhuangy47/heraclius/internal/crypto"
)

func TestBuildDecision_ExtractCompact(t *testing.T) {
	batches := []ClusterBatch{
		{
			TargetClusterID: "shard-0",
			Requests: []Request{
				{ID: "req-1", Op: OpGet, Key: []byte("key1")},
			},
		},
		{
			TargetClusterID: "shard-1",
			Requests: []Request{
				{ID: "req-2", Op: OpPut, Key: []byte("key2"), Value: []byte("val2")},
			},
		},
		{
			TargetClusterID: "shard-2",
			Requests: []Request{
				{ID: "req-3", Op: OpGet, Key: []byte("key3")},
			},
		},
	}

	keys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)
	for i := uint64(1); i <= 4; i++ {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = pub
		privKeys[i] = priv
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

	qc := crypto.NewQuorumCert("coord-0", root, sigs)

	dec, err := BuildDecision(1, "coord-0", batches, qc)
	if err != nil {
		t.Fatalf("build decision: %v", err)
	}

	if dec.RootDigest != root {
		t.Error("decision root digest mismatch")
	}

	for i := range batches {
		cd, err := dec.ExtractCompact(i)
		if err != nil {
			t.Fatalf("extract compact %d: %v", i, err)
		}

		if cd.MerkleRoot != root {
			t.Errorf("compact %d: merkle root mismatch", i)
		}

		if cd.Payload.TargetClusterID != batches[i].TargetClusterID {
			t.Errorf("compact %d: wrong target cluster", i)
		}

		if err := cd.Verify(keys, 4); err != nil {
			t.Errorf("compact %d: verify failed: %v", i, err)
		}
	}
}

func TestCompactDecision_SerializeDeserialize(t *testing.T) {
	cd := &CompactDecision{
		SequenceNum:     42,
		OriginClusterID: "coord-0",
		MerkleRoot:      [32]byte{1, 2, 3},
		Payload: ClusterBatch{
			TargetClusterID: "shard-0",
			Requests: []Request{
				{ID: "req-1", Op: OpGet, Key: []byte("key1")},
			},
		},
	}

	data, err := cd.Serialize()
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}

	cd2, err := DeserializeCompactDecision(data)
	if err != nil {
		t.Fatalf("deserialize: %v", err)
	}

	if cd2.SequenceNum != cd.SequenceNum {
		t.Error("sequence num mismatch")
	}
	if cd2.OriginClusterID != cd.OriginClusterID {
		t.Error("origin cluster mismatch")
	}
	if cd2.Payload.TargetClusterID != cd.Payload.TargetClusterID {
		t.Error("payload target cluster mismatch")
	}
	if len(cd2.Payload.Requests) != 1 || cd2.Payload.Requests[0].ID != "req-1" {
		t.Error("payload requests mismatch")
	}
}

func TestCompactDecision_RejectsTamperedPayload(t *testing.T) {
	batches := []ClusterBatch{
		{TargetClusterID: "shard-0", Requests: []Request{{ID: "r1", Op: OpGet, Key: []byte("k1")}}},
		{TargetClusterID: "shard-1", Requests: []Request{{ID: "r2", Op: OpGet, Key: []byte("k2")}}},
	}

	keys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)
	for i := uint64(1); i <= 4; i++ {
		pub, priv, _ := ed25519.GenerateKey(rand.Reader)
		keys[i] = pub
		privKeys[i] = priv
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
	qc := crypto.NewQuorumCert("coord-0", root, sigs)

	dec, _ := BuildDecision(1, "coord-0", batches, qc)
	cd, _ := dec.ExtractCompact(0)

	cd.Payload.Requests[0].Key = []byte("tampered")

	err := cd.Verify(keys, 4)
	if err == nil {
		t.Fatal("should reject tampered payload")
	}
}

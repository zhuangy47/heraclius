package crypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"testing"
)

func TestQuorumCert_VerifyValid(t *testing.T) {
	// 4 nodes (f=1), quorum = 3
	keys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)

	for i := uint64(1); i <= 4; i++ {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate key %d: %v", i, err)
		}
		keys[i] = pub
		privKeys[i] = priv
	}

	digest := sha256.Sum256([]byte("test decision"))

	sigs := make([]NodeSignature, 0, 3)
	for i := uint64(1); i <= 3; i++ {
		sigs = append(sigs, SignDigest(i, privKeys[i], digest))
	}

	qc := NewQuorumCert("cluster-1", digest, sigs)

	if err := qc.Verify(keys, 4); err != nil {
		t.Fatalf("verify QC: %v", err)
	}
}

func TestQuorumCert_RejectsInsufficientSignatures(t *testing.T) {
	keys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)

	for i := uint64(1); i <= 4; i++ {
		pub, priv, _ := ed25519.GenerateKey(rand.Reader)
		keys[i] = pub
		privKeys[i] = priv
	}

	digest := sha256.Sum256([]byte("test"))

	sigs := []NodeSignature{
		SignDigest(1, privKeys[1], digest),
		SignDigest(2, privKeys[2], digest),
	}

	qc := NewQuorumCert("cluster-1", digest, sigs)
	if err := qc.Verify(keys, 4); err == nil {
		t.Fatal("should reject insufficient signatures")
	}
}

func TestQuorumCert_RejectsInvalidSignature(t *testing.T) {
	keys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)

	for i := uint64(1); i <= 4; i++ {
		pub, priv, _ := ed25519.GenerateKey(rand.Reader)
		keys[i] = pub
		privKeys[i] = priv
	}

	digest := sha256.Sum256([]byte("test"))
	wrongDigest := sha256.Sum256([]byte("wrong"))

	sigs := []NodeSignature{
		SignDigest(1, privKeys[1], digest),
		SignDigest(2, privKeys[2], digest),
		SignDigest(3, privKeys[3], wrongDigest),
	}

	qc := NewQuorumCert("cluster-1", digest, sigs)
	if err := qc.Verify(keys, 4); err == nil {
		t.Fatal("should reject invalid signature")
	}
}

func TestQuorumCert_RejectsDuplicateSignatures(t *testing.T) {
	keys := make(map[uint64]ed25519.PublicKey)
	privKeys := make(map[uint64]ed25519.PrivateKey)

	for i := uint64(1); i <= 4; i++ {
		pub, priv, _ := ed25519.GenerateKey(rand.Reader)
		keys[i] = pub
		privKeys[i] = priv
	}

	digest := sha256.Sum256([]byte("test"))

	sigs := []NodeSignature{
		SignDigest(1, privKeys[1], digest),
		SignDigest(1, privKeys[1], digest), // duplicate
		SignDigest(2, privKeys[2], digest),
	}

	qc := NewQuorumCert("cluster-1", digest, sigs)
	if err := qc.Verify(keys, 4); err == nil {
		t.Fatal("should reject duplicate signatures")
	}
}

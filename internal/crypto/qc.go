package crypto

import (
	"crypto/ed25519"
	"errors"
	"fmt"
)

type NodeSignature struct {
	NodeID    uint64 `json:"node_id"`
	Signature []byte `json:"signature"`
}

// QuorumCert aggregates 2f+1 node signatures over a decided digest
type QuorumCert struct {
	ClusterID  string          `json:"cluster_id"`
	Digest     [32]byte        `json:"digest"`
	Signatures []NodeSignature `json:"signatures"`
}

func NewQuorumCert(clusterID string, digest [32]byte, sigs []NodeSignature) QuorumCert {
	return QuorumCert{
		ClusterID:  clusterID,
		Digest:     digest,
		Signatures: sigs,
	}
}

// Verify requires 2f+1 distinct, known-signer, valid signatures over qc.Digest
func (qc *QuorumCert) Verify(publicKeys map[uint64]ed25519.PublicKey, clusterSize int) error {
	f := (clusterSize - 1) / 3
	quorum := 2*f + 1

	if len(qc.Signatures) < quorum {
		return fmt.Errorf("insufficient signatures: got %d, need %d", len(qc.Signatures), quorum)
	}

	seen := make(map[uint64]bool)
	validCount := 0

	for _, sig := range qc.Signatures {
		if seen[sig.NodeID] {
			return fmt.Errorf("duplicate signature from node %d", sig.NodeID)
		}
		seen[sig.NodeID] = true

		pubKey, ok := publicKeys[sig.NodeID]
		if !ok {
			return fmt.Errorf("unknown node %d in signature", sig.NodeID)
		}

		if !Verify(pubKey, qc.Digest[:], sig.Signature) {
			return fmt.Errorf("invalid signature from node %d", sig.NodeID)
		}
		validCount++
	}

	if validCount < quorum {
		return fmt.Errorf("insufficient valid signatures: got %d, need %d", validCount, quorum)
	}

	return nil
}

func SignDigest(nodeID uint64, privKey ed25519.PrivateKey, digest [32]byte) NodeSignature {
	return NodeSignature{
		NodeID:    nodeID,
		Signature: Sign(privKey, digest[:]),
	}
}

func VerifyNodeSignature(sig NodeSignature, pubKey ed25519.PublicKey, digest [32]byte) error {
	if !Verify(pubKey, digest[:], sig.Signature) {
		return errors.New("invalid signature")
	}
	return nil
}

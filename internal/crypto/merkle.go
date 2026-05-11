package crypto

import (
	"bytes"
	"crypto/sha256"
	"errors"
)

type MerkleTree struct {
	Leaves [][]byte
	Layers [][][]byte
}

// BuildMerkleTree pairs nodes and duplicates the last node on odd layers
func BuildMerkleTree(items [][]byte) *MerkleTree {
	if len(items) == 0 {
		return &MerkleTree{}
	}

	leaves := make([][]byte, len(items))
	for i, item := range items {
		h := sha256.Sum256(item)
		leaves[i] = h[:]
	}

	layers := [][][]byte{leaves}
	current := leaves

	for len(current) > 1 {
		next := make([][]byte, 0, (len(current)+1)/2)
		for i := 0; i < len(current); i += 2 {
			left := current[i]
			var right []byte
			if i+1 < len(current) {
				right = current[i+1]
			} else {
				right = left
			}
			h := sha256.Sum256(append(left, right...))
			next = append(next, h[:])
		}
		layers = append(layers, next)
		current = next
	}

	return &MerkleTree{Leaves: leaves, Layers: layers}
}

func (t *MerkleTree) Root() [32]byte {
	if len(t.Layers) == 0 {
		return [32]byte{}
	}
	top := t.Layers[len(t.Layers)-1]
	var root [32]byte
	copy(root[:], top[0])
	return root
}

type MerkleProofNode struct {
	Hash    []byte
	IsRight bool // sibling is right => current is left child
}

func (t *MerkleTree) GenerateProof(leafIndex int) ([]MerkleProofNode, error) {
	if leafIndex < 0 || leafIndex >= len(t.Leaves) {
		return nil, errors.New("leaf index out of range")
	}

	var proof []MerkleProofNode
	idx := leafIndex

	for layer := 0; layer < len(t.Layers)-1; layer++ {
		nodes := t.Layers[layer]
		var siblingIdx int
		var isRight bool

		if idx%2 == 0 {
			siblingIdx = idx + 1
			isRight = true
		} else {
			siblingIdx = idx - 1
			isRight = false
		}

		// odd layer width: node is its own sibling
		if siblingIdx >= len(nodes) {
			siblingIdx = idx
		}

		proof = append(proof, MerkleProofNode{
			Hash:    nodes[siblingIdx],
			IsRight: isRight,
		})

		idx /= 2
	}

	return proof, nil
}

func VerifyMerkleProof(leafData []byte, proof []MerkleProofNode, root [32]byte) bool {
	leafHash := sha256.Sum256(leafData)
	current := leafHash[:]

	for _, node := range proof {
		var combined []byte
		if node.IsRight {
			combined = append(current, node.Hash...)
		} else {
			combined = append(node.Hash, current...)
		}
		h := sha256.Sum256(combined)
		current = h[:]
	}

	return bytes.Equal(current, root[:])
}

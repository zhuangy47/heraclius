package crypto

import (
	"testing"
)

func TestBuildMerkleTree_SingleItem(t *testing.T) {
	items := [][]byte{[]byte("hello")}
	tree := BuildMerkleTree(items)

	if len(tree.Leaves) != 1 {
		t.Fatalf("expected 1 leaf, got %d", len(tree.Leaves))
	}

	root := tree.Root()
	if root == [32]byte{} {
		t.Fatal("root should not be zero")
	}
}

func TestBuildMerkleTree_MultipleItems(t *testing.T) {
	items := [][]byte{
		[]byte("alice"),
		[]byte("bob"),
		[]byte("charlie"),
		[]byte("dave"),
	}
	tree := BuildMerkleTree(items)

	if len(tree.Leaves) != 4 {
		t.Fatalf("expected 4 leaves, got %d", len(tree.Leaves))
	}

	root := tree.Root()
	if root == [32]byte{} {
		t.Fatal("root should not be zero")
	}
}

func TestMerkleProof_VerifiesCorrectly(t *testing.T) {
	items := [][]byte{
		[]byte("shard-0-batch"),
		[]byte("shard-1-batch"),
		[]byte("shard-2-batch"),
		[]byte("shard-3-batch"),
	}
	tree := BuildMerkleTree(items)
	root := tree.Root()

	for i, item := range items {
		proof, err := tree.GenerateProof(i)
		if err != nil {
			t.Fatalf("generate proof for leaf %d: %v", i, err)
		}
		if !VerifyMerkleProof(item, proof, root) {
			t.Errorf("proof verification failed for leaf %d", i)
		}
	}
}

func TestMerkleProof_RejectsTamperedData(t *testing.T) {
	items := [][]byte{
		[]byte("original-data-0"),
		[]byte("original-data-1"),
		[]byte("original-data-2"),
	}
	tree := BuildMerkleTree(items)
	root := tree.Root()

	proof, err := tree.GenerateProof(0)
	if err != nil {
		t.Fatalf("generate proof: %v", err)
	}

	tampered := []byte("tampered-data-0")
	if VerifyMerkleProof(tampered, proof, root) {
		t.Error("proof should not verify for tampered data")
	}
}

func TestMerkleProof_OddNumberOfLeaves(t *testing.T) {
	items := [][]byte{
		[]byte("a"),
		[]byte("b"),
		[]byte("c"),
	}
	tree := BuildMerkleTree(items)
	root := tree.Root()

	for i, item := range items {
		proof, err := tree.GenerateProof(i)
		if err != nil {
			t.Fatalf("generate proof for leaf %d: %v", i, err)
		}
		if !VerifyMerkleProof(item, proof, root) {
			t.Errorf("proof verification failed for leaf %d", i)
		}
	}
}

func TestMerkleTree_Empty(t *testing.T) {
	tree := BuildMerkleTree(nil)
	root := tree.Root()
	if root != [32]byte{} {
		t.Error("empty tree should have zero root")
	}
}

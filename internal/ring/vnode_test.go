package ring

import (
	"fmt"
	"testing"
)

func TestNewTree(t *testing.T) {
	// Arrange + Act
	tree := NewTree()

	// Assert: the constructor returns a ready-to-use tree with its inner
	// red-black tree initialized.
	if tree.Tree == nil {
		t.Fatal("expected inner tree to not be nil")
	}
}

func TestInsert(t *testing.T) {
	// Arrange
	tree := NewTree()
	node := NewNode("node1", "10.0.0.1")

	// Act
	tree.Insert(node, 3)

	// Assert
	if tree.Tree.Size() != 3 {
		t.Errorf("expected 3 vnodes, got %d", tree.Tree.Size())
	}
}

func TestInsertMultipleNodes(t *testing.T) {
	// Arrange
	tree := NewTree()
	node1 := NewNode("node1", "10.0.0.1")
	node2 := NewNode("node2", "10.0.0.2")

	// Act
	tree.Insert(node1, 3)
	tree.Insert(node2, 3)

	// Assert
	if tree.Tree.Size() != 6 {
		t.Errorf("expected 6 vnodes, got %d", tree.Tree.Size())
	}
}

func TestRemove(t *testing.T) {
	// Arrange
	tree := NewTree()
	node := NewNode("node1", "10.0.0.1")
	tree.Insert(node, 3)

	// Act
	tree.Remove(node, 3)

	// Assert
	if tree.Tree.Size() != 0 {
		t.Errorf("expected 0 vnodes, got %d", tree.Tree.Size())
	}
}

func TestNodeRemoveOnlyRemovesTargetNode(t *testing.T) {
	// Arrange
	tree := NewTree()
	node1 := NewNode("node1", "10.0.0.1")
	node2 := NewNode("node2", "10.0.0.2")
	tree.Insert(node1, 3)
	tree.Insert(node2, 3)

	// Act
	tree.Remove(node1, 3)

	// Assert
	if tree.Tree.Size() != 3 {
		t.Errorf("expected 3 vnodes, got %d", tree.Tree.Size())
	}
}

func TestGetNextReturnsCeilingVNode(t *testing.T) {
	// Arrange
	tree := NewTree()
	node := NewNode("node1", "10.0.0.1")
	tree.Insert(node, 150)

	// Act
	vnode, found := tree.GetNext(0)

	// Assert
	if !found {
		t.Fatal("expected to find a vnode")
	}
	if vnode.Node.ID != "node1" {
		t.Errorf("expected node1, got %s", vnode.Node.ID)
	}
}

func TestGetNextWrapsAround(t *testing.T) {
	// Arrange
	tree := NewTree()
	node := NewNode("node1", "10.0.0.1")
	tree.Insert(node, 150)

	// Act
	vnode, found := tree.GetNext(^uint32(0))

	// Assert
	if !found {
		t.Fatal("expected wraparound to return first vnode")
	}
	if vnode.Node.ID != "node1" {
		t.Errorf("expected node1, got %s", vnode.Node.ID)
	}
}

func TestGetNextEmptyTree(t *testing.T) {
	// Arrange
	tree := NewTree()

	// Act
	vnode, found := tree.GetNext(0)

	// Assert
	if found {
		t.Fatal("expected no vnode from empty tree")
	}
	if vnode != nil {
		t.Fatal("expected nil vnode from empty tree")
	}
}

func TestComputeHash(t *testing.T) {
	// Arrange
	key := "node1#0"

	// Act
	hash1 := computeHash(key)
	hash2 := computeHash(key)

	// Assert
	if hash1 != hash2 {
		t.Errorf("expected deterministic hash, got %d and %d", hash1, hash2)
	}
}

func TestComputeHashDifferentInputs(t *testing.T) {
	// Arrange
	key1 := "node1#0"
	key2 := "node1#1"

	// Act
	hash1 := computeHash(key1)
	hash2 := computeHash(key2)

	// Assert
	if hash1 == hash2 {
		t.Error("expected different hashes for different inputs")
	}
}

func TestGenerateHashInput(t *testing.T) {
	// Arrange + Act
	result := generateHashInput("node1", 5)

	// Assert
	if result != "node1#5" {
		t.Errorf("expected node1#5, got %s", result)
	}
}

func TestGenerateHashInputAllReplicas(t *testing.T) {
	// Arrange
	replicas := 3

	for i := 0; i < replicas; i++ {
		// Act
		result := generateHashInput("node1", i)

		// Assert
		expected := fmt.Sprintf("node1#%d", i)
		if result != expected {
			t.Errorf("expected %s, got %s", expected, result)
		}
	}
}

// Tree-level view of a hash collision: the lowest node ID holds the point
// whichever order the two inserts arrive in, and removing either node leaves
// the other one holding it.
func TestTreeCollisionTieBreak(t *testing.T) {
	a, b := NewNode(collidingA, "a"), NewNode(collidingB, "b")
	hash := computeHash(generateHashInput(collidingA, 0))

	for _, tc := range []struct {
		name   string
		order  []*Node
		remove *Node
		want   string
	}{
		{"a then b, remove a", []*Node{a, b}, a, collidingB},
		{"b then a, remove a", []*Node{b, a}, a, collidingB},
		{"a then b, remove b", []*Node{a, b}, b, collidingA},
		{"b then a, remove b", []*Node{b, a}, b, collidingA},
	} {
		tree := NewTree()
		for _, n := range tc.order {
			tree.Insert(n, 1)
		}
		if v, _ := tree.GetNext(hash); v.Node.ID != collidingA {
			t.Errorf("%s: owner before removal = %s, want %s", tc.name, v.Node.ID, collidingA)
		}

		tree.Remove(tc.remove, 1)

		v, ok := tree.GetNext(hash)
		if !ok || v.Node.ID != tc.want || v.Hash != hash {
			t.Fatalf("%s: owner after removal = %+v, want %s", tc.name, v, tc.want)
		}
		tree.Remove(v.Node, 1)
		if v, ok := tree.GetNext(hash); ok {
			t.Errorf("%s: tree still holds %s after removing both", tc.name, v.Node.ID)
		}
	}
}

// Three claimants on one point (forced, since a real triple collision is
// impractical to find): owners are promoted lowest ID first, re-inserting a
// claimant does not duplicate it, and removing a shadowed claimant leaves
// the owner alone.
func TestTreeCollisionManyClaimants(t *testing.T) {
	const hash = 42
	tree := NewTree()
	for _, id := range []string{"c", "a", "b", "a", "c"} {
		tree.insertVNode(&VNode{Hash: hash, Node: NewNode(id, id)})
	}
	if got := len(tree.shadowed[hash]); got != 2 {
		t.Fatalf("shadowed claimants = %d, want 2", got)
	}

	tree.removeVNode(hash, "b")
	tree.insertVNode(&VNode{Hash: hash, Node: NewNode("b", "b")})
	for _, want := range []string{"a", "b", "c"} {
		v, ok := tree.GetNext(hash)
		if !ok || v.Node.ID != want {
			t.Fatalf("owner = %+v, want %s", v, want)
		}
		tree.removeVNode(hash, want)
	}
	if tree.Tree.Size() != 0 || len(tree.shadowed) != 0 {
		t.Errorf("tree not empty: size %d, shadowed %v", tree.Tree.Size(), tree.shadowed)
	}
}

// A node whose own vnodes land on one point (forced; a real self-collision
// needs tens of thousands of vnodes) while a higher-ID node is shadowed
// there. Removing the first node promotes the shadowed claimant on the first
// copy of the hash; the second copy must not then delete the promoted vnode
// (issue #218). The order of the collisions elsewhere must not matter either.
func TestTreeSelfCollisionKeepsPromotedClaimant(t *testing.T) {
	const hash = 7
	for _, tc := range []struct {
		name      string
		otherSpot bool // a second, unrelated collision stays in shadowed
	}{
		{"only collision", false},
		{"with another collision", true},
	} {
		tree := NewTree()
		a, b := NewNode("a", "a"), NewNode("b", "b")
		tree.insertHashes(a, []uint32{hash, 99, hash})
		tree.insertHashes(b, []uint32{hash, 100})
		if tc.otherSpot {
			tree.insertHashes(NewNode("c", "c"), []uint32{100})
		}

		tree.removeHashes("a", []uint32{hash, 99, hash})

		v, ok := tree.Tree.Get(int(hash))
		if !ok || v.(*VNode).Node.ID != "b" {
			t.Fatalf("%s: owner of %d after removing a = %v (found %v), want b", tc.name, hash, v, ok)
		}
		if _, ok := tree.Tree.Get(99); ok {
			t.Errorf("%s: a's vnode at 99 survived its removal", tc.name)
		}
	}
}

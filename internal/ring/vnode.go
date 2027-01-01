package ring

import (
	"fmt"

	"github.com/emirpasic/gods/trees/redblacktree"
	"github.com/twmb/murmur3"
)

type Tree struct {
	Tree *redblacktree.Tree
	// shadowed holds the vnodes that lost a hash collision: when two nodes'
	// vnodes land on the same point, the lowest node ID owns it in Tree and
	// the others wait here. Removing the owner promotes the lowest waiting
	// claimant, so ownership is a function of membership alone, never of the
	// order nodes joined or left. Empty unless a collision has happened.
	shadowed map[uint32][]*VNode
}

type VNode struct {
	Node *Node
	Hash uint32
}

func NewTree() *Tree {
	return &Tree{
		Tree:     redblacktree.NewWithIntComparator(),
		shadowed: make(map[uint32][]*VNode),
	}
}

func (t *Tree) Insert(node *Node, replicas int) {
	t.insertHashes(node, vnodeHashes(node.ID, replicas))
}

// vnodeHashes returns the ring positions of nodeID's first n vnodes. The
// ring computes them before taking its write lock, so hashing never extends
// the time readers wait on a membership change.
func vnodeHashes(nodeID string, n int) []uint32 {
	hashes := make([]uint32, n)
	for i := range hashes {
		hashes[i] = computeHash(generateHashInput(nodeID, i))
	}
	return hashes
}

func (t *Tree) insertHashes(node *Node, hashes []uint32) {
	for _, hash := range hashes {
		t.insertVNode(&VNode{Hash: hash, Node: node})
	}
}

// insertVNode places vn at its hash, resolving a collision with another
// node's vnode by node ID: the lower ID owns the point and the other is
// shadowed until the owner leaves.
func (t *Tree) insertVNode(vn *VNode) {
	existing, found := t.Tree.Get(int(vn.Hash))
	if !found {
		t.Tree.Put(int(vn.Hash), vn)
		return
	}
	owner := existing.(*VNode)
	if owner.Node.ID == vn.Node.ID {
		t.Tree.Put(int(vn.Hash), vn)
		return
	}
	loser := vn
	if vn.Node.ID < owner.Node.ID {
		t.Tree.Put(int(vn.Hash), vn)
		loser = owner
	}
	t.shadowed[vn.Hash] = append(dropNode(t.shadowed[vn.Hash], loser.Node.ID), loser)
}

func (t *Tree) Remove(node *Node, replicas int) {
	t.removeHashes(node.ID, vnodeHashes(node.ID, replicas))
}

// removeHashes deletes nodeID's vnodes at hashes. With no collision anywhere
// in the tree, every point a member hashed to is its own, so each one is
// deleted outright. The check runs once, before any removal: a node whose
// own vnodes share a point lists that hash twice, and removing the first
// copy can promote a shadowed claimant and empty the shadowed map. A check
// per hash would then take the fast path for the second copy and delete the
// promoted node's vnode (issue #218). Once a collision is known, every hash
// goes through removeVNode, which checks the owner.
func (t *Tree) removeHashes(nodeID string, hashes []uint32) {
	if len(t.shadowed) == 0 {
		for _, hash := range hashes {
			t.Tree.Remove(int(hash))
		}
		return
	}
	for _, hash := range hashes {
		t.removeVNode(hash, nodeID)
	}
}

// removeVNode deletes nodeID's claim on hash and nothing else: another
// node's vnode at the same point stays, and if nodeID owned the point the
// lowest shadowed claimant takes it over.
func (t *Tree) removeVNode(hash uint32, nodeID string) {
	waiting := t.shadowed[hash]
	existing, found := t.Tree.Get(int(hash))
	if !found || existing.(*VNode).Node.ID != nodeID {
		t.setShadowed(hash, dropNode(waiting, nodeID))
		return
	}
	if len(waiting) == 0 {
		t.Tree.Remove(int(hash))
		return
	}
	next := 0
	for i, vn := range waiting {
		if vn.Node.ID < waiting[next].Node.ID {
			next = i
		}
	}
	t.Tree.Put(int(hash), waiting[next])
	t.setShadowed(hash, append(waiting[:next:next], waiting[next+1:]...))
}

func (t *Tree) setShadowed(hash uint32, waiting []*VNode) {
	if len(waiting) == 0 {
		delete(t.shadowed, hash)
		return
	}
	t.shadowed[hash] = waiting
}

// dropNode returns vns without nodeID's entry. It copies rather than
// filtering in place, so a slice still referenced elsewhere is not mutated.
func dropNode(vns []*VNode, nodeID string) []*VNode {
	var out []*VNode
	for _, vn := range vns {
		if vn.Node.ID != nodeID {
			out = append(out, vn)
		}
	}
	return out
}

func (t *Tree) GetNext(hash uint32) (*VNode, bool) {
	node, found := t.Tree.Ceiling(int(hash))
	if found {
		return node.Value.(*VNode), true
	}

	left := t.Tree.Left()
	if left != nil {
		return left.Value.(*VNode), true
	}

	return nil, false
}

func computeHash(key string) uint32 {
	return murmur3.Sum32([]byte(key))
}

func generateHashInput(nodeID string, replicaNumber int) string {
	return fmt.Sprintf("%s#%d", nodeID, replicaNumber)
}

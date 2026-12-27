package api

import (
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
)

type AddNodeRequest struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	// GossipAddress is the UDP address the node receives gossip on. Optional;
	// when empty, peers assume the node shares their gossip port.
	GossipAddress string `json:"gossip_address,omitempty"`
}

// SiblingResponse is a single causally-distinct value returned when concurrent
// writes exist for a key. Clients should resolve the conflict and write back
// a new value with a clock that dominates all siblings. Deleted=true means
// this sibling is a tombstone (concurrent write/delete conflict).
type SiblingResponse struct {
	Value   string            `json:"value,omitempty"`
	Clocks  map[string]uint64 `json:"clocks"`
	Deleted bool              `json:"deleted,omitempty"`
}

type NodeResponse struct {
	ID       string            `json:"id"`
	Address  string            `json:"address"`
	Status   string            `json:"status"`
	Value    string            `json:"value,omitempty"`
	Siblings []SiblingResponse `json:"siblings,omitempty"`
	Clocks   map[string]uint64 `json:"clocks,omitempty"`
	Deleted  bool              `json:"deleted,omitempty"`
	// GossipAddress and Self are set only by GET /nodes: the UDP address the
	// node receives gossip on, when known, and whether the entry is the node
	// serving the request. A seed joiner reads both to find its seed's gossip
	// address.
	GossipAddress string `json:"gossip_address,omitempty"`
	Self          bool   `json:"self,omitempty"`
}

type PutKeyRequest struct {
	Value  string            `json:"value"`
	Clocks map[string]uint64 `json:"clocks,omitempty"`
}

type ReplicateRequest struct {
	Key    string `json:"key"`
	Factor int    `json:"factor"`
}

type ReplicateResponse struct {
	Key   string         `json:"key"`
	Nodes []NodeResponse `json:"nodes"`
}

type GossipRequest struct {
	Members []*gossip.Member `json:"members"`
}

type DeleteKeyRequest struct {
	Clocks map[string]uint64 `json:"clocks,omitempty"`
}

// SyncStateResponse is returned by GET /sync. Root is a hash of all bucket
// hashes; a matching root means the two nodes are in sync. Buckets narrows
// divergence to a specific key range without transferring any keys.
type SyncStateResponse struct {
	Root    uint32   `json:"root"`
	Buckets []uint32 `json:"buckets"`
}

type SyncKeysRequest struct {
	Keys []string `json:"keys"`
}

// SyncSibling carries a single causally-distinct version of a key, including
// the vector clock needed for the receiving node to apply it correctly.
type SyncSibling struct {
	Value   string            `json:"value,omitempty"`
	Deleted bool              `json:"deleted,omitempty"`
	Clocks  map[string]uint64 `json:"clocks"`
	// TombAt is a lone tombstone's original write time (Unix nanoseconds), so
	// the receiver keeps the original GC window. Omitted otherwise, and by
	// nodes that predate the field.
	TombAt int64 `json:"tomb_at,omitempty"`
}

// TombTime decodes TombAt. An omitted field gives the zero time, which
// store.DeleteWithAge treats as "now".
func (s SyncSibling) TombTime() time.Time {
	if s.TombAt == 0 {
		return time.Time{}
	}
	return time.Unix(0, s.TombAt)
}

type SyncKeysResponse struct {
	Entries map[string][]SyncSibling `json:"entries"`
}

// SyncBucketKeysResponse is returned by GET /sync/bucket-keys.
type SyncBucketKeysResponse struct {
	Keys []string `json:"keys"`
}

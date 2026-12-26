package ring

import (
	"fmt"
	"testing"
)

type testMember struct {
	id, dc, zone string
	weight       float64
}

func buildRing(members []testMember, dcFactors map[string]int, skip string) *Ring {
	r := NewRing(20)
	if dcFactors != nil {
		r.SetDCReplication(dcFactors)
	}
	for _, m := range members {
		if m.id != skip {
			r.AddZonedNodeDC(m.id, m.id+":80", m.dc, m.zone, m.weight)
		}
	}
	return r
}

// TestWithout_MatchesRingBuiltWithoutNode checks that Without gives the same
// placement as a ring that never had the node, for weighted, zoned and per-DC
// rings, and leaves the source ring untouched.
func TestWithout_MatchesRingBuiltWithoutNode(t *testing.T) {
	members := []testMember{
		{"a", "east", "r1", 1}, {"b", "east", "r2", 2.5}, {"c", "east", "r1", 0.5},
		{"d", "west", "r3", 1}, {"e", "west", "r4", 3},
	}
	cases := map[string]map[string]int{
		"cluster-wide": nil,
		"per-dc":       {"east": 2, "west": 1},
	}
	for name, dcFactors := range cases {
		t.Run(name, func(t *testing.T) {
			full := buildRing(members, dcFactors, "")
			got := full.Without("b")
			want := buildRing(members, dcFactors, "b")
			if got.NodeCount() != 4 || full.NodeCount() != 5 {
				t.Fatalf("node counts: without=%d source=%d", got.NodeCount(), full.NodeCount())
			}
			for i := 0; i < 500; i++ {
				key := fmt.Sprintf("k%d", i)
				g, w := ids(got.GetReplicationNodes(key, 3)), ids(want.GetReplicationNodes(key, 3))
				if g != w {
					t.Fatalf("key %s: Without placement %s, fresh ring %s", key, g, w)
				}
			}
		})
	}
}

func ids(nodes []*Node) string {
	s := ""
	for _, n := range nodes {
		s += n.ID + ","
	}
	return s
}

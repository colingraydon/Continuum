package gossip

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/ring"
)

// FuzzHandleDatagram decodes an arbitrary datagram the way listen does and
// merges it into a member list wired to a ring, as main.go wires them. Gossip
// is unauthenticated UDP, so any host that can reach the port controls these
// bytes: no datagram may panic the receiver or blow up the ring.
func FuzzHandleDatagram(f *testing.F) {
	seed, _ := json.Marshal(&GossipMessage{Type: MessagePushPull, From: "n1", WantReply: true, Members: []*Member{
		{ID: "n1", Address: "10.0.0.1:8080", GossipAddr: "10.0.0.1:8081", Heartbeat: 1, UpdatedAt: time.Unix(1, 0), Status: MemberAlive, Weight: 2, DC: "dc1", Zone: "a"},
		{ID: "self", Address: "127.0.0.1:8080", Incarnation: 9, Status: MemberDead},
	}})
	f.Add(seed)
	// Structural seeds the byte mutator rarely reaches on its own.
	for _, s := range []string{
		`{"members":[]}`,
		`{"members":[null]}`,
		`{"members":[{"ID":""}]}`,
		`{"members":[{"ID":"n2","Weight":1e300,"Status":0}]}`,
		`{"members":[{"ID":"n2","Weight":-1,"Status":7}]}`,
		`{"from":"n3","wantReply":true,"members":[{"ID":"n3","GossipAddr":"not-an-addr"}]}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var msg GossipMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			return
		}
		r := ring.NewRing(10)
		ml := NewMemberList("self", "127.0.0.1:8080", func(m *Member, status MemberStatus) {
			switch status {
			case MemberAlive:
				r.AddZonedNodeDC(m.ID, m.Address, m.DC, m.Zone, m.Weight)
			case MemberDead:
				r.RemoveNode(m.ID)
			}
		})
		g := &Gossiper{memberList: ml, transport: discardConn{}, gossipPort: "8081"}
		g.handleMessage(&msg)
	})
}

// discardConn is a Conn that drops everything sent through it, so replies the
// fuzzed message asks for go nowhere.
type discardConn struct{}

func (discardConn) Start()                            {}
func (discardConn) Stop()                             {}
func (discardConn) Send(string, *GossipMessage) error { return nil }
func (discardConn) Incoming() <-chan *GossipMessage   { return nil }

// internal/gossip/transport_test.go
package gossip

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"strings"
	"testing"
	"time"
)

func newTestTransport(t *testing.T) *Transport {
	t.Helper()
	transport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	t.Cleanup(func() { transport.Stop() })
	return transport
}

func TestNewTransport(t *testing.T) {
	// Arrange + Act
	transport := newTestTransport(t)

	// Assert
	if transport == nil {
		t.Fatal("expected transport to not be nil")
	}
}

func TestNewTransportInvalidPort(t *testing.T) {
	// Arrange + Act
	_, err := NewTransport("invalid")

	// Assert
	if err == nil {
		t.Fatal("expected error for invalid port")
	}
}

func TestTransportStartStop(t *testing.T) {
	// Arrange
	transport := newTestTransport(t)

	// Act + Assert - should not panic
	transport.Start()
	transport.Stop()
}

func TestTransportIncomingChannel(t *testing.T) {
	// Arrange
	transport := newTestTransport(t)

	// Act
	ch := transport.Incoming()

	// Assert
	if ch == nil {
		t.Fatal("expected incoming channel to not be nil")
	}
}

func TestTransportSendAndReceive(t *testing.T) {
	// Arrange
	receiver := newTestTransport(t)
	receiver.Start()

	port := receiver.conn.LocalAddr().(*net.UDPAddr).Port
	sender, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create sender: %v", err)
	}
	defer sender.Stop()

	msg := &GossipMessage{
		Type: MessagePushPull,
		From: "node1",
		Members: []*Member{
			{ID: "node1", Address: "10.0.0.1", Heartbeat: 1, UpdatedAt: time.Now(), Status: MemberAlive},
		},
	}

	// Act
	if err := sender.Send(fmt.Sprintf("127.0.0.1:%d", port), msg); err != nil {
		t.Fatalf("failed to send message: %v", err)
	}

	// Assert
	select {
	case received := <-receiver.Incoming():
		if received.From != "node1" {
			t.Errorf("expected from node1, got %s", received.From)
		}
		if received.Type != MessagePushPull {
			t.Errorf("expected PushPull, got %d", received.Type)
		}
		if len(received.Members) != 1 {
			t.Errorf("expected 1 member, got %d", len(received.Members))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func TestTransportSendInvalidAddress(t *testing.T) {
	// Arrange
	transport := newTestTransport(t)

	msg := &GossipMessage{
		Type:    MessagePushPull,
		From:    "node1",
		Members: []*Member{},
	}

	// Act
	err := transport.Send("invalid-address", msg)

	// Assert
	if err == nil {
		t.Fatal("expected error for invalid address")
	}
}

func TestTransportMessageTypes(t *testing.T) {
	// Arrange
	receiver := newTestTransport(t)
	receiver.Start()

	port := receiver.conn.LocalAddr().(*net.UDPAddr).Port
	sender, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create sender: %v", err)
	}
	defer sender.Stop()

	tests := []struct {
		msgType MessageType
	}{
		{MessagePushPull},
	}

	for _, tt := range tests {
		// Act
		msg := &GossipMessage{Type: tt.msgType, From: "node1", Members: []*Member{}}
		if err := sender.Send(fmt.Sprintf("127.0.0.1:%d", port), msg); err != nil {
			t.Fatalf("failed to send message: %v", err)
		}

		// Assert
		select {
		case received := <-receiver.Incoming():
			if received.Type != tt.msgType {
				t.Errorf("expected type %d, got %d", tt.msgType, received.Type)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for message type %d", tt.msgType)
		}
	}
}

func TestTransportDropsMessagesWhenFull(t *testing.T) {
	// Arrange
	transport := newTestTransport(t)
	transport.Start()

	port := transport.conn.LocalAddr().(*net.UDPAddr).Port
	sender, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create sender: %v", err)
	}
	defer sender.Stop()

	// Act - flood with 300 messages, channel only holds 256
	for i := 0; i < 300; i++ {
		msg := &GossipMessage{Type: MessagePushPull, From: "node1", Members: []*Member{}}
		if err := sender.Send(fmt.Sprintf("127.0.0.1:%d", port), msg); err != nil {
			t.Fatalf("error sending messages: %v", err)
		}
	}

	// Assert - should not panic or deadlock
	time.Sleep(100 * time.Millisecond)
}

// bigMemberList returns n members with realistic field sizes, enough that
// their JSON is far larger than one datagram.
func bigMemberList(n int) []*Member {
	members := make([]*Member, n)
	for i := range members {
		id := fmt.Sprintf("node-%04d.us-west-2.internal.example", i)
		members[i] = &Member{
			ID: id, Address: id + ":8080", GossipAddr: id + ":8081",
			Incarnation: 3, Heartbeat: 12345, UpdatedAt: time.Now(),
			Status: MemberAlive, Weight: 1, DC: "us-west-2", Zone: "us-west-2a",
		}
	}
	return members
}

// A member list too large for one datagram must still reach the peer.
// Before chunking, Send refused it outright, so once a cluster outgrew one
// packet no node could gossip at all and membership stopped converging.
//
// UDP may drop the tail of a burst when a loaded receiver's socket buffer
// overflows, so like gossip itself the test resends each round until every
// member has arrived, shuffling first as GetAll's map order does. Without the
// shuffle the same members ride the dropped tail packets every round and
// never arrive. Send must succeed every time.
func TestTransportChunksLargeMemberList(t *testing.T) {
	receiver := newTestTransport(t)
	receiver.Start()
	addr := fmt.Sprintf("127.0.0.1:%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)
	sender := newTestTransport(t)

	members := bigMemberList(500)
	msg := &GossipMessage{Type: MessagePushPull, From: members[0].ID, Members: members}
	seen := make(map[string]bool)
	deadline := time.After(10 * time.Second)
	rng := rand.New(rand.NewPCG(1, 2))
	for len(seen) < len(members) {
		rng.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
		if err := sender.Send(addr, msg); err != nil {
			t.Fatalf("send %d members: %v", len(members), err)
		}
		drainMembers(t, receiver, seen, 200*time.Millisecond, deadline)
	}
}

// drainMembers records members arriving at r until it has been quiet for
// quiet, failing the test if deadline fires first.
func drainMembers(t *testing.T, r *Transport, seen map[string]bool, quiet time.Duration, deadline <-chan time.Time) {
	t.Helper()
	for {
		select {
		case got := <-r.Incoming():
			for _, m := range got.Members {
				seen[m.ID] = true
			}
		case <-time.After(quiet):
			return
		case <-deadline:
			t.Fatalf("received %d members before the deadline", len(seen))
		}
	}
}

// Every packet fits the limit, the sender's own entry rides in the first one
// (a bootstrap reply is addressed from it), and only the first asks for a
// reply, so one bootstrap still draws exactly one reply.
func TestEncodePackets(t *testing.T) {
	members := bigMemberList(200)
	sender := members[150]
	msg := &GossipMessage{Type: MessagePushPull, From: sender.ID, WantReply: true, Members: members}

	packets, err := encodePackets(msg, maxPacketBytes)
	if err != nil {
		t.Fatal(err)
	}
	if len(packets) < 2 {
		t.Fatalf("expected several packets, got %d", len(packets))
	}
	total := 0
	for i, p := range packets {
		if len(p) > maxPacketBytes {
			t.Fatalf("packet %d is %d bytes, over %d", i, len(p), maxPacketBytes)
		}
		var got GossipMessage
		if err := json.Unmarshal(p, &got); err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.WantReply != (i == 0) {
			t.Fatalf("packet %d: WantReply=%v", i, got.WantReply)
		}
		if i == 0 && got.Members[0].ID != sender.ID {
			t.Fatalf("first packet starts with %s, want the sender %s", got.Members[0].ID, sender.ID)
		}
		total += len(got.Members)
	}
	if total != len(members) {
		t.Fatalf("packets carry %d members, want %d", total, len(members))
	}
}

func TestEncodePacketsEmptyMemberList(t *testing.T) {
	packets, err := encodePackets(&GossipMessage{Type: MessagePushPull, From: "n1"}, maxPacketBytes)
	if err != nil || len(packets) != 1 {
		t.Fatalf("empty member list: %d packets, err=%v", len(packets), err)
	}
}

// A member that cannot be sent must fail the send loudly rather than be
// dropped from the list in silence: one that JSON cannot encode (a NaN
// weight), and one whose entry alone is larger than a packet.
func TestSendRejectsUnsendableMember(t *testing.T) {
	sender := newTestTransport(t)
	cases := map[string]*Member{
		"unencodable": {ID: "n1", Weight: math.NaN()},
		"oversized":   {ID: strings.Repeat("n", maxPacketBytes)},
	}
	for name, m := range cases {
		t.Run(name, func(t *testing.T) {
			msg := &GossipMessage{Type: MessagePushPull, From: "n0", Members: []*Member{m}}
			if err := sender.Send("127.0.0.1:1", msg); err == nil {
				t.Fatal("Send accepted a member it cannot deliver")
			}
		})
	}
}

func TestSend_UsesListeningSocket(t *testing.T) {
	// Arrange: a raw receiver, so the test can see each datagram's source.
	// A socket dialed per Send would show a fresh ephemeral port here; the
	// fault harness's port-collision flake came from that stream of ports.
	recv, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = recv.Close() })
	sender := newTestTransport(t)
	wantPort := sender.conn.LocalAddr().(*net.UDPAddr).Port

	for i := 0; i < 3; i++ {
		// Act
		if err := sender.Send(recv.LocalAddr().String(), &GossipMessage{Type: MessagePushPull, From: "a"}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}

		// Assert
		_ = recv.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, maxUDPPacketSize)
		_, src, err := recv.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if src.Port != wantPort {
			t.Errorf("send %d came from port %d, want the listening port %d", i, src.Port, wantPort)
		}
	}
}

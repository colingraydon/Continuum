package gossip

import (
	"bytes"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

var (
	keyA = []byte(strings.Repeat("a", MinKeyBytes))
	keyB = []byte(strings.Repeat("b", MinKeyBytes))
)

func TestParseKeys(t *testing.T) {
	long := strings.Repeat("k", MinKeyBytes)
	cases := []struct {
		in      string
		n       int
		wantErr bool
	}{
		{"", 0, false},
		{long, 1, false},
		{long + "," + long + "2", 2, false},
		{"short", 0, true},
		{long + ",short", 0, true},
	}
	for _, tc := range cases {
		keys, err := ParseKeys(tc.in)
		if (err != nil) != tc.wantErr || len(keys) != tc.n {
			t.Errorf("ParseKeys(%.10q...) = %d keys, err %v; want %d keys, err=%v", tc.in, len(keys), err, tc.n, tc.wantErr)
		}
	}
}

func TestSealOpen(t *testing.T) {
	a := &authenticator{keys: [][]byte{keyA}}
	payload := []byte(`{"from":"n1"}`)
	pkt := a.seal(payload)
	if got, ok := a.open(pkt); !ok || !bytes.Equal(got, payload) {
		t.Fatalf("open(seal(p)) = %q, %v", got, ok)
	}

	tampered := bytes.Clone(pkt)
	tampered[len(tampered)-1] ^= 1
	if _, ok := a.open(tampered); ok {
		t.Error("a datagram with an altered payload verified")
	}
	if _, ok := a.open(pkt[:tagSize-1]); ok {
		t.Error("a datagram shorter than a tag verified")
	}
	if _, ok := (&authenticator{keys: [][]byte{keyB}}).open(pkt); ok {
		t.Error("a datagram signed with another key verified")
	}
	if _, ok := a.open(payload); ok {
		t.Error("an unsigned datagram verified")
	}
}

// During rotation a node signs with the new key but still accepts the old
// one, so nodes can move to the new key one at a time.
func TestKeyRotation(t *testing.T) {
	old := &authenticator{keys: [][]byte{keyA}}
	rotating := &authenticator{keys: [][]byte{keyB, keyA}}
	if _, ok := rotating.open(old.seal([]byte("x"))); !ok {
		t.Error("rotating node rejected a datagram signed with the old key")
	}
	if _, ok := old.open(rotating.seal([]byte("x"))); ok {
		t.Error("rotating node still signs with the old key")
	}
}

// Over real UDP, a keyed transport accepts its peer's signed datagrams,
// including a member list split across several packets, and drops
// unsigned ones and ones signed with another key.
func TestTransportAuthentication(t *testing.T) {
	receiver := newTestTransport(t)
	receiver.SetKeys([][]byte{keyA})
	receiver.Start()
	addr := fmt.Sprintf("127.0.0.1:%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)

	signed := newTestTransport(t)
	signed.SetKeys([][]byte{keyA})
	members := bigMemberList(60) // several packets, each carrying a tag
	if err := signed.Send(addr, &GossipMessage{Type: MessagePushPull, From: members[0].ID, Members: members}); err != nil {
		t.Fatalf("signed send: %v", err)
	}
	seen := map[string]bool{}
	drainMembers(t, receiver, seen, 300*time.Millisecond, time.After(5*time.Second))
	if len(seen) != len(members) {
		t.Fatalf("received %d of %d members from a signed peer", len(seen), len(members))
	}

	for name, sender := range map[string]*Transport{"unsigned": newTestTransport(t), "other key": newTestTransport(t)} {
		if name == "other key" {
			sender.SetKeys([][]byte{keyB})
		}
		if err := sender.Send(addr, &GossipMessage{Type: MessagePushPull, From: "intruder", Members: []*Member{{ID: "intruder"}}}); err != nil {
			t.Fatalf("%s send: %v", name, err)
		}
		select {
		case got := <-receiver.Incoming():
			t.Fatalf("%s datagram was accepted: %+v", name, got)
		case <-time.After(300 * time.Millisecond):
		}
	}
}

// The tag rides inside the datagram budget: every signed packet stays within
// maxPacketBytes.
func TestSignedPacketsFitTheLimit(t *testing.T) {
	members := bigMemberList(200)
	packets, err := encodePackets(&GossipMessage{Type: MessagePushPull, From: "n", Members: members}, maxPacketBytes-tagSize)
	if err != nil {
		t.Fatal(err)
	}
	a := &authenticator{keys: [][]byte{keyA}}
	for i, p := range packets {
		if n := len(a.seal(p)); n > maxPacketBytes {
			t.Fatalf("signed packet %d is %d bytes, over %d", i, n, maxPacketBytes)
		}
	}
}

// GOSSIP_KEY="k1, k2" must store "k2", not " k2": otherwise a node that
// rotates k2 to first place signs with " k2" and no peer verifies it (#216).
func TestParseKeysTrimsSpace(t *testing.T) {
	long := strings.Repeat("k", MinKeyBytes)
	keys, err := ParseKeys(" " + long + " ,\t" + long + "2\n")
	if err != nil {
		t.Fatalf("ParseKeys: %v", err)
	}
	if len(keys) != 2 || string(keys[0]) != long || string(keys[1]) != long+"2" {
		t.Errorf("ParseKeys kept surrounding whitespace: %q", keys)
	}
}

func TestParseKeysRejectsEmptyKey(t *testing.T) {
	long := strings.Repeat("k", MinKeyBytes)
	for _, in := range []string{long + ",", long + ", ,", " ", ",," + long} {
		_, err := ParseKeys(in)
		if err == nil || !strings.Contains(err.Error(), "empty") {
			t.Errorf("ParseKeys(%.10q...) err = %v, want an empty-key error", in, err)
		}
	}
}

// A key padded to MinKeyBytes with spaces is still too short once trimmed.
func TestParseKeysLengthCountsTrimmedKey(t *testing.T) {
	if _, err := ParseKeys(strings.Repeat("k", MinKeyBytes-1) + " "); err == nil {
		t.Error("a key that is only long enough because of trailing space was accepted")
	}
}

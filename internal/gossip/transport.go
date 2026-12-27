package gossip

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"time"
)

// maxUDPPacketSize sizes the receive buffer: the largest datagram we accept,
// which stays above maxPacketBytes so packets from older nodes still decode.
const maxUDPPacketSize = 65536

// maxPacketBytes caps each datagram we send. A member list that does not fit
// is split across several. The limit sits well under the 65,507-byte IPv4
// ceiling on purpose: a datagram over the path MTU travels as IP fragments,
// and losing any one fragment loses the whole datagram, and macOS refuses
// datagrams over 9,216 bytes by default.
const maxPacketBytes = 8 << 10

// socketReadBufferBytes is the receive buffer each transport asks for.
const socketReadBufferBytes = 4 << 20

type MessageType int

const (
	MessagePushPull MessageType = iota
)

type GossipMessage struct {
	Type MessageType `json:"type"`
	From string      `json:"from"`
	// WantReply asks the receiver to send its own member list straight back to
	// From. Bootstrap sets it so a rejoining node — which peers may have marked
	// dead and so stopped gossiping to — still receives the cluster view (and
	// its own stale entry) needed to refute. Replies clear it to avoid a loop.
	WantReply bool      `json:"wantReply,omitempty"`
	Members   []*Member `json:"members"`
}

// Conn is the datagram seam the Gossiper speaks through. The production
// implementation is the UDP Transport below; the simulation harness provides
// an in-memory one with seeded partitions, drops, and delays.
type Conn interface {
	Start()
	Stop()
	Send(address string, msg *GossipMessage) error
	Incoming() <-chan *GossipMessage
}

type Transport struct {
	conn     *net.UDPConn
	port     string
	incoming chan *GossipMessage
	// auth, when set, signs every datagram sent and drops any received
	// without a valid tag. Nil sends and accepts unsigned datagrams.
	auth *authenticator
	// obs receives datagram events; see SetObserver.
	obs Observer
}

// SetKeys turns on datagram authentication with keys (see ParseKeys). Every
// node in the cluster must share a key: an authenticating node drops
// unsigned datagrams, and an unsigned node cannot decode signed ones. Call
// before Start. Empty keys leave authentication off.
func (t *Transport) SetKeys(keys [][]byte) {
	if len(keys) > 0 {
		t.auth = &authenticator{keys: keys}
	}
}

func NewTransport(port string) (*Transport, error) {
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%s", port))
	if err != nil {
		return nil, fmt.Errorf("failed to resolve UDP address: %w", err)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on UDP port %s: %w", port, err)
	}
	// A large member list arrives as a burst of packets, and whatever the
	// socket buffer cannot hold while listen decodes is dropped. Ask for room
	// for several bursts. This is best-effort: the kernel caps it (rmem_max on
	// Linux), and gossip tolerates the loss that remains.
	_ = conn.SetReadBuffer(socketReadBufferBytes)

	return &Transport{
		conn:     conn,
		port:     port,
		incoming: make(chan *GossipMessage, 256),
		obs:      nopObserver{},
	}, nil
}

func (t *Transport) Start() {
	go t.listen()
}

func (t *Transport) Stop() {
	if err := t.conn.Close(); err != nil {
		slog.Warn("gossip: close transport connection failed", "err", err)
	}
}

func (t *Transport) listen() {
	buf := make([]byte, maxUDPPacketSize)
	for {
		n, _, err := t.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		t.obs.DatagramReceived()
		if reason := t.deliver(buf[:n], n == len(buf)); reason != "" {
			t.obs.DatagramDropped(reason)
		}
	}
}

// deliver authenticates and decodes one datagram and queues it for the
// gossiper. It returns the Drop* reason when the datagram is discarded, or
// "" once it is queued. full means the datagram filled the receive buffer:
// no valid datagram is that large (IPv4 caps a UDP payload at 65,507 bytes),
// so it was truncated.
func (t *Transport) deliver(data []byte, full bool) (dropReason string) {
	if full {
		return DropTooLarge
	}
	if t.auth != nil {
		var ok bool
		if data, ok = t.auth.open(data); !ok {
			return DropAuth // unsigned, or signed with a key we do not hold
		}
	}
	var msg GossipMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return DropParse
	}
	select {
	case t.incoming <- &msg:
		return ""
	default:
		return DropQueueFull
	}
}

func (t *Transport) Send(address string, msg *GossipMessage) error {
	limit := maxPacketBytes
	if t.auth != nil {
		limit -= tagSize // the tag rides inside the same datagram budget
	}
	packets, err := encodePackets(msg, limit)
	if err != nil {
		return err
	}
	if t.auth != nil {
		for i, p := range packets {
			packets[i] = t.auth.seal(p)
		}
	}

	addr, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		return fmt.Errorf("failed to resolve peer address: %w", err)
	}

	// Send from the listening socket rather than dialing a socket per message.
	// The receiver ignores a datagram's source address, so nothing depends on
	// it, and a dialed socket takes a fresh ephemeral port each time: under
	// steady gossip that is a stream of short-lived ports, any of which can
	// land on a port another process is about to bind. The deadline is shared
	// by concurrent senders, but each one only pushes it later, never earlier.
	if err := t.conn.SetWriteDeadline(time.Now().Add(sendTimeout)); err != nil {
		return fmt.Errorf("failed to set write deadline: %w", err)
	}
	for _, p := range packets {
		if _, err := t.conn.WriteToUDP(p, addr); err != nil {
			return err
		}
		t.obs.DatagramSent()
	}
	return nil
}

// sendTimeout bounds one Send's writes. A UDP write blocks only while the
// socket's send buffer is full.
const sendTimeout = 2 * time.Second

// wireMessage is GossipMessage with its members already encoded, so packets
// can be sized without re-encoding the list for every candidate split. Its
// JSON field names must match GossipMessage's.
type wireMessage struct {
	Type      MessageType       `json:"type"`
	From      string            `json:"from"`
	WantReply bool              `json:"wantReply,omitempty"`
	Members   []json.RawMessage `json:"members"`
}

// encodePackets splits msg into datagrams of at most limit bytes. Merge
// applies members one at a time, so a receiver handles any split the same as
// the whole list. The sender's own entry goes first and only the first packet
// carries WantReply: a bootstrap reply is addressed from that entry, and one
// bootstrap must draw one reply, not one per packet.
func encodePackets(msg *GossipMessage, limit int) ([][]byte, error) {
	members, err := encodeMembers(senderFirst(msg))
	if err != nil {
		return nil, err
	}
	base, err := json.Marshal(wireMessage{Type: msg.Type, From: msg.From, WantReply: msg.WantReply, Members: []json.RawMessage{}})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal gossip message: %w", err)
	}
	groups, err := groupMembers(members, len(base), limit)
	if err != nil {
		return nil, err
	}
	packets := make([][]byte, len(groups))
	for i, g := range groups {
		w := wireMessage{Type: msg.Type, From: msg.From, WantReply: msg.WantReply && i == 0, Members: g}
		if packets[i], err = json.Marshal(w); err != nil {
			return nil, fmt.Errorf("failed to marshal gossip message: %w", err)
		}
	}
	return packets, nil
}

// senderFirst returns msg's members with the sender's own entry moved to the
// front.
func senderFirst(msg *GossipMessage) []*Member {
	out := make([]*Member, 0, len(msg.Members))
	for _, m := range msg.Members {
		if m.ID == msg.From {
			out = append([]*Member{m}, out...)
		} else {
			out = append(out, m)
		}
	}
	return out
}

func encodeMembers(members []*Member) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, len(members))
	for i, m := range members {
		b, err := json.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal gossip member %s: %w", m.ID, err)
		}
		out[i] = b
	}
	return out, nil
}

// groupMembers packs encoded members greedily into groups whose packet, an
// envelope of base bytes plus the members and their separating commas, stays
// within limit. It always returns at least one group, so an empty list still
// sends one packet.
func groupMembers(members []json.RawMessage, base, limit int) ([][]json.RawMessage, error) {
	groups := [][]json.RawMessage{{}}
	size := base
	for _, m := range members {
		cur := groups[len(groups)-1]
		add := len(m)
		if len(cur) > 0 {
			add++ // comma
		}
		if size+add > limit && len(cur) > 0 {
			groups = append(groups, []json.RawMessage{})
			cur, size, add = nil, base, len(m)
		}
		if size+add > limit {
			return nil, fmt.Errorf("gossip member entry of %d bytes does not fit a %d-byte packet", len(m), limit)
		}
		groups[len(groups)-1] = append(cur, m)
		size += add
	}
	return groups, nil
}

func (t *Transport) Incoming() <-chan *GossipMessage {
	return t.incoming
}

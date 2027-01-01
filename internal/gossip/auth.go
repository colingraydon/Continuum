package gossip

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"strings"
)

// MinKeyBytes is the shortest gossip key accepted. HMAC-SHA256 is only as
// strong as its key, and 32 bytes matches the hash's output size.
const MinKeyBytes = 32

// tagSize is the HMAC-SHA256 tag prefixed to every authenticated datagram.
const tagSize = sha256.Size

// ParseKeys parses GOSSIP_KEY: one or more comma-separated keys, each at
// least MinKeyBytes long. The first key signs outgoing datagrams and every
// key verifies incoming ones, so a key is rotated without downtime by adding
// the new one second, then first, then dropping the old one. Whitespace
// around each key is trimmed, so "k1, k2" holds "k2", and an empty key, as in
// "k1,," or a value of only spaces, is an error. Empty means no
// authentication.
func ParseKeys(s string) ([][]byte, error) {
	if s == "" {
		return nil, nil
	}
	var keys [][]byte
	for i, k := range strings.Split(s, ",") {
		k = strings.TrimSpace(k)
		if k == "" {
			return nil, fmt.Errorf("gossip key %d is empty", i+1)
		}
		if len(k) < MinKeyBytes {
			return nil, fmt.Errorf("gossip key %d is %d bytes, want at least %d", i+1, len(k), MinKeyBytes)
		}
		keys = append(keys, []byte(k))
	}
	return keys, nil
}

// authenticator signs and verifies datagrams with shared keys. It proves a
// datagram came from a key holder and was not altered. It does not hide the
// contents, and it does not stop an attacker replaying an old datagram,
// which Merge's incarnation and heartbeat precedence already discards.
type authenticator struct {
	keys [][]byte
}

func tag(key, payload []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload) // hash.Hash.Write never fails
	return mac.Sum(nil)
}

// seal returns tag || payload, signed with the first key.
func (a *authenticator) seal(payload []byte) []byte {
	return append(tag(a.keys[0], payload), payload...)
}

// open verifies pkt against every key and returns its payload. ok is false
// for a datagram too short to carry a tag or signed with no known key.
func (a *authenticator) open(pkt []byte) (payload []byte, ok bool) {
	if len(pkt) < tagSize {
		return nil, false
	}
	got, payload := pkt[:tagSize], pkt[tagSize:]
	for _, k := range a.keys {
		if hmac.Equal(got, tag(k, payload)) {
			return payload, true
		}
	}
	return nil, false
}

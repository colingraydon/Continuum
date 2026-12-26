package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

func TestDeliverPendingHints_NilHintStore(t *testing.T) {
	h := newTestHandler(t)  // hintStore is nil
	h.DeliverPendingHints() // must not panic
}

func TestDeliverPendingHints_NodeNotInMemberList(t *testing.T) {
	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	hs.Store("unknown-node", hintstore.Hint{
		Key:    "k",
		Value:  "v",
		Clocks: map[string]uint64{"n1": 1},
		At:     time.Now(),
	})

	h.DeliverPendingHints()

	if nodes := hs.PendingNodes(); len(nodes) != 1 || nodes[0] != "unknown-node" {
		t.Errorf("hint for unknown-node should remain, pending=%v", nodes)
	}
}

func TestDeliverPendingHints_NodeDeadInMemberList(t *testing.T) {
	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	ml.Add("dead-node", "10.0.0.99")
	ml.MarkDead("dead-node")

	hs.Store("dead-node", hintstore.Hint{
		Key:    "k",
		Value:  "v",
		Clocks: map[string]uint64{"n1": 1},
		At:     time.Now(),
	})

	h.DeliverPendingHints()

	if nodes := hs.PendingNodes(); len(nodes) != 1 || nodes[0] != "dead-node" {
		t.Errorf("hint for dead-node should remain, pending=%v", nodes)
	}
}

func TestDeliverHints_DeletedHint(t *testing.T) {
	targetRing := ring.NewRing(10)
	targetML := gossip.NewMemberList("target", "localhost", nil)
	targetStore := store.New()
	targetSrv := httptest.NewServer(NewServer(targetRing, targetML, targetStore, HandlerConfig{SelfID: "target", ReplicationFactor: 1, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, nil))
	defer targetSrv.Close()

	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	targetAddr := targetSrv.Listener.Addr().String()
	ml.Add("target-node", targetAddr)

	hs.Store("target-node", hintstore.Hint{
		Key:     "hint-key",
		Deleted: true,
		Clocks:  map[string]uint64{"self": 1},
		At:      time.Now(),
	})

	h.DeliverPendingHints()

	if nodes := hs.PendingNodes(); len(nodes) != 0 {
		t.Errorf("deleted hint should be drained after delivery, pending=%v", nodes)
	}
}

// TestDeliverHints_ReBuffersUndelivered pins the behavior that makes periodic
// delivery safe against a still-unreachable target (e.g. an asymmetric
// partition): a hint that fails to deliver is put back rather than dropped,
// and its original timestamp is preserved so its TTL is not reset by the retry.
func TestDeliverHints_ReBuffersUndelivered(t *testing.T) {
	// A server that is immediately closed yields connection-refused on delivery.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadAddr := deadSrv.Listener.Addr().String()
	deadSrv.Close()

	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	ml.Add("target-node", deadAddr)

	originalAt := time.Now().Add(-30 * time.Minute)
	hs.Store("target-node", hintstore.Hint{
		Key:    "hint-key",
		Value:  "hint-value",
		Clocks: map[string]uint64{"self": 1},
		At:     originalAt,
	})

	h.DeliverPendingHints() // delivery fails; hint must be re-buffered

	if nodes := hs.PendingNodes(); len(nodes) != 1 || nodes[0] != "target-node" {
		t.Fatalf("undelivered hint should remain buffered, pending=%v", nodes)
	}
	remaining := hs.Drain("target-node")
	if len(remaining) != 1 {
		t.Fatalf("expected 1 re-buffered hint, got %d", len(remaining))
	}
	if !remaining[0].At.Equal(originalAt) {
		t.Errorf("re-buffered hint timestamp reset: got %v, want %v (TTL must count from original write)", remaining[0].At, originalAt)
	}
}

func TestDeliverPendingHints_AliveNodeDeliversHints(t *testing.T) {
	targetRing := ring.NewRing(10)
	targetML := gossip.NewMemberList("target", "localhost", nil)
	targetStore := store.New()
	targetSrv := httptest.NewServer(NewServer(targetRing, targetML, targetStore, HandlerConfig{SelfID: "target", ReplicationFactor: 1, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, nil))
	defer targetSrv.Close()

	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	targetAddr := targetSrv.Listener.Addr().String()
	ml.Add("target-node", targetAddr)

	hs.Store("target-node", hintstore.Hint{
		Key:    "hint-key",
		Value:  "hint-value",
		Clocks: map[string]uint64{"self": 1},
		At:     time.Now(),
	})

	h.DeliverPendingHints()

	if nodes := hs.PendingNodes(); len(nodes) != 0 {
		t.Errorf("hints should be drained after successful delivery, pending=%v", nodes)
	}
}

func TestDeliverHints_DirectNilHintStore(t *testing.T) {
	h := newTestHandler(t)                   // hintStore is nil
	h.DeliverHints("node1", "10.0.0.1:8080") // must not panic
}

func TestDeliverHints_DirectEmptyHints(t *testing.T) {
	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 1, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)
	// No hints buffered for this node; Drain returns empty.
	h.DeliverHints("no-hints-node", "10.0.0.1:8080") // must not panic
}

func TestDeliverHints_DirectDeliveryError(t *testing.T) {
	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 1, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	addr := strings.TrimPrefix(srv.URL, "http://")

	hs.Store("fail-node", hintstore.Hint{
		Key:    "k",
		Value:  "v",
		Clocks: map[string]uint64{"self": 1},
		At:     time.Now(),
	})
	h.DeliverHints("fail-node", addr) // error is only logged, must not panic
}

func TestBufferHints_RemainingGoroutine(t *testing.T) {
	r := ring.NewRing(10)
	ml := newTestMemberList(r)
	s := store.New()
	hs := hintstore.New(100, time.Hour)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 1, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, hs)

	ch := make(chan replicaResult, 1)
	ch <- replicaResult{nodeID: "late-node", err: fmt.Errorf("timeout")}

	h.bufferHints(
		hintstore.Hint{Key: "k", Value: "v", Clocks: map[string]uint64{"self": 1}},
		nil, 1, ch,
	)

	// Goroutine drains ch and stores the hint asynchronously.
	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		if len(hs.PendingNodes()) > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	if nodes := hs.PendingNodes(); len(nodes) != 1 || nodes[0] != "late-node" {
		t.Errorf("expected buffered hint for late-node, got %v", nodes)
	}
}

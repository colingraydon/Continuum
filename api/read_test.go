package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/store"
)

func TestGetNode(t *testing.T) {
	// Arrange
	h := newTestHandler(t)
	h.memberList.Add("node1", "10.0.0.1")
	h.selfID = "node1"
	req := httptest.NewRequest(http.MethodGet, "/keys/mykey", nil)
	w := httptest.NewRecorder()

	// Act
	h.GetNode(w, req)

	// Assert
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	var resp NodeResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.ID != "node1" {
		t.Errorf("expected node1, got %s", resp.ID)
	}
}

func TestGetNodeEmptyRing(t *testing.T) {
	// Arrange
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/keys/mykey", nil)
	w := httptest.NewRecorder()

	// Act
	h.GetNode(w, req)

	// Assert
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d", w.Code)
	}
}

func TestGetNodeMissingKey(t *testing.T) {
	// Arrange
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/keys/", nil)
	w := httptest.NewRecorder()

	// Act
	h.GetNode(w, req)

	// Assert
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestGetNodeReplicaTimeout(t *testing.T) {
	// Arrange: replica hangs for 3x the client timeout.
	h, slow := newHandlerWithSlowReplica(t, 50*time.Millisecond, 150*time.Millisecond)
	defer slow.Close()

	req := httptest.NewRequest(http.MethodGet, "/keys/testkey", nil)
	w := httptest.NewRecorder()

	// Act
	h.GetNode(w, req)

	// Assert: self response=1 < readQuorum=2 because replica timed out.
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 when replica times out, got %d", w.Code)
	}
}

func TestGetNode_EmptyKey(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/keys/", nil)
	w := httptest.NewRecorder()
	h.GetNode(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for empty key, got %d", w.Code)
	}
}

func TestGetNode_Bootstrapping(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add(h.selfID, "127.0.0.1:0")
	h.memberList.SetBootstrapping(h.selfID, true)
	req := httptest.NewRequest(http.MethodGet, "/keys/somekey", nil)
	w := httptest.NewRecorder()
	h.GetNode(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 while bootstrapping, got %d", w.Code)
	}
}

func TestGetNode_AllNodesBootstrapping(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("nodeA", "10.0.0.1:8080")
	h.memberList.Add("nodeB", "10.0.0.2:8080")
	h.memberList.SetBootstrapping("nodeA", true)
	h.memberList.SetBootstrapping("nodeB", true)

	req := httptest.NewRequest(http.MethodGet, "/keys/anykey", nil)
	w := httptest.NewRecorder()
	h.GetNode(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 when all read nodes are bootstrapping, got %d", w.Code)
	}
}

// TestConcurrentDeletesReadAsDeleted pins that a key whose surviving
// siblings are all tombstones reads as deleted. Two deletes through
// different coordinators leave concurrent tombstones; GET used to return 200
// with two deleted siblings and the scan listed the key, because both only
// treated a single tombstone survivor as a delete.
func TestConcurrentDeletesReadAsDeleted(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	clock := func(c map[string]uint64) store.VectorClockVersion { return store.VectorClockVersion{Clocks: c} }
	for _, err := range []error{
		h.store.Put("k", "v", clock(map[string]uint64{"a": 1})),
		h.store.Delete("k", clock(map[string]uint64{"a": 1, "c1": 1})),
		h.store.Delete("k", clock(map[string]uint64{"a": 1, "c2": 1})),
		h.store.Put("k-live", "v", clock(map[string]uint64{"a": 1})),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}

	w := httptest.NewRecorder()
	h.GetNode(w, httptest.NewRequest(http.MethodGet, "/keys/k", nil))
	if w.Code != http.StatusNotFound {
		t.Errorf("GET after concurrent deletes: got %d %s, want 404", w.Code, w.Body.String())
	}
	if w.Header().Get(headerXSessionClock) == "" {
		t.Error("tombstone 404 is missing the X-Session-Clock header")
	}

	sw, resp := doScan(t, h, "prefix=k", false)
	if sw.Code != http.StatusOK {
		t.Fatalf("scan: got %d", sw.Code)
	}
	if len(resp.Items) != 1 || resp.Items[0].Key != "k-live" {
		t.Errorf("scan after concurrent deletes: got %+v, want only k-live", resp.Items)
	}
}

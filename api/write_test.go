package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPutKeyReplicaTimeout(t *testing.T) {
	// Arrange: replica hangs for 10x the client timeout.
	h, slow := newHandlerWithSlowReplica(t, 50*time.Millisecond, 150*time.Millisecond)
	defer slow.Close()

	body := `{"value": "testval"}`
	req := httptest.NewRequest(http.MethodPut, "/keys/testkey", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	// Act
	h.PutKey(w, req)

	// Assert: self ack=1 < writeQuorum=2 because replica timed out.
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 when replica times out, got %d", w.Code)
	}
}

func TestDeleteKeyMissingKey(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodDelete, "/keys/", bytes.NewBufferString("{}"))
	w := httptest.NewRecorder()

	h.DeleteKey(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestDeleteKeyInvalidBody(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	req := httptest.NewRequest(http.MethodDelete, "/keys/k", bytes.NewBufferString("not json"))
	w := httptest.NewRecorder()

	h.DeleteKey(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestDeleteKeyLocalAndReadBack(t *testing.T) {
	// Arrange: single-node cluster, WQ=1, RQ=1.
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	// Write a value.
	putReq := httptest.NewRequest(http.MethodPut, "/keys/k", bytes.NewBufferString(`{"value":"v"}`))
	putReq.Header.Set("Content-Type", "application/json")
	putW := httptest.NewRecorder()
	h.PutKey(putW, putReq)
	if putW.Code != http.StatusNoContent {
		t.Fatalf("put: expected 204, got %d", putW.Code)
	}

	// Delete it.
	delReq := httptest.NewRequest(http.MethodDelete, "/keys/k", bytes.NewBufferString("{}"))
	delW := httptest.NewRecorder()
	h.DeleteKey(delW, delReq)
	if delW.Code != http.StatusNoContent {
		t.Fatalf("delete: expected 204, got %d", delW.Code)
	}

	// Read should return 404.
	getReq := httptest.NewRequest(http.MethodGet, "/keys/k", nil)
	getW := httptest.NewRecorder()
	h.GetNode(getW, getReq)
	if getW.Code != http.StatusNotFound {
		t.Errorf("expected 404 after delete, got %d", getW.Code)
	}
}

func TestDeleteKeyReplicaPassthrough(t *testing.T) {
	// A replica delete (X-Proxied-From set) stores tombstone without fan-out.
	h := newTestHandler(t)
	h.selfID = "self"

	req := httptest.NewRequest(http.MethodDelete, "/keys/k", bytes.NewBufferString(`{"clocks":{"node1":1}}`))
	req.Header.Set("X-Proxied-From", "node1")
	w := httptest.NewRecorder()

	h.DeleteKey(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
	e, ok, _ := h.store.Get("k")
	if !ok || !e.Siblings[0].Deleted {
		t.Error("expected tombstone in local store after replica delete")
	}
}

func TestDeleteKeyClockBootstrapping(t *testing.T) {
	// Without bootstrapping, the delete increments from an empty clock and
	// produces {self:1}, which equals the value's clock and is dropped as
	// idempotent. Bootstrapping reads the current entry first so the tombstone
	// gets {self:2}, which dominates {self:1} and wins.
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	putReq := httptest.NewRequest(http.MethodPut, "/keys/k", bytes.NewBufferString(`{"value":"v"}`))
	putReq.Header.Set("Content-Type", "application/json")
	h.PutKey(httptest.NewRecorder(), putReq)

	// Confirm the value is stored at {self:1}.
	entry, ok, _ := h.store.Get("k")
	if !ok || entry.Siblings[0].Version.Clocks["self"] != 1 {
		t.Fatalf("expected value at clock {self:1}, got %+v", entry)
	}

	// Delete with no clocks provided — bootstrapping must kick in.
	delReq := httptest.NewRequest(http.MethodDelete, "/keys/k", bytes.NewBufferString("{}"))
	delW := httptest.NewRecorder()
	h.DeleteKey(delW, delReq)
	if delW.Code != http.StatusNoContent {
		t.Fatalf("delete: expected 204, got %d", delW.Code)
	}

	// Tombstone must have been written (not silently dropped).
	entry, ok, _ = h.store.Get("k")
	if !ok {
		t.Fatal("expected entry to exist after delete")
	}
	if len(entry.Siblings) != 1 || !entry.Siblings[0].Deleted {
		t.Errorf("expected single tombstone sibling, got %+v", entry.Siblings)
	}
	if entry.Siblings[0].Version.Clocks["self"] != 2 {
		t.Errorf("expected tombstone clock {self:2}, got %v", entry.Siblings[0].Version.Clocks)
	}
}

func TestDeleteKeyReplicaTimeout(t *testing.T) {
	h, slow := newHandlerWithSlowReplica(t, 50*time.Millisecond, 150*time.Millisecond)
	defer slow.Close()

	req := httptest.NewRequest(http.MethodDelete, "/keys/testkey", bytes.NewBufferString("{}"))
	w := httptest.NewRecorder()

	h.DeleteKey(w, req)

	// self ack=1 < writeQuorum=2 because replica timed out.
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 when replica times out, got %d", w.Code)
	}
}

func TestPutKey_MissingValue(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPut, "/keys/somekey", strings.NewReader(`{"value":""}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.PutKey(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for missing value, got %d", w.Code)
	}
}

// --- Coverage gap tests ---

func TestPutKey_EmptyKey(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPut, "/keys/", bytes.NewBufferString(`{"value":"v"}`))
	w := httptest.NewRecorder()
	h.PutKey(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for empty key, got %d", w.Code)
	}
}

func TestPutKey_InvalidBody(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPut, "/keys/mykey", bytes.NewBufferString("not-json"))
	w := httptest.NewRecorder()
	h.PutKey(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid body, got %d", w.Code)
	}
}

func TestDeleteKey_InvalidBody(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodDelete, "/keys/mykey", bytes.NewBufferString("not-json"))
	w := httptest.NewRecorder()
	h.DeleteKey(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid body, got %d", w.Code)
	}
}

// TestReplicaSubWriteDoesNotFollowRedirect pins that a replica answering a
// sub-write with a redirect is a failed ack. Following it would resend the
// same method and body to whatever path the replica named, so the write
// would land on a different key and still count toward W.
func TestReplicaSubWriteDoesNotFollowRedirect(t *testing.T) {
	var redirectedHits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/keys/k", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/keys/elsewhere", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/keys/elsewhere", func(w http.ResponseWriter, r *http.Request) {
		redirectedHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	rep := httptest.NewServer(mux)
	defer rep.Close()

	h := newTestHandler(t)
	h.writeQuorum = 2
	h.ring.AddNode("self", "localhost:1")
	h.ring.AddNode("rep", rep.Listener.Addr().String())

	w := httptest.NewRecorder()
	h.PutKey(w, httptest.NewRequest(http.MethodPut, "/keys/k", strings.NewReader(`{"value":"v"}`)))

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("PUT with a redirecting replica: got %d, want 503 (no second ack)", w.Code)
	}
	if n := redirectedHits.Load(); n != 0 {
		t.Errorf("coordinator followed the replica's redirect %d times", n)
	}
}

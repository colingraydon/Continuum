package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

func TestGetSyncStateMissingParam(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/sync", nil)
	w := httptest.NewRecorder()
	h.GetSyncState(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing vnode param, got %d", w.Code)
	}
}

func TestGetSyncStateUnknownVnode(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/sync?vnode=9999999", nil)
	w := httptest.NewRecorder()
	h.GetSyncState(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown vnode, got %d", w.Code)
	}
}

func TestGetSyncStateEmpty(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")

	ranges := h.ring.GetPrimaryVnodeRanges("self")
	if len(ranges) == 0 {
		t.Fatal("expected primary vnode ranges for self")
	}
	url := fmt.Sprintf("/sync?vnode=%d", ranges[0].End)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	h.GetSyncState(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp SyncStateResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Buckets) != merkle.BucketCount {
		t.Errorf("expected %d buckets, got %d", merkle.BucketCount, len(resp.Buckets))
	}
}

func TestGetSyncStateChangesAfterWrite(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	// Find which vnode range key "k" falls in so we can query that vnode.
	keyHash := merkle.HashKey("k")
	var vnodeHash uint32
	var found bool
	for _, vr := range h.ring.GetPrimaryVnodeRanges("self") {
		if vr.Contains(keyHash) {
			vnodeHash = vr.End
			found = true
			break
		}
	}
	if !found {
		t.Fatal("key 'k' not in any primary vnode range")
	}

	syncURL := fmt.Sprintf("/sync?vnode=%d", vnodeHash)

	reqBefore := httptest.NewRequest(http.MethodGet, syncURL, nil)
	wBefore := httptest.NewRecorder()
	h.GetSyncState(wBefore, reqBefore)
	var before SyncStateResponse
	if err := json.NewDecoder(wBefore.Body).Decode(&before); err != nil {
		t.Fatalf("decode before: %v", err)
	}

	putReq := httptest.NewRequest(http.MethodPut, "/keys/k", bytes.NewBufferString(`{"value":"v"}`))
	putReq.Header.Set("Content-Type", "application/json")
	h.PutKey(httptest.NewRecorder(), putReq)

	reqAfter := httptest.NewRequest(http.MethodGet, syncURL, nil)
	wAfter := httptest.NewRecorder()
	h.GetSyncState(wAfter, reqAfter)
	var after SyncStateResponse
	if err := json.NewDecoder(wAfter.Body).Decode(&after); err != nil {
		t.Fatalf("decode after: %v", err)
	}

	if after.Root == before.Root {
		t.Error("root hash should change after a write to a key in this vnode range")
	}
}

func TestGetSyncKeysReturnsEntries(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	putReq := httptest.NewRequest(http.MethodPut, "/keys/fruit", bytes.NewBufferString(`{"value":"apple"}`))
	putReq.Header.Set("Content-Type", "application/json")
	h.PutKey(httptest.NewRecorder(), putReq)

	body := `{"keys":["fruit","missing"]}`
	req := httptest.NewRequest(http.MethodPost, "/sync/keys", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	h.GetSyncKeys(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var resp SyncKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if _, ok := resp.Entries["fruit"]; !ok {
		t.Error("expected 'fruit' in response")
	}
	if _, ok := resp.Entries["missing"]; ok {
		t.Error("expected 'missing' to be absent from response")
	}
	sibs := resp.Entries["fruit"]
	if len(sibs) != 1 || sibs[0].Value != "apple" {
		t.Errorf("unexpected siblings for 'fruit': %+v", sibs)
	}
}

func TestGetSyncKeysReturnsTombstone(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	putReq := httptest.NewRequest(http.MethodPut, "/keys/k", bytes.NewBufferString(`{"value":"v"}`))
	putReq.Header.Set("Content-Type", "application/json")
	h.PutKey(httptest.NewRecorder(), putReq)

	delReq := httptest.NewRequest(http.MethodDelete, "/keys/k", bytes.NewBufferString("{}"))
	h.DeleteKey(httptest.NewRecorder(), delReq)

	req := httptest.NewRequest(http.MethodPost, "/sync/keys", bytes.NewBufferString(`{"keys":["k"]}`))
	w := httptest.NewRecorder()
	h.GetSyncKeys(w, req)

	var resp SyncKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}

	sibs := resp.Entries["k"]
	if len(sibs) != 1 || !sibs[0].Deleted {
		t.Errorf("expected tombstone sibling, got %+v", sibs)
	}
}

func TestGetSyncKeysInvalidBody(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPost, "/sync/keys", bytes.NewBufferString("not json"))
	w := httptest.NewRecorder()

	h.GetSyncKeys(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

// TestSyncHandlersProviderMatchesScanFallback proves the tree-served fast path
// and the store-scan fallback return byte-identical JSON, so installing the
// provider changes only cost, not behavior.
func TestSyncHandlersProviderMatchesScanFallback(t *testing.T) {
	r := ring.NewRing(16)
	r.AddNode("self", "localhost:8080")
	r.AddNode("node2", "10.0.0.2")
	r.AddNode("node3", "10.0.0.3")
	s := store.New()
	for i := 0; i < 40; i++ {
		key := fmt.Sprintf("sk%03d", i)
		if err := s.Put(key, fmt.Sprintf("v%03d", i), store.VectorClockVersion{Clocks: map[string]uint64{"w": 1}}); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	ml := gossip.NewMemberList("self", "localhost", nil)
	h := NewHandler(r, ml, s, HandlerConfig{SelfID: "self", ReplicationFactor: 2, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, nil)

	ranges := r.GetReplicaVnodeRanges("self", 2)
	if len(ranges) == 0 {
		t.Fatal("expected self to replicate vnodes")
	}
	vnode := ranges[0].End
	stateURL := fmt.Sprintf("/sync?vnode=%d", vnode)
	bucketURL := fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=3", vnode)

	// Scan fallback (no provider installed).
	scanState := recordGet(t, h.GetSyncState, stateURL)
	scanBucket := recordGet(t, h.GetSyncBucketKeys, bucketURL)

	// Fast path via the real manager's maintained trees.
	h.SetSyncTreeProvider(antientropy.New(r, s, "self", 2, time.Second))
	provState := recordGet(t, h.GetSyncState, stateURL)
	provBucket := recordGet(t, h.GetSyncBucketKeys, bucketURL)

	if provState != scanState {
		t.Errorf("sync-state JSON differs:\n provider: %s scan:     %s", provState, scanState)
	}
	if provBucket != scanBucket {
		t.Errorf("bucket-keys JSON differs:\n provider: %s scan:     %s", provBucket, scanBucket)
	}
}

func recordGet(t *testing.T, handler func(http.ResponseWriter, *http.Request), url string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	handler(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET %s: got %d: %s", url, w.Code, w.Body.String())
	}
	return w.Body.String()
}

// --- GetSyncBucketKeys tests ---

func TestGetSyncBucketKeysMissingParams(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")

	cases := []struct {
		url  string
		desc string
	}{
		{"/sync/bucket-keys", "both missing"},
		{"/sync/bucket-keys?vnode=123", "bucket missing"},
		{"/sync/bucket-keys?bucket=0", "vnode missing"},
	}
	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.url, nil)
			w := httptest.NewRecorder()
			h.GetSyncBucketKeys(w, req)
			if w.Code != http.StatusBadRequest {
				t.Errorf("expected 400, got %d", w.Code)
			}
		})
	}
}

func TestGetSyncBucketKeysInvalidParams(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")

	cases := []struct {
		url  string
		desc string
	}{
		{"/sync/bucket-keys?vnode=notanumber&bucket=0", "non-numeric vnode"},
		{"/sync/bucket-keys?vnode=123&bucket=notanumber", "non-numeric bucket"},
		{fmt.Sprintf("/sync/bucket-keys?vnode=123&bucket=%d", merkle.BucketCount), "bucket == BucketCount"},
		{"/sync/bucket-keys?vnode=123&bucket=-1", "negative bucket"},
	}
	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.url, nil)
			w := httptest.NewRecorder()
			h.GetSyncBucketKeys(w, req)
			if w.Code != http.StatusBadRequest {
				t.Errorf("%s: expected 400, got %d", tc.desc, w.Code)
			}
		})
	}
}

func TestGetSyncBucketKeysUnknownVnode(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")

	req := httptest.NewRequest(http.MethodGet, "/sync/bucket-keys?vnode=9999999&bucket=0", nil)
	w := httptest.NewRecorder()
	h.GetSyncBucketKeys(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404 for unknown vnode, got %d", w.Code)
	}
}

func TestGetSyncBucketKeysEmptyBucket(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")

	ranges := h.ring.GetPrimaryVnodeRanges("self")
	if len(ranges) == 0 {
		t.Fatal("expected primary vnode ranges")
	}
	url := fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=0", ranges[0].End)

	req := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	h.GetSyncBucketKeys(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp SyncBucketKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Keys == nil {
		t.Error("expected non-nil empty slice, got nil")
	}
	if len(resp.Keys) != 0 {
		t.Errorf("expected 0 keys in empty bucket, got %d: %v", len(resp.Keys), resp.Keys)
	}
}

func TestGetSyncBucketKeysReturnsKeysInBucket(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	// Find a vnode range and a key that falls in it.
	ranges := h.ring.GetPrimaryVnodeRanges("self")
	if len(ranges) == 0 {
		t.Fatal("expected primary vnode ranges")
	}
	vr := ranges[0]
	var testKey string
	for i := 0; ; i++ {
		k := fmt.Sprintf("bk-%d", i)
		if vr.Contains(merkle.HashKey(k)) {
			testKey = k
			break
		}
	}
	targetBucket := merkle.BucketIndex(testKey)

	h.store.Put(testKey, "val", store.VectorClockVersion{Clocks: map[string]uint64{"self": 1}})

	url := fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=%d", vr.End, targetBucket)
	req := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	h.GetSyncBucketKeys(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp SyncBucketKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	found := false
	for _, k := range resp.Keys {
		if k == testKey {
			found = true
		}
	}
	if !found {
		t.Errorf("expected %q in response, got %v", testKey, resp.Keys)
	}
}

func TestGetSyncBucketKeysExcludesWrongBucket(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.selfID = "self"

	ranges := h.ring.GetPrimaryVnodeRanges("self")
	if len(ranges) == 0 {
		t.Fatal("expected primary vnode ranges")
	}
	vr := ranges[0]

	// Find two keys in the same vnode range but different buckets.
	var keyA, keyB string
	var bucketA int
	for i := 0; keyA == "" || keyB == ""; i++ {
		k := fmt.Sprintf("xbk-%d", i)
		if !vr.Contains(merkle.HashKey(k)) {
			continue
		}
		b := merkle.BucketIndex(k)
		if keyA == "" {
			keyA = k
			bucketA = b
		} else if b != bucketA {
			keyB = k
		}
	}

	h.store.Put(keyA, "a", store.VectorClockVersion{Clocks: map[string]uint64{"self": 1}})
	h.store.Put(keyB, "b", store.VectorClockVersion{Clocks: map[string]uint64{"self": 1}})

	// Query only bucket A; keyB must not appear.
	url := fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=%d", vr.End, bucketA)
	req := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	h.GetSyncBucketKeys(w, req)

	var resp SyncBucketKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for _, k := range resp.Keys {
		if k == keyB {
			t.Errorf("key %q from wrong bucket should not appear in bucket %d response", keyB, bucketA)
		}
	}
}

func TestGetSyncBucketKeysExcludesWrongVnodeRange(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("self", "localhost:8080")
	h.memberList.Add("other", "10.0.0.2:8080")
	h.selfID = "self"

	selfRanges := h.ring.GetPrimaryVnodeRanges("self")
	otherRanges := h.ring.GetPrimaryVnodeRanges("other")
	if len(selfRanges) == 0 || len(otherRanges) == 0 {
		t.Skip("need ranges for both nodes")
	}

	// Find a key that falls in other's range (not self's).
	outsideKey := findKeyInOtherRange(otherRanges, selfRanges)
	h.store.Put(outsideKey, "v", store.VectorClockVersion{Clocks: map[string]uint64{"self": 1}})

	// Query self's first vnode range — the outside key must not appear.
	vr := selfRanges[0]
	url := fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=%d", vr.End, merkle.BucketIndex(outsideKey))
	req := httptest.NewRequest(http.MethodGet, url, nil)
	w := httptest.NewRecorder()
	h.GetSyncBucketKeys(w, req)

	var resp SyncBucketKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for _, k := range resp.Keys {
		if k == outsideKey {
			t.Errorf("key from a different vnode range must not appear in this bucket response")
		}
	}
}

// --- PushSyncEntries tests ---

func TestPushSyncEntriesInvalidBody(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString("not json"))
	w := httptest.NewRecorder()

	h.PushSyncEntries(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestPushSyncEntriesAppliesValue(t *testing.T) {
	h := newTestHandler(t)
	body := `{"entries":{"fruit":[{"value":"apple","clocks":{"node1":1}}]}}`
	req := httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	h.PushSyncEntries(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
	e, ok, _ := h.store.Get("fruit")
	if !ok {
		t.Fatal("pushed entry not found in store")
	}
	if len(e.Siblings) != 1 || e.Siblings[0].Value != "apple" {
		t.Errorf("unexpected store contents: %+v", e.Siblings)
	}
}

func TestPushSyncEntriesAppliesTombstone(t *testing.T) {
	h := newTestHandler(t)
	body := `{"entries":{"k":[{"deleted":true,"clocks":{"node1":1}}]}}`
	req := httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	h.PushSyncEntries(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
	e, ok, _ := h.store.Get("k")
	if !ok || !e.Siblings[0].Deleted {
		t.Error("expected tombstone in store after push")
	}
}

// TestPushSyncEntriesTombstoneAge: a pushed tombstone keeps the sender's
// tomb_at, and one from an older node (no tomb_at) is aged from now.
func TestPushSyncEntriesTombstoneAge(t *testing.T) {
	old := time.Now().Add(-48 * time.Hour)
	for _, tc := range []struct {
		name  string
		field string
		want  func(time.Time) bool
	}{
		{"with tomb_at", fmt.Sprintf(`,"tomb_at":%d`, old.UnixNano()), func(got time.Time) bool { return got.Equal(old) }},
		{"older peer", "", func(got time.Time) bool { return time.Since(got) < time.Minute }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHandler(t)
			body := `{"entries":{"k":[{"deleted":true,"clocks":{"node1":1}` + tc.field + `}]}}`
			w := httptest.NewRecorder()
			h.PushSyncEntries(w, httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString(body)))
			if w.Code != http.StatusNoContent {
				t.Fatalf("expected 204, got %d", w.Code)
			}
			got, ok, err := h.store.TombstoneAge("k")
			if err != nil || !ok || !tc.want(got) {
				t.Errorf("tombstone age %v ok=%v err=%v", got, ok, err)
			}
		})
	}
}

func TestPushSyncEntriesMultipleKeys(t *testing.T) {
	h := newTestHandler(t)
	body := `{"entries":{
		"k1":[{"value":"v1","clocks":{"n":1}}],
		"k2":[{"value":"v2","clocks":{"n":1}}]
	}}`
	req := httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	h.PushSyncEntries(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
	for _, key := range []string{"k1", "k2"} {
		if _, ok, _ := h.store.Get(key); !ok {
			t.Errorf("expected %q in store after push", key)
		}
	}
}

func TestPushSyncEntriesDominatedEntryDropped(t *testing.T) {
	h := newTestHandler(t)
	// Seed a newer value first.
	h.store.Put("k", "new", store.VectorClockVersion{Clocks: map[string]uint64{"n": 2}})

	// Push an older version — must be silently ignored.
	body := `{"entries":{"k":[{"value":"old","clocks":{"n":1}}]}}`
	req := httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	h.PushSyncEntries(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
	e, _, _ := h.store.Get("k")
	if len(e.Siblings) != 1 || e.Siblings[0].Value != "new" {
		t.Errorf("dominated push should not overwrite newer local value: %+v", e.Siblings)
	}
}

// TestPeerEntriesSkipEmptyKey pins that an empty key from a peer is dropped
// before it reaches the store, on both paths that apply peer-supplied
// entries. The client API rejects "", but /sync/push and migration passed it
// through, and the sstable writer rejects an empty key, so one such entry
// wedged every later flush. The rest of the batch must still apply.
func TestPeerEntriesSkipEmptyKey(t *testing.T) {
	entries := map[string][]SyncSibling{
		"":   {{Value: "bad", Clocks: map[string]uint64{"n": 1}}},
		"ok": {{Value: "good", Clocks: map[string]uint64{"n": 1}}},
	}
	apply := map[string]func(t *testing.T, h *Handler){
		"sync push": func(t *testing.T, h *Handler) {
			body, _ := json.Marshal(SyncKeysResponse{Entries: entries})
			w := httptest.NewRecorder()
			h.PushSyncEntries(w, httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewReader(body)))
			if w.Code != http.StatusNoContent {
				t.Fatalf("push: got %d, want 204", w.Code)
			}
		},
		"migration": func(_ *testing.T, h *Handler) { h.applyEntries(entries) },
	}
	for name, run := range apply {
		t.Run(name, func(t *testing.T) {
			h := newTestHandler(t)
			run(t, h)
			if _, ok, _ := h.store.Get(""); ok {
				t.Error("empty key reached the store")
			}
			if e, ok, _ := h.store.Get("ok"); !ok || e.Siblings[0].Value != "good" {
				t.Errorf("valid entry in the same batch not applied: ok=%v %+v", ok, e.Siblings)
			}
		})
	}
}

func TestPushSyncEntriesEmptyBody(t *testing.T) {
	h := newTestHandler(t)
	body := `{"entries":{}}`
	req := httptest.NewRequest(http.MethodPost, "/sync/push", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	h.PushSyncEntries(w, req)

	if w.Code != http.StatusNoContent {
		t.Errorf("expected 204 for empty push, got %d", w.Code)
	}
}

func TestGetSyncState_UnknownVnode(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("node1", "10.0.0.1")

	var missing uint32
	known := make(map[uint32]bool)
	for _, vr := range h.ring.GetPrimaryVnodeRanges("node1") {
		known[vr.End] = true
	}
	for hv := uint32(1); ; hv++ {
		if !known[hv] {
			missing = hv
			break
		}
	}

	req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/sync?vnode=%d", missing), nil)
	w := httptest.NewRecorder()
	h.GetSyncState(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404 for unknown vnode, got %d", w.Code)
	}
}

func TestGetSyncState_ValidVnode(t *testing.T) {
	h := newTestHandler(t)
	h.memberList.Add("node1", "10.0.0.1")

	ranges := h.ring.GetPrimaryVnodeRanges("node1")
	if len(ranges) == 0 {
		t.Skip("no primary ranges")
	}

	req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/sync?vnode=%d", ranges[0].End), nil)
	w := httptest.NewRecorder()
	h.GetSyncState(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestGetSyncState_InvalidVnodeParam(t *testing.T) {
	h := newTestHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/sync?vnode=notanumber", nil)
	w := httptest.NewRecorder()
	h.GetSyncState(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestGetSyncKeys_MissingKeys(t *testing.T) {
	h := newTestHandler(t)
	body := `{"keys":["missing-key-1","missing-key-2"]}`
	req := httptest.NewRequest(http.MethodPost, "/sync/keys", strings.NewReader(body))
	w := httptest.NewRecorder()
	h.GetSyncKeys(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	var resp SyncKeysResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Entries) != 0 {
		t.Errorf("expected empty entries for missing keys, got %v", resp.Entries)
	}
}

// findKeyInOtherRange returns the first key that falls in otherRanges but not
// in selfRanges, by iterating candidate keys until one is found.
func findKeyInOtherRange(otherRanges, selfRanges []ring.VnodeRange) string {
	for i := 0; ; i++ {
		k := fmt.Sprintf("out-%d", i)
		kh := merkle.HashKey(k)
		inOther, inSelf := false, false
		for _, vr := range otherRanges {
			if vr.Contains(kh) {
				inOther = true
			}
		}
		for _, vr := range selfRanges {
			if vr.Contains(kh) {
				inSelf = true
			}
		}
		if inOther && !inSelf {
			return k
		}
	}
}

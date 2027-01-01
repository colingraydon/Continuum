package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/store"
)

// leavePair is a coordinator ("self") and a second node ("leaving") that
// the coordinator's member list holds as leaving, at RF=1, with the health
// filter main.go installs (only alive members take writes).
type leavePair struct {
	coord, leaver *Handler
	leaverSrv     *httptest.Server
}

func newLeavePair(t *testing.T) *leavePair {
	t.Helper()
	leaver := newTestHandler(t, withSelf("leaving"), withQuorum(1, 1, 1))
	srv := startTestServer(t, leaver)
	coord := newTestHandler(t, withQuorum(1, 1, 1))
	coord.ring.AddNode("self", "localhost:1")
	coord.memberList.Add("leaving", serverAddress(srv))
	coord.memberList.Merge([]*gossip.Member{{ID: "leaving", Address: serverAddress(srv), Heartbeat: 1, Status: gossip.MemberLeaving}})
	coord.ring.SetHealthFilter(func(id string) bool {
		m, ok := coord.memberList.Get(id)
		return ok && m.Status == gossip.MemberAlive
	})
	return &leavePair{coord: coord, leaver: leaver, leaverSrv: srv}
}

// keyOwnedBy returns a key whose RF=1 owner on h's ring is id.
func keyOwnedBy(t *testing.T, h *Handler, id, prefix string) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("%s-%d", prefix, i)
		if h.ring.GetReplicationNodes(key, 1)[0].ID == id {
			return key
		}
	}
	t.Fatalf("no key owned by %s", id)
	return ""
}

// serve runs one request through h's full route stack.
func serve(h *Handler, req *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	newMux(h).ServeHTTP(w, req)
	return w
}

// A coordinator writes around a leaving owner: the write goes to the next
// healthy node (here the coordinator itself) and never to the leaving one.
func TestWriteSkipsLeavingOwner(t *testing.T) {
	p := newLeavePair(t)
	key := keyOwnedBy(t, p.coord, "leaving", "w")

	w := serve(p.coord, httptest.NewRequest(http.MethodPut, "/keys/"+key+"?consistency=all", strings.NewReader(`{"value":"new"}`)))
	if w.Code != http.StatusNoContent {
		t.Fatalf("PUT status %d, want 204: %s", w.Code, w.Body)
	}
	if _, ok, _ := p.leaver.store.Get(key); ok {
		t.Error("the write reached the leaving owner")
	}
	if _, ok, _ := p.coord.store.Get(key); !ok {
		t.Error("the write did not reach the substitute")
	}
}

// A coordinator still reads from a leaving owner, which holds the values it
// took before the leave, and waits for its answer: at RF=1 the substitute
// alone has nothing yet. This holds after the leaving node drains too, since
// replica reads stay open.
func TestReadAsksLeavingOwner(t *testing.T) {
	p := newLeavePair(t)
	key := keyOwnedBy(t, p.coord, "leaving", "r")
	if err := p.leaver.store.Put(key, "before-leave", store.VectorClockVersion{Clocks: map[string]uint64{"leaving": 1}}); err != nil {
		t.Fatal(err)
	}

	for _, phase := range []string{"leaving", "drained"} {
		if phase == "drained" {
			if err := p.leaver.DrainForLeave(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		w := serve(p.coord, httptest.NewRequest(http.MethodGet, "/keys/"+key+"?consistency=all", nil))
		var nr NodeResponse
		if w.Code != http.StatusOK || json.NewDecoder(w.Body).Decode(&nr) != nil || nr.Value != "before-leave" {
			t.Errorf("%s: GET = %d %q, want 200 before-leave", phase, w.Code, nr.Value)
		}
	}
}

// A leaving owner that is also bootstrapping holds no complete data, so it
// is not read, exactly as a bootstrapping owner is not.
func TestLeavingOwnersSkipsBootstrapping(t *testing.T) {
	p := newLeavePair(t)
	p.coord.memberList.Merge([]*gossip.Member{{ID: "leaving", Heartbeat: 2, Status: gossip.MemberLeaving, Bootstrapping: true}})
	_, skipped := p.coord.ring.GetHealthyReplicationNodes(keyOwnedBy(t, p.coord, "leaving", "b"), 1)
	if len(skipped) != 1 {
		t.Fatalf("skipped = %v, want the leaving owner", skipped)
	}
	if got := p.coord.leavingOwners(skipped); len(got) != 0 {
		t.Errorf("leavingOwners = %v, want none for a bootstrapping member", got)
	}
}

// After DrainForLeave, a node refuses what would change its store or
// membership and keeps serving replica reads, anti-entropy reads, paxos and
// status routes.
func TestDrainForLeaveRoutes(t *testing.T) {
	h := newTestHandler(t)
	if err := h.DrainForLeave(context.Background()); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		method, path, body string
		peer               bool
		refused            bool
	}{
		{http.MethodGet, "/keys/k", "", false, true},
		{http.MethodPut, "/keys/k", `{"value":"v"}`, false, true},
		{http.MethodDelete, "/keys/k", `{}`, false, true},
		{http.MethodGet, "/keys?prefix=a", "", false, true},
		{http.MethodPut, "/keys/k", `{"value":"v"}`, true, true},
		{http.MethodDelete, "/keys/k", `{}`, true, true},
		{http.MethodPost, "/sync/push", `{}`, false, true},
		{http.MethodPost, "/nodes", `{"id":"x","address":"x:1"}`, false, true},
		{http.MethodDelete, "/nodes/x", "", false, true},
		{http.MethodGet, "/keys/k", "", true, false},
		{http.MethodGet, "/keys?prefix=a", "", true, false},
		{http.MethodGet, "/health", "", false, false},
		{http.MethodGet, "/nodes", "", false, false},
		{http.MethodGet, "/stats", "", false, false},
		{http.MethodGet, "/sync", "", false, false},
		{http.MethodPost, "/sync/keys", `{"keys":[]}`, false, false},
		{http.MethodPost, "/paxos/prepare", `{}`, false, false},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.peer {
			req.Header.Set(headerXProxiedFrom, "peer")
		}
		w := serve(h, req)
		refused := w.Code == http.StatusServiceUnavailable && strings.Contains(w.Body.String(), errNodeLeaving)
		if refused != tc.refused {
			t.Errorf("%s %s (peer=%v): code %d %q, refused=%v want %v", tc.method, tc.path, tc.peer, w.Code, w.Body, refused, tc.refused)
		}
	}
}

func TestLeaveGateWaitsForInFlight(t *testing.T) {
	var g leaveGate
	if !g.enter() {
		t.Fatal("enter refused before the drain")
	}
	drained := make(chan error, 1)
	go func() { drained <- g.drain(context.Background()) }()
	select {
	case err := <-drained:
		t.Fatalf("drain returned %v with a request in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	for !func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.draining }() {
		time.Sleep(time.Millisecond)
	}
	if g.enter() {
		t.Error("enter admitted a request during the drain")
	}
	g.exit()
	if err := <-drained; err != nil {
		t.Errorf("drain = %v, want nil", err)
	}
}

func TestLeaveGateDrainTimesOut(t *testing.T) {
	var g leaveGate
	g.enter()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := g.drain(ctx); err == nil {
		t.Error("drain with a stuck request returned nil")
	}
	g.exit() // late exit after a timed-out drain must not panic
}

func TestHealthReportsLeaving(t *testing.T) {
	p := newLeavePair(t)
	decode := func(h *Handler) map[string]any {
		var body map[string]any
		w := serve(h, httptest.NewRequest(http.MethodGet, "/health", nil))
		if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	if body := decode(p.coord); body["status"] != "ok" || body["leaving_nodes"] != float64(1) {
		t.Errorf("coordinator health = %v, want status ok and leaving_nodes 1", body)
	}
	p.leaver.memberList.BeginLeave()
	if body := decode(p.leaver); body["status"] != "leaving" {
		t.Errorf("leaving node health status = %v, want leaving", body["status"])
	}
}

// GET /nodes lists ring members; with ?all=true it adds the members that
// are off the ring, such as a node that finished leaving.
func TestGetNodesAllListsDeadMembers(t *testing.T) {
	p := newLeavePair(t)
	statuses := func(query string) map[string]string {
		w := serve(p.coord, httptest.NewRequest(http.MethodGet, "/nodes"+query, nil))
		var nodes []NodeResponse
		if err := json.NewDecoder(w.Body).Decode(&nodes); err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, n := range nodes {
			out[n.ID] = n.Status
		}
		return out
	}
	if got := statuses(""); got["leaving"] != "leaving" {
		t.Errorf("GET /nodes = %v, want leaving listed as leaving", got)
	}
	p.coord.memberList.Merge([]*gossip.Member{{ID: "leaving", Heartbeat: 5, Status: gossip.MemberDead}})
	if got := statuses(""); got["leaving"] != "" {
		t.Errorf("GET /nodes = %v, want the dead member off the list", got)
	}
	if got := statuses("?all=true"); got["leaving"] != "dead" || got["self"] != "alive" {
		t.Errorf("GET /nodes?all=true = %v, want leaving=dead and self=alive", got)
	}
}

func TestScanTargetsIncludeLeaving(t *testing.T) {
	p := newLeavePair(t)
	found := false
	for _, m := range p.coord.scanTargets() {
		found = found || m.ID == "leaving"
	}
	if !found {
		t.Error("scanTargets left out the leaving member, which may hold the only copy")
	}
}

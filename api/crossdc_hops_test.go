package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/paxos"
	"github.com/colingraydon/continuum/internal/ring"
)

// Issue #205: reads, scans and CAS phases to a replica in another DC must run
// on the WAN budget (CROSS_DC_REPLICA_TIMEOUT_MS), as writes and migration
// already do. Each test points the hop at a peer that answers after
// wanPeerDelay: past the same-DC budget (and past twice it, the CAS
// budget), well inside the WAN one.
const (
	lanBudget    = 40 * time.Millisecond
	wanBudget    = 2 * time.Second
	wanPeerDelay = 150 * time.Millisecond
)

// newWANHandler is a us-east coordinator with a short same-DC budget and a
// long WAN budget.
func newWANHandler(t *testing.T) *Handler {
	t.Helper()
	return newTestHandler(t, withConfig(func(c *HandlerConfig) {
		c.SelfDC = "us-east"
		c.ReplicaTimeout = lanBudget
		c.CrossDCReplicaTimeout = wanBudget
	}))
}

// slowPeer serves body as JSON after wanPeerDelay, for every request.
func slowPeer(t *testing.T, body any) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(wanPeerDelay)
		w.Header().Set(contentTypeHeader, contentTypeJSON)
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

func TestReadNodeUsesWANBudgetAcrossDCs(t *testing.T) {
	h := newWANHandler(t)
	addr := slowPeer(t, NodeResponse{ID: "peer", Value: "v"})

	r := h.readNode(&ring.Node{ID: "peer", Address: addr, DC: "eu-west"}, "k")

	if r.err != nil {
		t.Fatalf("cross-DC read failed: %v; want it to wait on the WAN budget", r.err)
	}
	if r.resp.Value != "v" {
		t.Errorf("read value %q, want v", r.resp.Value)
	}
}

func TestReadNodeKeepsLANBudgetInDC(t *testing.T) {
	h := newWANHandler(t)
	addr := slowPeer(t, NodeResponse{ID: "peer", Value: "v"})

	if r := h.readNode(&ring.Node{ID: "peer", Address: addr, DC: "us-east"}, "k"); r.err == nil {
		t.Fatal("same-DC read outlived the same-DC budget")
	}
}

func TestSendPrepareUsesWANBudgetAcrossDCs(t *testing.T) {
	h := newWANHandler(t)
	addr := slowPeer(t, prepareResponse{Promise: paxos.Promise{OK: true}})

	resp, err := h.sendPrepare(&ring.Node{ID: "peer", Address: addr, DC: "eu-west"}, "k", h.nextBallot())

	if err != nil {
		t.Fatalf("cross-DC prepare failed: %v; want it to wait on the WAN budget", err)
	}
	if !resp.OK {
		t.Error("prepare not promised")
	}
}

func TestSendPrepareKeepsLANBudgetInDC(t *testing.T) {
	h := newWANHandler(t)
	addr := slowPeer(t, prepareResponse{Promise: paxos.Promise{OK: true}})

	if _, err := h.sendPrepare(&ring.Node{ID: "peer", Address: addr, DC: "us-east"}, "k", h.nextBallot()); err == nil {
		t.Fatal("same-DC prepare outlived the same-DC CAS budget")
	}
}

func TestSendProposeUsesWANBudgetAcrossDCs(t *testing.T) {
	h := newWANHandler(t)
	addr := slowPeer(t, paxos.Promise{OK: true})

	p := h.sendPropose(&ring.Node{ID: "peer", Address: addr, DC: "eu-west"}, paxos.Mutation{Key: "k", Ballot: h.nextBallot()})

	if p == nil || !p.OK {
		t.Fatalf("cross-DC propose = %v; want an accept within the WAN budget", p)
	}
}

func TestCoordinatorScanUsesWANBudgetAcrossDCs(t *testing.T) {
	h := newWANHandler(t)
	addr := slowPeer(t, ScanResponse{Items: []ScanItem{{Key: "ab", Siblings: []SiblingResponse{{Value: "v"}}}}})
	h.memberList.Merge([]*gossip.Member{{ID: "peer", Address: addr, DC: "eu-west", Status: gossip.MemberAlive}})

	w := httptest.NewRecorder()
	h.ScanKeys(w, httptest.NewRequest(http.MethodGet, "/keys?prefix=a&limit=10", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("cross-DC scan got %d: %s; want 200 within the WAN budget", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"ab"`) {
		t.Errorf("scan body %s is missing the remote key", w.Body.String())
	}
}

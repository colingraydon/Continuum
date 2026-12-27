package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestAddNodeWithGossipAddress verifies that POST /nodes forwards the optional
// gossip_address to the member list so gossip reaches nodes on heterogeneous
// ports (e.g. local multi-process clusters).
func TestAddNodeWithGossipAddress(t *testing.T) {
	h := newTestHandler(t)
	body := `{"id": "node1", "address": "10.0.0.1:8080", "gossip_address": "10.0.0.1:9555"}`
	req := httptest.NewRequest(http.MethodPost, "/nodes", bytes.NewBufferString(body))
	w := httptest.NewRecorder()

	h.AddNode(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", w.Code)
	}
	m, ok := h.memberList.Get("node1")
	if !ok {
		t.Fatal("node1 not in member list")
	}
	if m.GossipAddr != "10.0.0.1:9555" {
		t.Errorf("expected gossip addr stored on member, got %q", m.GossipAddr)
	}
}

// TestSeedGossipAddr covers #183: a seed joiner asks its seed over HTTP for
// the seed's own gossip address, which may sit on a different port from the
// joiner's. GET /nodes marks the serving node's entry self and carries its
// gossip_address. Any lookup that cannot name it is an error, so the caller
// falls back to the shared-port guess.
func TestSeedGossipAddr(t *testing.T) {
	cases := []struct {
		name       string
		seedGossip string
		serve      func(seed http.Handler) http.Handler
		want       string
	}{
		{name: "self entry", seedGossip: "127.0.0.1:9555", want: "127.0.0.1:9555"},
		{name: "seed advertises no gossip address"},
		{name: "non-200", seedGossip: "127.0.0.1:9555", serve: func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) })
		}},
		{name: "not JSON", seedGossip: "127.0.0.1:9555", serve: func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("nope")) })
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seed := newTestHandler(t)
			seed.ring.AddNode("self", "127.0.0.1:1")
			seed.memberList.Add("peer", "127.0.0.1:2")
			seed.memberList.SetSelfGossipAddr(tc.seedGossip)
			srvHandler := newMux(seed)
			if tc.serve != nil {
				srvHandler = tc.serve(srvHandler)
			}
			srv := httptest.NewServer(srvHandler)
			t.Cleanup(srv.Close)

			got, err := newTestHandler(t).SeedGossipAddr(serverAddress(srv))
			if tc.want == "" {
				if err == nil {
					t.Fatalf("SeedGossipAddr = %q, want an error", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("SeedGossipAddr = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

func TestSeedGossipAddr_Unreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	addr := serverAddress(srv)
	srv.Close()
	if got, err := newTestHandler(t).SeedGossipAddr(addr); err == nil {
		t.Fatalf("SeedGossipAddr = %q, want an error for a closed seed", got)
	}
}

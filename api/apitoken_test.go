package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

var testToken = strings.Repeat("t", apitoken.MinBytes)

// newTokenServer is an in-process node with RF=2, W=2 behind tokens.
func newTokenServer(t *testing.T, id string, tokens apitoken.Tokens) *httptest.Server {
	t.Helper()
	r := ring.NewRing(50)
	ml := gossip.NewMemberList(id, "", func(m *gossip.Member, status gossip.MemberStatus) {
		if status == gossip.MemberAlive {
			r.AddNode(m.ID, m.Address)
		}
	})
	srv := httptest.NewServer(NewServer(r, ml, store.New(), HandlerConfig{
		SelfID: id, ReplicationFactor: 2, WriteQuorum: 2, ReadQuorum: 1,
		ReplicaTimeout: time.Second, APITokens: tokens,
	}, nil))
	t.Cleanup(srv.Close)
	ml.Add(id, serverAddress(srv)) // self on its own ring, as main.go does
	return srv
}

// tokenRequest sends method path with an optional bearer token.
func tokenRequest(t *testing.T, srv *httptest.Server, method, path, body, token string, hdr ...string) int {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(contentTypeHeader, contentTypeJSON)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// meshTokenServers registers every server on every other, with the token.
func meshTokenServers(t *testing.T, token string, srvs map[string]*httptest.Server) {
	t.Helper()
	for _, a := range srvs {
		for id, b := range srvs {
			if a == b {
				continue // each server already holds itself
			}
			body := `{"id":"` + id + `","address":"` + serverAddress(b) + `"}`
			if code := tokenRequest(t, a, http.MethodPost, "/nodes", body, token); code >= 300 {
				t.Fatalf("register %s: %d", id, code)
			}
		}
	}
}

func TestAPIToken_ClusterReplicatesWithToken(t *testing.T) {
	// Arrange: W=2 means the write succeeds only if the coordinator's replica
	// sub-write, which carries the node's own token, passes the peer's check.
	toks := apitoken.Tokens{testToken}
	srvs := map[string]*httptest.Server{"a": newTokenServer(t, "a", toks), "b": newTokenServer(t, "b", toks)}
	meshTokenServers(t, testToken, srvs)

	// Act + Assert
	if code := tokenRequest(t, srvs["a"], http.MethodPut, "/keys/k", `{"value":"v"}`, testToken); code != http.StatusNoContent {
		t.Fatalf("W=2 write with token: got %d, want 204", code)
	}
	if code := tokenRequest(t, srvs["b"], http.MethodGet, "/keys/k", "", testToken); code != http.StatusOK {
		t.Errorf("read on the peer: got %d, want 200", code)
	}
}

func TestAPIToken_RejectsWithoutToken(t *testing.T) {
	srv := newTokenServer(t, "a", apitoken.Tokens{testToken})
	cases := []struct {
		name, method, path, body string
		hdr                      []string
		want                     int
	}{
		{"client write", http.MethodPut, "/keys/k", `{"value":"v"}`, nil, http.StatusUnauthorized},
		{"client read", http.MethodGet, "/keys/k", "", nil, http.StatusUnauthorized},
		// A client cannot pose as a replica to skip the check.
		{"spoofed replica write", http.MethodPut, "/keys/k", `{"value":"v"}`, []string{headerXProxiedFrom, "b"}, http.StatusUnauthorized},
		{"membership change", http.MethodPost, "/nodes", `{"id":"x","address":"x:1"}`, nil, http.StatusUnauthorized},
		{"health probe", http.MethodGet, "/health", "", nil, http.StatusOK},
	}
	for _, tc := range cases {
		if code := tokenRequest(t, srv, tc.method, tc.path, tc.body, "", tc.hdr...); code != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, code, tc.want)
		}
	}
}

func TestAPIToken_MismatchedPeerTokenFailsReplication(t *testing.T) {
	// A node holding a different token is refused by its peer, so a write
	// that needs the peer's ack cannot reach quorum.
	other := strings.Repeat("o", apitoken.MinBytes)
	srvs := map[string]*httptest.Server{
		"a": newTokenServer(t, "a", apitoken.Tokens{testToken}),
		"b": newTokenServer(t, "b", apitoken.Tokens{other, testToken}), // accepts both
	}
	// b accepts a's token, but a does not accept b's first token. Register
	// with a token each side accepts.
	meshTokenServers(t, testToken, srvs)

	if code := tokenRequest(t, srvs["b"], http.MethodPut, "/keys/k", `{"value":"v"}`, testToken); code != http.StatusServiceUnavailable {
		t.Errorf("W=2 write whose replica hop is refused: got %d, want 503", code)
	}
	// The other direction works: b accepts a's token.
	if code := tokenRequest(t, srvs["a"], http.MethodPut, "/keys/k2", `{"value":"v"}`, testToken); code != http.StatusNoContent {
		t.Errorf("W=2 write whose replica hop is accepted: got %d, want 204", code)
	}
}

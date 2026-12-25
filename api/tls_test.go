package api

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

func TestNodeScheme(t *testing.T) {
	if got := NodeScheme(nil); got != "http" {
		t.Errorf("NodeScheme(nil) = %q, want http", got)
	}
	if got := NodeScheme(&tls.Config{}); got != "https" {
		t.Errorf("NodeScheme(tls) = %q, want https", got)
	}
}

// An injected transport (the simulation's network) must survive turning TLS
// on, and TLS alone must get a transport that verifies with its config.
func TestNodeTransport(t *testing.T) {
	injected := http.RoundTripper(&http.Transport{})
	if got := nodeTransport(HandlerConfig{Transport: injected, TLS: &tls.Config{}}); got != injected {
		t.Error("TLS replaced an injected transport")
	}
	if got := nodeTransport(HandlerConfig{}); got != nil {
		t.Errorf("plaintext without injection = %v, want nil (default transport)", got)
	}
	cfg := &tls.Config{ServerName: "x"}
	tr, ok := nodeTransport(HandlerConfig{TLS: cfg}).(*http.Transport)
	if !ok || tr.TLSClientConfig != cfg {
		t.Fatalf("TLS transport = %#v, want one using the given config", tr)
	}
}

// With TLS configured, the coordinator's replica sub-write goes out as
// HTTPS and is verified against the configured roots.
func TestReplicaWriteOverTLS(t *testing.T) {
	var gotTLS atomic.Bool
	replica := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTLS.Store(r.TLS != nil)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer replica.Close()
	roots := replica.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs

	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", func(m *gossip.Member, status gossip.MemberStatus) {
		if status == gossip.MemberAlive {
			r.AddNode(m.ID, m.Address)
		}
	})
	h := NewHandler(r, ml, store.New(), HandlerConfig{
		SelfID: "self", ReplicationFactor: 2, WriteQuorum: 2, ReadQuorum: 1,
		ReplicaTimeout: time.Second, TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
	}, nil)
	ml.Add("self", "localhost:8080")
	ml.Add("replica1", strings.TrimPrefix(replica.URL, "https://"))

	w := httptest.NewRecorder()
	h.PutKey(w, httptest.NewRequest(http.MethodPut, "/keys/k", bytes.NewBufferString(`{"value":"v"}`)))
	if w.Code != http.StatusNoContent {
		t.Fatalf("PUT with W=2 over TLS: status %d, body %s", w.Code, w.Body)
	}
	if !gotTLS.Load() {
		t.Fatal("replica sub-write did not arrive over TLS")
	}
}

func TestIsPeerRequest(t *testing.T) {
	cases := []struct {
		method, path string
		proxied      bool
		want         bool
	}{
		{http.MethodPost, "/nodes", false, true},
		{http.MethodGet, "/nodes", false, false},
		{http.MethodDelete, "/nodes/n1", false, true},
		{http.MethodPost, "/gossip", false, true},
		{http.MethodPost, "/paxos/prepare", false, true},
		{http.MethodGet, "/sync", false, true},
		{http.MethodPost, "/sync/push", false, true},
		{http.MethodPut, "/keys/k", false, false},
		{http.MethodPut, "/keys/k", true, true},
		{http.MethodGet, "/keys", true, true},
		{http.MethodGet, "/keys", false, false},
		{http.MethodPost, "/replicate", false, false},
		{http.MethodGet, "/health", false, false},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.proxied {
			req.Header.Set(headerXProxiedFrom, "peer")
		}
		if got := isPeerRequest(req); got != tc.want {
			t.Errorf("%s %s proxied=%v: isPeerRequest = %v, want %v", tc.method, tc.path, tc.proxied, got, tc.want)
		}
	}
}

// With RequirePeerCert, node-to-node routes need a verified certificate and
// client routes do not. Without it, nothing is gated.
func TestRequirePeerCert(t *testing.T) {
	gated := func(require bool) http.Handler {
		h := newTestHandler(t)
		h.requirePeerCert = require
		return BuildMux(h)
	}
	status := func(mux http.Handler, method, path string, verified bool) int {
		req := httptest.NewRequest(method, path, strings.NewReader(`{}`))
		if verified {
			req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{}}}}
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w.Code
	}
	on := gated(true)
	if code := status(on, http.MethodPost, "/gossip", false); code != http.StatusForbidden {
		t.Errorf("gossip without a peer cert: %d, want 403", code)
	}
	if code := status(on, http.MethodPost, "/gossip", true); code == http.StatusForbidden {
		t.Error("gossip with a verified peer cert was refused")
	}
	if code := status(on, http.MethodGet, "/health", false); code != http.StatusOK {
		t.Errorf("health without a cert: %d, want 200", code)
	}
	if code := status(gated(false), http.MethodPost, "/gossip", false); code == http.StatusForbidden {
		t.Error("gossip refused with RequirePeerCert off")
	}
}

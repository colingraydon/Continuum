//go:build e2e

package e2e

import (
	"crypto/tls"
	"net/http"
	"strings"
	"testing"

	"github.com/colingraydon/continuum/tests/harness"
)

// clientFor returns a client that trusts pki's CA and, if withCert, presents
// a certificate pki issued: an operator or a peer, as far as a node can tell.
func clientFor(t *testing.T, pki *harness.PKI, withCert bool) *http.Client {
	t.Helper()
	cfg := &tls.Config{RootCAs: pki.Pool}
	if withCert {
		certFile, keyFile := pki.Issue(t, "operator")
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
}

// With peer certificates required, a cluster still replicates: every node
// presents its own certificate on its replica sub-writes, so a W=3 write
// succeeds only if all three accepted the others as peers.
func TestProcessMTLSReplication(t *testing.T) {
	pki := harness.NewPKI(t)
	env := []string{"REPLICATION_FACTOR=3", "WRITE_QUORUM=3", "READ_QUORUM=1", "TLS_REQUIRE_PEER_CERT=true"}
	operator := clientFor(t, pki, true)
	nodes := []*testNode{startNodeWith(t, pki, env...), startNodeWith(t, pki, env...), startNodeWith(t, pki, env...)}
	for _, n := range nodes {
		n.client = operator
	}
	mesh(t, nodes...)

	if code := nodes[0].put(t, "fruit", "mango"); code != http.StatusNoContent {
		t.Fatalf("PUT with peer certs required: got %d, want 204", code)
	}
	for _, n := range nodes {
		if nr, code := n.get(t, "fruit"); code != http.StatusOK || nr.Value != "mango" {
			t.Errorf("node %s: code=%d value=%q, want 200 mango", n.id, code, nr.Value)
		}
	}
}

// A caller without a cluster certificate can use the client API but cannot
// join the ring or write as a replica.
func TestProcessMTLSRefusesUncertifiedPeers(t *testing.T) {
	pki := harness.NewPKI(t)
	n := startNodeWith(t, pki, "TLS_REQUIRE_PEER_CERT=true")
	n.client = clientFor(t, pki, false)

	if code := n.put(t, "k", "v"); code != http.StatusNoContent {
		t.Fatalf("client PUT without a cert: got %d, want 204", code)
	}
	join, err := n.client.Post(n.baseURL+"/nodes", "application/json", strings.NewReader(`{"id":"evil","address":"10.0.0.9:8080"}`))
	if err != nil {
		t.Fatal(err)
	}
	join.Body.Close()
	if join.StatusCode != http.StatusForbidden {
		t.Errorf("join without a cert: got %d, want 403", join.StatusCode)
	}
	req, _ := http.NewRequest(http.MethodPut, n.baseURL+"/keys/k", strings.NewReader(`{"value":"forged","clocks":{"x":99}}`))
	req.Header.Set("X-Proxied-From", "evil")
	sub, err := n.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	sub.Body.Close()
	if sub.StatusCode != http.StatusForbidden {
		t.Errorf("replica sub-write without a cert: got %d, want 403", sub.StatusCode)
	}
}

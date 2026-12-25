//go:build e2e

package e2e

import (
	"net/http"
	"testing"

	"github.com/colingraydon/continuum/tests/harness"
)

// A TLS cluster replicates over HTTPS: with W=3, the write returns only after
// both peers acknowledged their replica sub-writes, so every node holds the
// value and the coordinator's fan-out reached them over TLS.
func TestProcessTLSReplication(t *testing.T) {
	pki := harness.NewPKI(t)
	env := []string{"REPLICATION_FACTOR=3", "WRITE_QUORUM=3", "READ_QUORUM=1"}
	n1 := startNodeWith(t, pki, env...)
	n2 := startNodeWith(t, pki, env...)
	n3 := startNodeWith(t, pki, env...)
	mesh(t, n1, n2, n3)

	if code := n1.put(t, "fruit", "mango"); code != http.StatusNoContent {
		t.Fatalf("PUT over TLS: got %d, want 204", code)
	}
	for _, n := range []*testNode{n1, n2, n3} {
		if nr, code := n.get(t, "fruit"); code != http.StatusOK || nr.Value != "mango" {
			t.Errorf("node %s: code=%d value=%q, want 200 mango", n.id, code, nr.Value)
		}
	}
}

// A TLS node does not answer plaintext HTTP, so a node left without TLS in
// a TLS cluster fails loudly rather than talking in the clear.
func TestProcessTLSRejectsPlaintext(t *testing.T) {
	n := startNodeWith(t, harness.NewPKI(t))
	resp, err := http.Get("http://" + n.addr + "/health")
	if err != nil {
		return // the server closed the connection: also a refusal
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("plaintext request to a TLS node: status %d, want 400", resp.StatusCode)
	}
}

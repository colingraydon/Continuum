//go:build e2e

package e2e

import (
	"net/http"
	"strings"
	"testing"

	"github.com/colingraydon/continuum/internal/apitoken"
)

// TestProcessAPITokenReplication runs three real processes with API_TOKEN
// set. A W=3 write returns only after both peers accepted the coordinator's
// replica sub-writes, which carry the node's own token, and a request
// without the token is refused.
func TestProcessAPITokenReplication(t *testing.T) {
	tok := strings.Repeat("e", apitoken.MinBytes)
	env := []string{"REPLICATION_FACTOR=3", "WRITE_QUORUM=3", "READ_QUORUM=1", "API_TOKEN=" + tok}
	authed := &http.Client{Transport: apitoken.Transport(apitoken.Tokens{tok}, nil)}
	var nodes []*testNode
	for i := 0; i < 3; i++ {
		n := startNode(t, env...) // becomes healthy: GET /health needs no token
		n.client = authed
		nodes = append(nodes, n)
	}
	mesh(t, nodes...)

	// Act + Assert: the authorized client writes through all three nodes.
	if code := nodes[0].put(t, "fruit", "mango"); code != http.StatusNoContent {
		t.Fatalf("W=3 PUT with token: got %d, want 204", code)
	}
	for _, n := range nodes {
		if nr, code := n.get(t, "fruit"); code != http.StatusOK || nr.Value != "mango" {
			t.Errorf("node %s: code=%d value=%q, want 200 mango", n.id, code, nr.Value)
		}
	}

	// Assert: without the token the same node refuses.
	anon := *nodes[0]
	anon.client = nil
	if code := anon.put(t, "fruit", "kiwi"); code != http.StatusUnauthorized {
		t.Errorf("PUT without token: got %d, want 401", code)
	}
}

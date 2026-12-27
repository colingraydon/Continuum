package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// newHandlerWithSlowReplica starts an httptest.Server that hangs for hangFor
// before responding, registers it in the returned handler's ring, and returns
// both. The handler is configured with replicaTimeout so the slow replica will
// always exceed it. Callers must defer slow.Close().
func newHandlerWithSlowReplica(t *testing.T, replicaTimeout, hangFor time.Duration) (*Handler, *httptest.Server) {
	t.Helper()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(hangFor):
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))

	// writeQuorum=2, readQuorum=2: self counts as one, slow replica must ack for quorum.
	h := newTestHandler(t, withQuorum(3, 2, 2), withConfig(func(c *HandlerConfig) { c.ReplicaTimeout = replicaTimeout }))

	replicaAddr := strings.TrimPrefix(slow.URL, "http://")
	h.memberList.Add("self", "localhost:8080")
	h.memberList.Add("replica1", replicaAddr)

	return h, slow
}

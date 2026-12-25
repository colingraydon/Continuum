package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

const (
	testMaxBody         = 1 << 10
	testMaxInternalBody = 4 << 10
)

// jsonBodyOfSize returns a syntactically valid JSON object of exactly n bytes.
// Its one field is unknown to every request type, so it decodes cleanly
// whenever it fits under the limit.
func jsonBodyOfSize(n int) string {
	const wrapper = `{"pad":""}`
	return `{"pad":"` + strings.Repeat("a", n-len(wrapper)) + `"}`
}

func newLimitedMux(t *testing.T) http.Handler {
	t.Helper()
	r := ring.NewRing(10)
	return BuildMux(NewHandler(r, newTestMemberList(r), store.New(), HandlerConfig{
		SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1,
		ReplicaTimeout: time.Second, MaxBodyBytes: testMaxBody, MaxInternalBodyBytes: testMaxInternalBody,
	}, nil))
}

var jsonBodyRoutes = []struct {
	method, path string
	proxied      bool // sent as a replica sub-request (X-Proxied-From)
	limit        int
}{
	{http.MethodPost, "/nodes", false, testMaxBody},
	{http.MethodPut, "/keys/k", false, testMaxBody},
	{http.MethodDelete, "/keys/k", false, testMaxBody},
	{http.MethodPost, "/replicate", false, testMaxBody},
	{http.MethodPost, "/gossip", false, testMaxBody},
	// Node-to-node bodies wrap a client value in clocks or ballots, so they
	// get the internal limit: a value the coordinator accepted must not be
	// rejected at its replicas.
	{http.MethodPut, "/keys/k", true, testMaxInternalBody},
	{http.MethodDelete, "/keys/k", true, testMaxInternalBody},
	{http.MethodPost, "/paxos/prepare", false, testMaxInternalBody},
	{http.MethodPost, "/paxos/propose", false, testMaxInternalBody},
	{http.MethodPost, "/paxos/commit", false, testMaxInternalBody},
	{http.MethodPost, "/sync/keys", false, testMaxInternalBody},
	{http.MethodPost, "/sync/push", false, testMaxInternalBody},
}

// serveBody sends a JSON body of n bytes to the route and returns the status.
func serveBody(mux http.Handler, method, path string, proxied bool, n int) int {
	req := httptest.NewRequest(method, path, strings.NewReader(jsonBodyOfSize(n)))
	if proxied {
		req.Header.Set(headerXProxiedFrom, "peer")
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	return w.Code
}

func routeName(method, path string, proxied bool) string {
	if proxied {
		return method + " " + path + " (replica)"
	}
	return method + " " + path
}

// Every endpoint that decodes a JSON body must stop reading at its limit and
// answer 413. Without a limit, one request can make a node buffer an
// arbitrarily large body and decode it into memory.
func TestOversizedBodyIsRejected(t *testing.T) {
	mux := newLimitedMux(t)
	for _, rt := range jsonBodyRoutes {
		t.Run(routeName(rt.method, rt.path, rt.proxied), func(t *testing.T) {
			if code := serveBody(mux, rt.method, rt.path, rt.proxied, rt.limit+1); code != http.StatusRequestEntityTooLarge {
				t.Fatalf("body of %d bytes: got %d, want 413", rt.limit+1, code)
			}
		})
	}
}

// A body at the limit is still read. On the internal routes that means a body
// over the client limit passes, which is what keeps a replica from refusing a
// write its coordinator accepted.
func TestBodyAtLimitIsAccepted(t *testing.T) {
	mux := newLimitedMux(t)
	for _, rt := range jsonBodyRoutes {
		t.Run(routeName(rt.method, rt.path, rt.proxied), func(t *testing.T) {
			if code := serveBody(mux, rt.method, rt.path, rt.proxied, rt.limit); code == http.StatusRequestEntityTooLarge {
				t.Fatalf("body of exactly %d bytes rejected as too large", rt.limit)
			}
		})
	}
}

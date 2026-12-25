package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// fuzzRoutes are the endpoints that decode a request body, with the query
// strings that switch them onto other code paths.
var fuzzRoutes = []struct{ method, target string }{
	{http.MethodPost, "/nodes"},
	{http.MethodPut, "/keys/k"},
	{http.MethodPut, "/keys/k?cas=true"},
	{http.MethodPut, "/keys/k?consistency=all"},
	{http.MethodDelete, "/keys/k"},
	{http.MethodPost, "/replicate"},
	{http.MethodPost, "/gossip"},
	{http.MethodPost, "/paxos/prepare"},
	{http.MethodPost, "/paxos/propose"},
	{http.MethodPost, "/paxos/commit"},
	{http.MethodPost, "/sync/keys"},
	{http.MethodPost, "/sync/push"},
}

// FuzzJSONEndpoints sends an arbitrary body to every JSON endpoint, as a
// client and as a replica sub-request. The endpoints are reachable by any
// host on the network, so no body may panic a handler. Status codes are not
// checked: 4xx and 503 are both legitimate answers to garbage.
func FuzzJSONEndpoints(f *testing.F) {
	for _, s := range []string{
		`{"value":"v","clocks":{"n1":1}}`,
		`{"id":"n1","address":"10.0.0.1:8080"}`,
		`{"key":"k","value":"v","clocks":{"n1":1},"ballot":{"counter":1,"node":"n1"}}`,
		`{"keys":["a","b"]}`,
		`{"entries":{"k":[{"value":"v","clocks":{"n1":1}}]}}`,
		`{"entries":{"k":[null]}}`,
		`{"members":[null]}`,
		`null`,
		``,
	} {
		for i := range fuzzRoutes {
			f.Add(uint8(i), false, []byte(s))
		}
	}
	f.Fuzz(func(t *testing.T, route uint8, proxied bool, body []byte) {
		rt := fuzzRoutes[int(route)%len(fuzzRoutes)]
		mux := BuildMux(newTestHandler(t))
		req := httptest.NewRequest(rt.method, rt.target, strings.NewReader(string(body)))
		if proxied {
			req.Header.Set(headerXProxiedFrom, "peer")
		}
		mux.ServeHTTP(httptest.NewRecorder(), req)
	})
}

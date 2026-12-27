package api

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// observedRequest is one HTTPRequest event.
type observedRequest struct {
	method, route string
	status        int
}

// recordingObserver is an Observer that keeps every event.
type recordingObserver struct {
	mu       sync.Mutex
	requests []observedRequest
	lookups  int
	outcomes []string
	phases   map[string]int
	finished int
}

func (o *recordingObserver) CASFinished(outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.outcomes = append(o.outcomes, outcome)
}

func (o *recordingObserver) PaxosPhase(phase string, _ time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.phases == nil {
		o.phases = map[string]int{}
	}
	o.phases[phase]++
}

func (o *recordingObserver) InFlightRoundFinished() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finished++
}

func (o *recordingObserver) HTTPRequest(method, route string, status int, _ time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.requests = append(o.requests, observedRequest{method, route, status})
}

func (o *recordingObserver) KeyLookup() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lookups++
}

func (o *recordingObserver) snapshot() ([]observedRequest, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]observedRequest(nil), o.requests...), o.lookups
}

// newObservedServer is NewServer with obs and, optionally, a /metrics handler.
func newObservedServer(t *testing.T, obs Observer, metricsHandler http.Handler) http.Handler {
	t.Helper()
	return BuildMux(newTestHandler(t, withVnodes(50), withoutRingWiring(), withConfig(func(c *HandlerConfig) {
		c.Observer, c.MetricsHandler = obs, metricsHandler
	})))
}

func TestServer_ReportsRequestsToObserver(t *testing.T) {
	// Arrange
	obs := &recordingObserver{}
	srv := newObservedServer(t, obs, nil)

	// Act: the request passes the real mux and the peer-cert wrapper, so
	// this also checks that req.Pattern reaches the middleware.
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/nodes", nil))

	// Assert
	reqs, _ := obs.snapshot()
	if len(reqs) != 1 || reqs[0] != (observedRequest{"GET", "/nodes", 200}) {
		t.Errorf("observed %+v, want one GET /nodes 200", reqs)
	}
}

func TestServer_ReportsKeyLookups(t *testing.T) {
	// Arrange: a ring with self, so a read reaches the replica-set lookup.
	obs := &recordingObserver{}
	h := newTestHandler(t, withQuorum(1, 1, 1), withConfig(func(c *HandlerConfig) { c.Observer = obs }))
	h.ring.AddNode("self", "localhost:0")

	// Act
	h.GetNode(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/keys/k", nil))

	// Assert
	if _, lookups := obs.snapshot(); lookups != 1 {
		t.Errorf("key lookups = %d, want 1", lookups)
	}
}

func TestServer_NilObserverIsSafe(t *testing.T) {
	w := httptest.NewRecorder()
	newObservedServer(t, nil, nil).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes", nil))
	if w.Code != http.StatusOK {
		t.Errorf("GET /nodes with no observer: %d, want 200", w.Code)
	}
}

func TestServer_MetricsRouteServesInjectedHandler(t *testing.T) {
	metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("injected"))
	})
	for _, tc := range []struct {
		name    string
		handler http.Handler
		want    int
	}{
		{"injected", metricsHandler, http.StatusOK},
		{"none", nil, http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		newObservedServer(t, nil, tc.handler).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if w.Code != tc.want {
			t.Errorf("%s: GET /metrics = %d, want %d", tc.name, w.Code, tc.want)
		}
	}
}

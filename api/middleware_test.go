package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// routed serves next under pattern, as BuildMux does, so the middleware sees
// a matched route.
func routed(pattern string, next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(pattern, next)
	return mux
}

// serveObserved runs one request through metricsMiddleware around a mux that
// answers pattern with status, and returns what the observer saw.
func serveObserved(t *testing.T, pattern string, status int, method, path string) []observedRequest {
	t.Helper()
	obs := &recordingObserver{}
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if status != 0 {
			w.WriteHeader(status)
		}
	})
	metricsMiddleware(obs, routed(pattern, next)).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, nil))
	reqs, _ := obs.snapshot()
	return reqs
}

func TestMiddlewareReportsStatus(t *testing.T) {
	cases := []struct {
		name   string
		status int // 0: the handler writes no header
		want   int
	}{
		{"explicit 200", http.StatusOK, 200},
		{"error", http.StatusInternalServerError, 500},
		{"defaults to 200", 0, 200},
	}
	for _, tc := range cases {
		reqs := serveObserved(t, "GET /nodes", tc.status, http.MethodGet, "/nodes")
		if len(reqs) != 1 || reqs[0] != (observedRequest{"GET", "/nodes", tc.want}) {
			t.Errorf("%s: observed %+v, want one GET /nodes %d", tc.name, reqs, tc.want)
		}
	}
}

func TestMiddlewareLabelsByRouteNotKey(t *testing.T) {
	// The bug this guards against: labeling with the raw URL path made one
	// time series per distinct key.
	for i := 0; i < 3; i++ {
		reqs := serveObserved(t, "GET /keys/", http.StatusOK, http.MethodGet, fmt.Sprintf("/keys/k%d", i))
		if len(reqs) != 1 || reqs[0].route != "/keys/" {
			t.Errorf("key k%d: observed %+v, want route /keys/", i, reqs)
		}
	}
}

func TestMiddlewareBoundsUnmatchedPathsAndMethods(t *testing.T) {
	if reqs := serveObserved(t, "GET /nodes", 0, http.MethodGet, "/nope"); len(reqs) != 1 || reqs[0] != (observedRequest{"GET", unmatchedPath, 404}) {
		t.Errorf("unknown path: observed %+v, want GET unmatched 404", reqs)
	}
	if reqs := serveObserved(t, "GET /nodes", 0, "X1", "/nodes"); len(reqs) != 1 || reqs[0] != (observedRequest{"OTHER", unmatchedPath, 405}) {
		t.Errorf("made-up method: observed %+v, want OTHER unmatched 405", reqs)
	}
}

func TestMetricPath(t *testing.T) {
	cases := map[string]string{
		"":            unmatchedPath,
		"GET /keys/":  "/keys/",
		"/health":     "/health",
		"POST /nodes": "/nodes",
	}
	for pattern, want := range cases {
		if got := metricPath(pattern); got != want {
			t.Errorf("metricPath(%q) = %q, want %q", pattern, got, want)
		}
	}
}

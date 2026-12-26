package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestUpdateRingMetrics(t *testing.T) {
	// Arrange
	resetMetrics()

	// Act
	UpdateRingMetrics(3, 450)

	// Assert
	if got := testutil.ToFloat64(ringNodeCount); got != 3 {
		t.Errorf("expected node count 3, got %f", got)
	}
	if got := testutil.ToFloat64(ringVNodeCount); got != 450 {
		t.Errorf("expected vnode count 450, got %f", got)
	}
}

func TestMiddlewareRecordsRequestCount(t *testing.T) {
	// Arrange
	resetMetrics()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	handler := metricsMiddleware(routed("GET /nodes", next))
	req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
	w := httptest.NewRecorder()

	// Act
	handler.ServeHTTP(w, req)

	// Assert
	count := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("GET", "/nodes", "200"))
	if count != 1 {
		t.Errorf("expected 1 request, got %f", count)
	}
}

func TestMiddlewareRecordsDuration(t *testing.T) {
	// Arrange
	resetMetrics()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	handler := metricsMiddleware(routed("GET /nodes", next))
	req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
	w := httptest.NewRecorder()

	// Act
	handler.ServeHTTP(w, req)

	// Assert
	count := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("GET", "/nodes", "200"))
	if count != 1 {
		t.Errorf("expected duration to be recorded alongside request, got %f", count)
	}
}

func TestMiddlewareRecordsErrorStatus(t *testing.T) {
	// Arrange
	resetMetrics()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	handler := metricsMiddleware(routed("GET /nodes", next))
	req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
	w := httptest.NewRecorder()

	// Act
	handler.ServeHTTP(w, req)

	// Assert
	count := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("GET", "/nodes", "500"))
	if count != 1 {
		t.Errorf("expected 1 error request, got %f", count)
	}
}

func TestMiddlewareDefaultsTo200(t *testing.T) {
	// Arrange
	resetMetrics()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := fmt.Fprintf(w, "ok"); err != nil {
			t.Errorf("failed to write response: %v", err)
		}
	})
	handler := metricsMiddleware(routed("GET /nodes", next))
	req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
	w := httptest.NewRecorder()

	// Act
	handler.ServeHTTP(w, req)

	// Assert
	count := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("GET", "/nodes", "200"))
	if count != 1 {
		t.Errorf("expected default 200 status, got %f", count)
	}
}

// routed serves next under pattern, as BuildMux does, so the middleware sees
// a matched route.
func routed(pattern string, next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(pattern, next)
	return mux
}

func TestMiddlewareLabelsByRouteNotKey(t *testing.T) {
	// Arrange: the bug this guards against. Labeling with the raw URL path
	// made one time series per distinct key.
	resetMetrics()
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})
	handler := metricsMiddleware(routed("GET /keys/", ok))

	// Act
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/keys/k%d", i), nil)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}

	// Assert: one series for the route, carrying all five requests.
	if n := testutil.CollectAndCount(httpRequestsTotal); n != 1 {
		t.Errorf("got %d request series, want 1 for one route", n)
	}
	if got := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("GET", "/keys/", "200")); got != 5 {
		t.Errorf("route series = %v, want 5", got)
	}
}

func TestMiddlewareBoundsUnmatchedPathsAndMethods(t *testing.T) {
	// Arrange: unknown paths and made-up methods must not mint series either.
	resetMetrics()
	handler := metricsMiddleware(routed("GET /nodes", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})))

	// Act
	for i := 0; i < 3; i++ {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, fmt.Sprintf("/nope%d", i), nil))
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(fmt.Sprintf("X%d", i), "/nodes", nil))
	}

	// Assert
	if got := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("GET", unmatchedPath, "404")); got != 3 {
		t.Errorf("unmatched 404 series = %v, want 3", got)
	}
	if got := testutil.ToFloat64(httpRequestsTotal.WithLabelValues("OTHER", unmatchedPath, "405")); got != 3 {
		t.Errorf("unknown-method series = %v, want 3", got)
	}
	if n := testutil.CollectAndCount(httpRequestsTotal); n != 2 {
		t.Errorf("got %d request series, want 2", n)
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

package api

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

type responseRecorder struct {
	http.ResponseWriter
	status int
}

func (r *responseRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

// metricsMiddleware records each request's count and latency. It wraps the
// mux, so by the time next returns the mux has set req.Pattern.
func metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		start := time.Now()

		rec := &responseRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, req)

		duration := time.Since(start).Seconds()
		status := fmt.Sprintf("%d", rec.status)
		method, path := metricMethod(req.Method), metricPath(req.Pattern)

		httpRequestsTotal.WithLabelValues(method, path, status).Inc()
		httpRequestDuration.WithLabelValues(method, path).Observe(duration)
	})
}

// unmatchedPath labels requests that matched no route (404, 405).
const unmatchedPath = "unmatched"

// metricPath turns the matched route pattern ("GET /keys/") into the path
// label ("/keys/"). Labeling with the raw URL path gave every distinct key
// its own time series, so any client could grow the node's memory without
// bound by requesting new keys.
func metricPath(pattern string) string {
	if pattern == "" {
		return unmatchedPath
	}
	if _, path, ok := strings.Cut(pattern, " "); ok {
		return path
	}
	return pattern
}

// metricMethod bounds the method label for the same reason: a client can
// send any token as the method.
func metricMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return m
	default:
		return "OTHER"
	}
}

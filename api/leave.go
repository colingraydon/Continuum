package api

import (
	"context"
	"net/http"
	"sync"
)

// errNodeLeaving refuses a request that a leaving node no longer takes.
const errNodeLeaving = "node is leaving the cluster"

// servedWhileLeaving lists the routes a leaving node keeps serving after
// DrainForLeave: reads that cannot change what it stores, gossip, and the
// paxos phases. Replica reads and local scans (GET with X-Proxied-From) are
// handled in leaveExempt.
//
// The paxos phases stay open so the node keeps its seat among the CAS voters
// until it is dead: removing a voter early would shift the voter set that
// majority intersection depends on.
var servedWhileLeaving = map[string]bool{
	"GET /health":           true,
	"GET /nodes":            true,
	"GET /stats":            true,
	"GET /metrics":          true,
	"POST /replicate":       true,
	"POST /gossip":          true,
	"GET /sync":             true,
	"GET /sync/bucket-keys": true,
	"POST /sync/keys":       true,
	"POST /paxos/prepare":   true,
	"POST /paxos/propose":   true,
	"POST /paxos/commit":    true,
}

// leaveExempt reports whether req is served even after DrainForLeave.
// Everything else (client key requests and scans, replica sub-writes, sync
// pushes, membership changes) is refused with 503, because a write the node
// takes after its key push starts would not be pushed, and its ack would
// count toward a quorum for a copy that is about to disappear.
func leaveExempt(req *http.Request) bool {
	if req.Method == http.MethodGet && req.Header.Get(headerXProxiedFrom) != "" {
		return true
	}
	return servedWhileLeaving[req.Method+" "+req.URL.Path]
}

// leaveGate tracks the requests that DrainForLeave must wait for, and
// refuses new ones once the drain starts.
type leaveGate struct {
	mu       sync.Mutex
	draining bool
	inflight int
	// idle is closed when the last tracked request ends during a drain.
	idle chan struct{}
}

// enter admits one tracked request, or reports false once draining.
func (g *leaveGate) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.draining {
		return false
	}
	g.inflight++
	return true
}

// exit ends one tracked request.
func (g *leaveGate) exit() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inflight--
	if g.inflight == 0 && g.idle != nil {
		close(g.idle)
		g.idle = nil
	}
}

// drain refuses new tracked requests and waits for the ones in flight, or
// until ctx ends.
func (g *leaveGate) drain(ctx context.Context) error {
	g.mu.Lock()
	g.draining = true
	if g.inflight == 0 {
		g.mu.Unlock()
		return nil
	}
	if g.idle == nil {
		g.idle = make(chan struct{})
	}
	idle := g.idle
	g.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// leaveGuard wraps the routes with the leave gate; see DrainForLeave.
func (h *Handler) leaveGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if leaveExempt(req) {
			next.ServeHTTP(w, req)
			return
		}
		if !h.leave.enter() {
			http.Error(w, errNodeLeaving, http.StatusServiceUnavailable)
			return
		}
		defer h.leave.exit()
		next.ServeHTTP(w, req)
	})
}

// DrainForLeave is the step of a graceful leave that comes after the
// leaving notice has spread. From here on the node refuses client requests,
// replica sub-writes, sync pushes and membership changes with 503, and it
// keeps serving replica reads, anti-entropy reads, paxos and status routes
// (see servedWhileLeaving). It returns once every refused kind of request
// already in flight has finished, so every write the node acknowledged is in
// its store before the key push scans it; or when ctx ends.
func (h *Handler) DrainForLeave(ctx context.Context) error {
	return h.leave.drain(ctx)
}

package api

import (
	"net/http"
	"strings"

	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// BuildMux registers all routes for h and wraps them in metrics middleware.
// Use this when you need a reference to the Handler separately from the mux
// (e.g. to call DeliverHints from a gossip callback).
func BuildMux(h *Handler) http.Handler {
	return newMux(h)
}

func newMux(h *Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /nodes", h.AddNode)
	mux.HandleFunc("DELETE /nodes/", h.RemoveNode)
	mux.HandleFunc("GET /nodes", h.GetNodes)
	mux.HandleFunc("GET /keys", h.ScanKeys)
	mux.HandleFunc("GET /keys/", h.GetNode)
	mux.HandleFunc("PUT /keys/", h.PutKey)
	mux.HandleFunc("DELETE /keys/", h.DeleteKey)
	mux.HandleFunc("GET /stats", h.GetStats)
	mux.HandleFunc("POST /replicate", h.GetReplicationNodes)
	mux.HandleFunc("GET /health", h.Health)
	mux.HandleFunc("POST /gossip", h.Gossip)
	mux.HandleFunc("POST /paxos/prepare", h.PaxosPrepare)
	mux.HandleFunc("POST /paxos/propose", h.PaxosPropose)
	mux.HandleFunc("POST /paxos/commit", h.PaxosCommit)
	mux.HandleFunc("GET /sync", h.GetSyncState)
	mux.HandleFunc("GET /sync/bucket-keys", h.GetSyncBucketKeys)
	mux.HandleFunc("POST /sync/keys", h.GetSyncKeys)
	mux.HandleFunc("POST /sync/push", h.PushSyncEntries)
	mux.Handle("GET /metrics", promhttp.Handler())
	return metricsMiddleware(apitoken.Require(h.apiTokens, h.requirePeer(mux)))
}

// isPeerRequest reports whether req is node-to-node traffic: a replica
// sub-request (X-Proxied-From), a membership change, gossip, a paxos phase,
// or anti-entropy sync. Clients use none of these, and every one of them
// lets the caller change what the cluster stores or who is in it.
func isPeerRequest(req *http.Request) bool {
	if req.Header.Get(headerXProxiedFrom) != "" {
		return true
	}
	p := req.URL.Path
	switch {
	case p == "/nodes":
		return req.Method == http.MethodPost
	case strings.HasPrefix(p, "/nodes/"):
		return req.Method == http.MethodDelete
	case p == "/gossip", p == "/sync":
		return true
	default:
		return strings.HasPrefix(p, "/paxos/") || strings.HasPrefix(p, "/sync/")
	}
}

// requirePeer refuses node-to-node routes to callers without a verified
// certificate, when the node is configured to require one. Membership is
// "holds a certificate from the cluster CA": which node a certificate names
// is not checked.
func (h *Handler) requirePeer(next http.Handler) http.Handler {
	if !h.requirePeerCert {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if isPeerRequest(req) && (req.TLS == nil || len(req.TLS.VerifiedChains) == 0) {
			http.Error(w, "peer certificate required", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, req)
	})
}

func NewServer(r *ring.Ring, ml *gossip.MemberList, s *store.Store, cfg HandlerConfig, hs *hintstore.HintStore) http.Handler {
	return newMux(NewHandler(r, ml, s, cfg, hs))
}

// Package apitoken implements the cluster's optional shared bearer token for
// the HTTP API (API_TOKEN). When it is set, every request except the health
// and metrics probes must carry "Authorization: Bearer <token>", and nodes
// attach the token to their own node-to-node requests, so replica and sync
// traffic passes the same check as a client.
//
// It is one secret for the whole cluster, not per-client identity, and it
// travels in a header: without TLS anyone on the path can read it.
package apitoken

import (
	"crypto/subtle"
	"fmt"
	"net/http"
	"strings"
)

// MinBytes is the shortest token accepted: 256 bits, like GOSSIP_KEY.
const MinBytes = 32

// Tokens are the accepted tokens. The first is the one this node sends; the
// rest are accepted too, so a cluster can rotate without downtime.
type Tokens []string

// Parse reads API_TOKEN: one or more comma-separated tokens. Empty means auth
// is off and returns nil.
func Parse(s string) (Tokens, error) {
	if s == "" {
		return nil, nil
	}
	var out Tokens
	for i, tok := range strings.Split(s, ",") {
		if len(tok) < MinBytes {
			return nil, fmt.Errorf("API token %d is %d bytes, want at least %d", i+1, len(tok), MinBytes)
		}
		out = append(out, tok)
	}
	return out, nil
}

// Valid reports whether an Authorization header value carries one of t. The
// scheme is matched case-insensitively (RFC 9110); each comparison takes
// constant time, so a mismatch reveals nothing about how much of a token was
// right.
func (t Tokens) Valid(header string) bool {
	scheme, cred, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	match := 0
	for _, tok := range t {
		match |= subtle.ConstantTimeCompare([]byte(cred), []byte(tok))
	}
	return match == 1
}

// exempt reports whether req is a probe that stays open with auth on: GET
// /health for liveness checks and GET /metrics for the scraper.
func exempt(req *http.Request) bool {
	return req.Method == http.MethodGet && (req.URL.Path == "/health" || req.URL.Path == "/metrics")
}

// Require wraps next so that, when t is non-empty, a request without a valid
// token gets 401. Empty t returns next unchanged.
func Require(t Tokens, next http.Handler) http.Handler {
	if len(t) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !exempt(req) && !t.Valid(req.Header.Get("Authorization")) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="continuum"`)
			http.Error(w, "missing or invalid API token", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, req)
	})
}

// Transport wraps base so that every request it sends carries the first of
// t, unless the request already has an Authorization header. A nil base means
// http.DefaultTransport. Empty t returns base unchanged.
func Transport(t Tokens, base http.RoundTripper) http.RoundTripper {
	if len(t) == 0 {
		return base
	}
	if base == nil {
		base = http.DefaultTransport
	}
	return &transport{header: "Bearer " + t[0], base: base}
}

type transport struct {
	header string
	base   http.RoundTripper
}

func (tr *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("Authorization") != "" {
		return tr.base.RoundTrip(req)
	}
	// A RoundTripper must not modify the caller's request.
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", tr.header)
	return tr.base.RoundTrip(r)
}

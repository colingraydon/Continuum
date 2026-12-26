package api

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/colingraydon/continuum/internal/ring"
)

// parseSessionClock decodes the client's session vector clock from the
// X-Session-Clock request header. An absent header means no session guarantee
// was requested and returns a nil map.
func parseSessionClock(req *http.Request) (map[string]uint64, error) {
	raw := req.Header.Get(headerXSessionClock)
	if raw == "" {
		return nil, nil
	}
	var clocks map[string]uint64
	if err := json.Unmarshal([]byte(raw), &clocks); err != nil {
		return nil, fmt.Errorf("invalid %s header (want a JSON clocks object): %v", headerXSessionClock, err)
	}
	return clocks, nil
}

// setSessionClockHeader attaches a clock to the response so the client can
// carry it into later session reads and CAS writes for the same key.
func setSessionClockHeader(w http.ResponseWriter, clocks map[string]uint64) {
	// Marshal cannot fail on a map[string]uint64.
	b, _ := json.Marshal(clocks)
	w.Header().Set(headerXSessionClock, string(b))
}

// survivorsMaxClock folds all surviving sibling clocks into their
// componentwise maximum: the most advanced state this read observed.
func survivorsMaxClock(survivors []SiblingResponse) map[string]uint64 {
	m := make(map[string]uint64)
	for _, s := range survivors {
		for node, c := range s.Clocks {
			if m[node] < c {
				m[node] = c
			}
		}
	}
	return m
}

// clockCovered reports whether observed dominates-or-equals session
// componentwise, i.e. the read result reflects every write the session has
// seen.
func clockCovered(session, observed map[string]uint64) bool {
	for node, c := range session {
		if observed[node] < c {
			return false
		}
	}
	return true
}

func cloneClocks(clocks map[string]uint64) map[string]uint64 {
	c := make(map[string]uint64, len(clocks))
	for k, v := range clocks {
		c[k] = v
	}
	return c
}

// enforceSessionClock applies the session guarantee to a completed quorum
// read. If the merged survivors do not cover the client's session clock, the
// quorum read hit only replicas that have not yet seen the session's writes
// (the sloppy-quorum visibility window): escalate once to every read node and
// re-merge. satisfied=false means even the full replica set cannot produce a
// covering result and the read must fail rather than silently violating
// read-your-writes. An empty session clock is always satisfied.
func (h *Handler) enforceSessionClock(session map[string]uint64, readNodes []*ring.Node, key string, responses []NodeResponse, survivors []SiblingResponse) ([]NodeResponse, []SiblingResponse, bool) {
	if len(session) == 0 || clockCovered(session, survivorsMaxClock(survivors)) {
		return responses, survivors, true
	}
	if len(responses) < len(readNodes) {
		if all := h.readAllFanOut(readNodes, key); len(all) > 0 {
			responses = all
			survivors = mergeResponses(responses)
		}
	}
	return responses, survivors, clockCovered(session, survivorsMaxClock(survivors))
}

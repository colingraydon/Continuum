package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/gossip"
)

func TestParseConfig_LeaveNoticeWait(t *testing.T) {
	cfg, err := parseConfig()
	if err != nil || cfg.leaveNoticeWait != defaultLeaveNoticeWait {
		t.Fatalf("default leaveNoticeWait = %v, %v; want %v", cfg.leaveNoticeWait, err, defaultLeaveNoticeWait)
	}
	t.Setenv("LEAVE_NOTICE_WAIT_MS", "250")
	if cfg, err = parseConfig(); err != nil || cfg.leaveNoticeWait != 250*time.Millisecond {
		t.Fatalf("LEAVE_NOTICE_WAIT_MS=250: %v, %v; want 250ms", cfg.leaveNoticeWait, err)
	}
	t.Setenv("LEAVE_NOTICE_WAIT_MS", "0")
	if _, err = parseConfig(); err == nil || !strings.Contains(err.Error(), "LEAVE_NOTICE_WAIT_MS") {
		t.Fatalf("LEAVE_NOTICE_WAIT_MS=0: err = %v, want an error naming it", err)
	}
}

// The ring's health filter takes only alive members: a leaving one is
// skipped for writes like a suspect or dead one.
func TestAliveFilterSkipsLeaving(t *testing.T) {
	ml := gossip.NewMemberList("self", "127.0.0.1:1", nil)
	ml.Merge([]*gossip.Member{
		{ID: "alive", Status: gossip.MemberAlive},
		{ID: "leaving", Status: gossip.MemberLeaving},
		{ID: "suspect", Status: gossip.MemberSuspect},
	})
	healthy := aliveFilter(ml)
	for id, want := range map[string]bool{"self": true, "alive": true, "leaving": false, "suspect": false, "missing": false} {
		if got := healthy(id); got != want {
			t.Errorf("aliveFilter(%s) = %v, want %v", id, got, want)
		}
	}
}

// statusOf sends one request to the node at addr and returns its status
// code, or 0 when the connection fails.
func statusOf(method, url, body string) int {
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		return 0
	}
	if method == http.MethodPut {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// waitFor polls cond every 5ms for up to timeout.
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Shutdown announces leaving before it stops taking requests, refuses writes
// while it pushes and while its dead notice spreads, and only then closes
// the listener (#191).
func TestShutdown_LeavesBeforeDraining(t *testing.T) {
	n := newTestNode(t, t.TempDir(), func(c *config) { c.leaveNoticeWait = 300 * time.Millisecond })
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(peer.Close)
	n.members.Add("n2", strings.TrimPrefix(peer.URL, "http://"))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	n.server = newHTTPServer(ln.Addr().String(), api.BuildMux(n.handler), nil)
	go func() { _ = n.server.Serve(ln) }()

	done := make(chan struct{})
	go func() { n.shutdown(); close(done) }()

	selfStatus := func() gossip.MemberStatus { m, _ := n.members.Get("n1"); return m.Status }
	waitFor(t, "the leaving notice", time.Second, func() bool { return selfStatus() == gossip.MemberLeaving })
	if code := statusOf(http.MethodPut, base+"/keys/k", `{"value":"v"}`); code != http.StatusNoContent {
		t.Errorf("client PUT while the leaving notice spreads = %d, want 204", code)
	}

	waitFor(t, "the dead notice", 2*time.Second, func() bool { return selfStatus() == gossip.MemberDead })
	if code := statusOf(http.MethodPut, base+"/keys/k", `{"value":"v"}`); code != http.StatusServiceUnavailable {
		t.Errorf("client PUT after the drain = %d, want 503", code)
	}
	if code := statusOf(http.MethodGet, base+"/health", ""); code != http.StatusOK {
		t.Errorf("GET /health while the dead notice spreads = %d, want 200", code)
	}

	<-done
	if code := statusOf(http.MethodGet, base+"/health", ""); code != 0 {
		t.Errorf("GET /health after shutdown = %d, want a refused connection", code)
	}
}

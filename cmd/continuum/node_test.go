package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
)

// newTestNode wires a single persistent node the way main does, except that
// gossip binds an ephemeral port and the HTTP server is left to the caller.
// opts adjust the config before anything is built.
func newTestNode(t *testing.T, dataDir string, opts ...func(*config)) *node {
	t.Helper()
	cfg := config{
		replicas:             8,
		replicationFactor:    1,
		writeQuorum:          1,
		readQuorum:           1,
		selfID:               "n1",
		selfAddress:          "127.0.0.1:1",
		gossipPort:           "0",
		replicaTimeout:       100 * time.Millisecond,
		syncInterval:         time.Hour,
		crossDCSyncEvery:     4,
		selfWeight:           1,
		dataDir:              dataDir,
		memtableMaxBytes:     1 << 20,
		maxBodyBytes:         api.DefaultMaxBodyBytes,
		maxInternalBodyBytes: api.DefaultMaxInternalBodyBytes,
		gcTTL:                antientropy.GCTTL,
		hintTTL:              defaultHintTTL,
		hintCapPerNode:       defaultHintCapPerNode,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	n := &node{cfg: cfg, merklePath: merkleSnapshotPath(dataDir), metrics: mustNewMetrics()}
	n.store, n.persist = mustRecoverStore(cfg, n.metrics)
	r := newRing(cfg)
	r.AddZonedNodeDC(cfg.selfID, cfg.selfAddress, "", "", 1)
	n.hints = openHintStore(dataDir, cfg.hintCapPerNode, cfg.hintTTL)
	var hptr atomic.Pointer[api.Handler]
	n.seats = newRing(cfg)
	n.seats.AddZonedNodeDC(cfg.selfID, cfg.selfAddress, "", "", 1)
	n.members = newMemberList(cfg, r, n.seats, &hptr, n.metrics)
	n.gossiper = gossip.NewGossiper(cfg.selfID, cfg.gossipPort, n.members, openGossipTransport(cfg, n.metrics))
	n.antiEntropy = startAntiEntropy(ctx, cfg, r, n.store, nil, n.merklePath, n.metrics)
	n.startHandler(r, nil)
	return n
}

// A request still in flight when shutdown starts may store a hint (a replica
// timed out). That hint must be persisted, so the hint store has to stay
// open until the HTTP drain finishes.
func TestShutdown_PersistsHintsStoredDuringDrain(t *testing.T) {
	dir := t.TempDir()
	n := newTestNode(t, dir)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	started := make(chan struct{})
	n.server = newHTTPServer(addr, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		// Hold the request until shutdown stops taking new connections, so
		// the hint lands while the server is draining.
		waitUntilRefused(addr, 5*time.Second)
		n.hints.Store("n2", hintstore.Hint{Key: "k", Value: "v", Clocks: map[string]uint64{"n1": 1}, At: time.Now()})
		w.WriteHeader(http.StatusNoContent)
	}), nil)
	go func() { _ = n.server.Serve(ln) }()

	reqDone := make(chan error, 1)
	go func() {
		resp, err := http.Get("http://" + addr + "/")
		if err == nil {
			_ = resp.Body.Close()
		}
		reqDone <- err
	}()
	<-started

	n.shutdown()
	if err := <-reqDone; err != nil {
		t.Fatalf("in-flight request: %v", err)
	}

	reopened := openHintStore(dir, defaultHintCapPerNode, defaultHintTTL)
	t.Cleanup(func() { _ = reopened.Close() })
	if got := reopened.Pending()["n2"]; got != 1 {
		t.Fatalf("hints for n2 after restart = %d, want 1: a hint stored during the drain was lost", got)
	}
}

// waitUntilRefused polls addr until a dial fails or timeout passes.
func waitUntilRefused(addr string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err != nil {
			return
		}
		_ = c.Close()
		time.Sleep(10 * time.Millisecond)
	}
}

// A write acknowledged at W=1 leaves a goroutine waiting on the slower
// replicas, and it stores a hint for each one that fails. The HTTP drain does
// not wait for that goroutine, so shutdown must, or the hint lands after the
// hint store is closed and a restart loses it.
func TestShutdown_PersistsHintsFromWritesAckedBeforeDrain(t *testing.T) {
	dir := t.TempDir()
	n := newTestNode(t, dir, func(c *config) { c.replicationFactor = 2 })

	// n2 accepts the handoff push at once but stalls replica writes past the
	// replica timeout, so the write's hint is stored late.
	release := make(chan struct{})
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if strings.HasPrefix(req.URL.Path, "/keys/") {
			select {
			case <-release:
			case <-time.After(5 * time.Second):
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(peer.Close)
	t.Cleanup(func() { close(release) })
	n.members.Add("n2", strings.TrimPrefix(peer.URL, "http://"))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	n.server = newHTTPServer(addr, api.BuildMux(n.handler), nil)
	go func() { _ = n.server.Serve(ln) }()

	req, err := http.NewRequest(http.MethodPut, "http://"+addr+"/keys/k", strings.NewReader(`{"value":"v"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT status %d, want 204", resp.StatusCode)
	}

	n.shutdown()

	reopened := openHintStore(dir, defaultHintCapPerNode, defaultHintTTL)
	t.Cleanup(func() { _ = reopened.Close() })
	if got := reopened.Pending()["n2"]; got != 1 {
		t.Fatalf("hints for n2 after restart = %d, want 1: the hint for the timed-out replica was lost", got)
	}
}

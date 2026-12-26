package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/store"
	"github.com/colingraydon/continuum/internal/tlsconf"
	"github.com/colingraydon/continuum/tests/harness"
)

func TestApplySelfMetadata_StampsLabels(t *testing.T) {
	ml := gossip.NewMemberList("n1", "10.0.0.1:8080", nil)

	applySelfMetadata(ml, config{
		selfWeight:      2.0,
		selfZone:        "rack1",
		selfDC:          "us-east",
		gossipAdvertise: "10.0.0.1:9000",
	})

	self, ok := ml.Get("n1")
	if !ok {
		t.Fatal("self member missing")
	}
	if self.DC != "us-east" {
		t.Errorf("dc = %q, want us-east", self.DC)
	}
	if self.Zone != "rack1" {
		t.Errorf("zone = %q, want rack1", self.Zone)
	}
	if self.Weight != 2.0 {
		t.Errorf("weight = %v, want 2.0", self.Weight)
	}
	if self.GossipAddr != "10.0.0.1:9000" {
		t.Errorf("gossipAddr = %q, want 10.0.0.1:9000", self.GossipAddr)
	}
}

func TestApplySelfMetadata_SkipsEmptyLabels(t *testing.T) {
	// An unlabeled node must not carry a stray zone/DC after configuration.
	ml := gossip.NewMemberList("n1", "10.0.0.1:8080", nil)

	applySelfMetadata(ml, config{selfWeight: 1.0, gossipAdvertise: "10.0.0.1:9000"})

	self, _ := ml.Get("n1")
	if self.DC != "" {
		t.Errorf("expected empty dc, got %q", self.DC)
	}
	if self.Zone != "" {
		t.Errorf("expected empty zone, got %q", self.Zone)
	}
}

// Every timeout must be set: a zero one means a slow client can hold a
// connection open forever at that stage of the request.
func TestNewHTTPServerSetsTimeouts(t *testing.T) {
	srv := newHTTPServer(":0", http.NotFoundHandler(), nil)
	for name, d := range map[string]time.Duration{
		"ReadHeaderTimeout": srv.ReadHeaderTimeout,
		"ReadTimeout":       srv.ReadTimeout,
		"WriteTimeout":      srv.WriteTimeout,
		"IdleTimeout":       srv.IdleTimeout,
	} {
		if d <= 0 {
			t.Errorf("%s is unset", name)
		}
	}
}

func TestLoadNodeTLS(t *testing.T) {
	server, client, err := loadNodeTLS(tlsconf.Files{})
	if err != nil || server != nil || client != nil {
		t.Fatalf("plaintext: %v %v %v, want all nil", server, client, err)
	}

	pki := harness.NewPKI(t)
	cert, key := pki.Issue(t, "node1", "127.0.0.1")
	server, client, err = loadNodeTLS(tlsconf.Files{Cert: cert, Key: key, CA: pki.CAFile})
	if err != nil || server == nil || client == nil || client.RootCAs == nil {
		t.Fatalf("TLS: server=%v client=%v err=%v", server, client, err)
	}

	if _, _, err := loadNodeTLS(tlsconf.Files{Cert: cert, Key: pki.CAFile}); err == nil {
		t.Error("mismatched key accepted")
	}
	if _, _, err := loadNodeTLS(tlsconf.Files{Cert: cert, Key: key, CA: cert + ".absent"}); err == nil {
		t.Error("missing CA file accepted")
	}
}

// A server built with a TLS config carries it, so serve listens with TLS.
func TestNewHTTPServerCarriesTLS(t *testing.T) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	if srv := newHTTPServer(":0", http.NotFoundHandler(), cfg); srv.TLSConfig != cfg {
		t.Fatal("TLS config not set on the server")
	}
}

func TestCompactFully_UsesConfiguredGCWindow(t *testing.T) {
	// A flushed tombstone two hours old: the default 24h window keeps it
	// through compaction, a 1h window drops it.
	if !tombstoneSurvivesCompaction(t, antientropy.GCTTL) {
		t.Error("default window: tombstone dropped, want kept")
	}
	if tombstoneSurvivesCompaction(t, time.Hour) {
		t.Error("1h window: tombstone kept, want dropped")
	}
}

// tombstoneSurvivesCompaction writes a two-hour-old tombstone into a
// persistent store, flushes enough tables for a compaction run, compacts
// under window, and reports whether the tombstone is still there.
func tombstoneSurvivesCompaction(t *testing.T, window time.Duration) bool {
	t.Helper()
	s, p, err := recoverStore(t.TempDir(), "n1", window, 1<<20, 0)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	t.Cleanup(func() { _ = p.finalize() })
	if err := s.Delete("k", store.VectorClockVersion{Clocks: map[string]uint64{"n1": 1}}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	s.SetTombstoneAge("k", time.Now().Add(-2*time.Hour))
	for i := 0; i < 4; i++ {
		if err := s.Put(fmt.Sprintf("pad%d", i), "v", store.VectorClockVersion{Clocks: map[string]uint64{"n1": uint64(i + 2)}}); err != nil {
			t.Fatalf("put: %v", err)
		}
		if err := s.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}

	compactFully(context.Background(), s, window)

	_, kept, err := s.Get("k")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	return kept
}

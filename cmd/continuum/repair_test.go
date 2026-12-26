package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
)

// TestAwaitPeers_ResendsUntilAnswered covers #162: a lost or late bootstrap
// datagram must be resent until a peer is learned, instead of the joiner
// pulling from a ring that holds only itself.
func TestAwaitPeers_ResendsUntilAnswered(t *testing.T) {
	ml := gossip.NewMemberList("self", "self:80", nil)
	sends := 0
	resend := func() {
		sends++
		if sends == 3 {
			ml.Add("seed", "seed:80")
		}
	}
	if !awaitPeers(context.Background(), ml, 5*time.Second, 10*time.Millisecond, resend) {
		t.Fatal("awaitPeers must report the peer learned after the third resend")
	}
	if sends != 3 {
		t.Fatalf("resends = %d, want 3", sends)
	}
}

func TestAwaitPeers_GivesUpAfterGrace(t *testing.T) {
	ml := gossip.NewMemberList("self", "self:80", nil)
	sends := 0
	start := time.Now()
	if awaitPeers(context.Background(), ml, 600*time.Millisecond, 250*time.Millisecond, func() { sends++ }) {
		t.Fatal("awaitPeers must report no peers when none arrive")
	}
	if sends == 0 || time.Since(start) > 2*time.Second {
		t.Fatalf("sends=%d elapsed=%v: want resends within a bounded wait", sends, time.Since(start))
	}
}

// TestRepair_BootstrappingFlag checks when repair clears the bootstrapping
// flag: after a successful pull, or when no peer ever arrives; never when
// the pull gives up, since peers would then evict ranges never received.
func TestRepair_BootstrappingFlag(t *testing.T) {
	cases := []struct {
		name      string
		peer      bool
		pullErr   error
		wantPull  bool
		wantStill bool
	}{
		{"pulled", true, nil, true, false},
		{"pull gave up", true, errors.New("ranges not pulled"), true, true},
		{"standalone", false, nil, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ml := gossip.NewMemberList("self", "self:80", nil)
			ml.SetBootstrapping("self", true)
			if tc.peer {
				ml.Add("peer", "peer:80")
			}
			n := &node{cfg: config{selfID: "self"}, members: ml}
			pulled := false
			n.repair(context.Background(), 50*time.Millisecond, "test", func(context.Context) error {
				pulled = true
				return tc.pullErr
			})
			self, _ := ml.Get("self")
			if pulled != tc.wantPull || self.Bootstrapping != tc.wantStill {
				t.Fatalf("pulled=%v bootstrapping=%v, want %v/%v", pulled, self.Bootstrapping, tc.wantPull, tc.wantStill)
			}
		})
	}
}

//go:build fault

package fault

import (
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"
)

// strictLoad runs single-writer clients that PUT each key at
// consistency=all through one survivor, then GET it back at consistency=all
// through another, and count every request that does not succeed. A read
// counts as failed unless it returns the value just written, as one value:
// during a graceful leave a strict read must not go stale either.
type strictLoad struct {
	c       *cluster
	writers []*node // coordinator for PUTs, by worker
	readers []*node // coordinator for GETs, by worker
	keys    int
	// values makes a read fail unless it returns the value just written.
	values bool

	stop chan struct{}
	wg   sync.WaitGroup

	mu       sync.Mutex
	ok       int
	failures []string
}

func newStrictLoad(c *cluster, survivors []*node, workers, keys int, values bool) *strictLoad {
	l := &strictLoad{c: c, keys: keys, values: values, stop: make(chan struct{})}
	for i := 0; i < workers; i++ {
		l.writers = append(l.writers, survivors[i%len(survivors)])
		l.readers = append(l.readers, survivors[(i+1)%len(survivors)])
	}
	return l
}

func (l *strictLoad) run() {
	for w := range l.writers {
		l.wg.Add(1)
		go l.worker(w)
	}
}

func (l *strictLoad) worker(w int) {
	defer l.wg.Done()
	for seq := uint64(1); ; seq++ {
		select {
		case <-l.stop:
			return
		default:
		}
		key := fmt.Sprintf("strict-w%02d-k%03d", w, seq%uint64(l.keys))
		l.record(l.step(w, key, valueFor(key, seq)))
		time.Sleep(5 * time.Millisecond)
	}
}

// step writes value then reads it back, and returns what went wrong, or "".
func (l *strictLoad) step(w int, key, value string) string {
	if code, err := l.c.putConsistency(l.writers[w], key, value, "all"); err != nil || code != http.StatusNoContent {
		return fmt.Sprintf("PUT %s via %s: code=%d err=%v", key, l.writers[w].id, code, err)
	}
	nr, code, err := l.c.getConsistency(l.readers[w], key, "all")
	switch {
	case err != nil || code != http.StatusOK:
		return fmt.Sprintf("GET %s via %s: code=%d err=%v", key, l.readers[w].id, code, err)
	case l.values && (len(nr.Siblings) > 0 || nr.Value != value):
		return fmt.Sprintf("GET %s via %s: value=%q siblings=%d, want %q", key, l.readers[w].id, nr.Value, len(nr.Siblings), value)
	}
	return ""
}

func (l *strictLoad) record(failure string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if failure == "" {
		l.ok++
		return
	}
	l.failures = append(l.failures, time.Now().Format("15:04:05.000")+" "+failure)
}

// halt stops the clients and returns the successful step count and failures.
func (l *strictLoad) halt() (int, []string) {
	close(l.stop)
	l.wg.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ok, l.failures
}

// getConsistency reads key through n as coordinator at ?consistency=level.
func (c *cluster) getConsistency(n *node, key, level string) (nodeResponse, int, error) {
	return c.getURL(n.baseURL() + "/keys/" + key + "?consistency=" + url.QueryEscape(level))
}

// waitLeft polls until observer no longer counts id as a member: dead, or off
// its ring (a dead member leaves GET /nodes).
func (c *cluster) waitLeft(t *testing.T, observer *node, id string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		switch c.memberStatus(observer, id) {
		case "", "dead":
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never left on %s", id, observer.id)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Scenario: a graceful leave under strict consistency (#191). Clients run
// consistency=all writes and reads through the survivors while one node
// shuts down with SIGTERM. The leaving node announces itself first, so
// coordinators route writes around it while it still answers replica reads
// and pushes its keys; no request may fail. Before the leaving state, the
// node refused connections for the whole key push while peers still
// counted it alive, and every strict request that needed it failed.
func TestFault_GracefulLeaveStrictConsistency(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nodes int
		rf    int
		// values checks each read returns the value just written. Off at
		// RF=1: a coordinator outside a key's replica set counts its own
		// local copy as an ack, so at RF=1 a PUT can return before the one
		// replica has the value, and the read-back races it with or without
		// a leave.
		values bool
	}{
		{"rf3-of-3", 3, 3, true},  // no substitute: "all" shrinks to the two survivors
		{"rf3-of-4", 4, 3, true},  // writes move to the next node on the ring
		{"rf1-of-3", 3, 1, false}, // the leaving node's keys have no other copy until the push
	} {
		t.Run(tc.name, func(t *testing.T) {
			runGracefulLeave(t, clusterConfig{nodes: tc.nodes, replicationFactor: tc.rf, syncIntervalMS: 600_000}, tc.values)
		})
	}
}

func runGracefulLeave(t *testing.T, cfg clusterConfig, values bool) {
	c := newCluster(t, cfg)
	leaving := c.nodes[len(c.nodes)-1]
	survivors := c.nodes[:len(c.nodes)-1]

	// Give the leaving node a store worth pushing, so the push takes long
	// enough for strict requests to land in it.
	for i := 0; i < 2000; i++ {
		c.putReplica(leaving, fmt.Sprintf("bulk-%05d", i), "bulk", map[string]uint64{"seeder": uint64(i + 1)})
	}

	load := newStrictLoad(c, survivors, 6, 40, values)
	load.run()
	time.Sleep(time.Second)

	t.Logf("gracefully shutting down %s under consistency=all load", leaving.id)
	c.shutdown(leaving)
	for _, s := range survivors {
		c.waitLeft(t, s, leaving.id, 15*time.Second)
	}
	time.Sleep(time.Second)

	ok, failures := load.halt()
	t.Logf("%d strict write+read steps succeeded, %d failed", ok, len(failures))
	if ok == 0 {
		t.Fatal("no strict step succeeded; the workload did not run")
	}
	for i, f := range failures {
		if i == 10 {
			t.Errorf("... and %d more", len(failures)-10)
			break
		}
		t.Error(f)
	}
}

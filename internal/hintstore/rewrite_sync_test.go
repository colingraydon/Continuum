package hintstore

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// captureLogs routes slog to a buffer for the test and returns a reader.
func captureLogs(t *testing.T) func() string {
	t.Helper()
	var mu sync.Mutex
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&lockedWriter{mu: &mu, w: &buf}, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return buf.String()
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// rewriteBeforeSync wraps the log writer and rewrites the log (as compaction
// does) just before the first SyncUpTo reaches the real writer: the
// interleaving where a Store appended, released hs.mu, and compaction closed
// the writer before the Store's group-commit sync ran.
type rewriteBeforeSync struct {
	logWriter
	once sync.Once
	hs   *HintStore
}

func (r *rewriteBeforeSync) SyncUpTo(seq uint64) error {
	r.once.Do(func() {
		r.hs.mu.Lock()
		defer r.hs.mu.Unlock()
		if err := r.hs.log.rewrite(r.hs.hints); err != nil {
			panic(err)
		}
	})
	return r.logWriter.SyncUpTo(seq)
}

// TestStoreSyncAfterRewriteIsQuiet is #210: the rewrite's Close already
// fsynced the Store's record, so the late sync must succeed and log nothing.
func TestStoreSyncAfterRewriteIsQuiet(t *testing.T) {
	hs, err := NewPersistent(t.TempDir(), 100, time.Hour)
	if err != nil {
		t.Fatalf("NewPersistent: %v", err)
	}
	t.Cleanup(func() { _ = hs.Close() })
	hs.log.w = &rewriteBeforeSync{logWriter: hs.log.w, hs: hs}
	logs := captureLogs(t)

	hs.Store("nodeA", makeHint("k"))
	if out := logs(); strings.Contains(out, "sync failed") {
		t.Fatalf("false sync failure logged after a log rewrite:\n%s", out)
	}
	if got := hs.Pending()["nodeA"]; got != 1 {
		t.Fatalf("pending hints = %d, want 1", got)
	}
}

// TestConcurrentStoreAndCompaction runs writers against repeated log
// rewrites. Under -race it checks the writer is read under hs.mu; in any mode
// it checks no sync is reported failed.
func TestConcurrentStoreAndCompaction(t *testing.T) {
	hs, err := NewPersistent(t.TempDir(), 1000, time.Hour)
	if err != nil {
		t.Fatalf("NewPersistent: %v", err)
	}
	t.Cleanup(func() { _ = hs.Close() })
	logs := captureLogs(t)

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				hs.Store(fmt.Sprintf("node%d", w), makeHint(fmt.Sprintf("k%d", i)))
			}
		}(w)
	}
	for i := 0; i < 20; i++ {
		hs.mu.Lock()
		if err := hs.log.rewrite(hs.hints); err != nil {
			hs.mu.Unlock()
			t.Fatalf("rewrite: %v", err)
		}
		hs.mu.Unlock()
	}
	wg.Wait()
	if out := logs(); strings.Contains(out, "sync failed") {
		t.Fatalf("false sync failure logged:\n%s", out)
	}
}

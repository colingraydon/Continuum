package paxos

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/colingraydon/continuum/internal/wal"
)

func b(n uint64, node string) Ballot { return Ballot{Counter: n, Node: node} }

func TestBallotOrdering(t *testing.T) {
	cases := []struct {
		a, b Ballot
		less bool
	}{
		{b(1, "n1"), b(2, "n1"), true},
		{b(2, "n1"), b(1, "n1"), false},
		{b(1, "n1"), b(1, "n2"), true},
		{b(1, "n1"), b(1, "n1"), false},
	}
	for _, c := range cases {
		if got := c.a.Less(c.b); got != c.less {
			t.Errorf("%v.Less(%v) = %v, want %v", c.a, c.b, got, c.less)
		}
	}
}

func TestBallotStringAndZero(t *testing.T) {
	if got := b(7, "n1").String(); got != "7@n1" {
		t.Errorf("String() = %q, want 7@n1", got)
	}
	if !(Ballot{}).IsZero() || b(1, "n1").IsZero() {
		t.Error("IsZero must hold only for the zero ballot")
	}
}

func TestPrepareAcceptCommitRound(t *testing.T) {
	a := NewAcceptor()

	p, err := a.Prepare("k", b(10, "n1"))
	if err != nil || !p.OK || p.Accepted != nil {
		t.Fatalf("fresh prepare: %+v err=%v", p, err)
	}

	m := Mutation{Key: "k", Value: "v1", Clocks: map[string]uint64{"n1": 1}, Ballot: b(10, "n1")}
	if p, err = a.Accept(m); err != nil || !p.OK {
		t.Fatalf("accept: %+v err=%v", p, err)
	}

	// A later prepare must learn the accepted-uncommitted mutation.
	p, err = a.Prepare("k", b(11, "n2"))
	if err != nil || !p.OK || p.Accepted == nil || p.Accepted.Value != "v1" {
		t.Fatalf("prepare after accept: %+v err=%v", p, err)
	}

	if err := a.Commit("k", b(10, "n1")); err != nil {
		t.Fatalf("commit: %v", err)
	}
	p, err = a.Prepare("k", b(12, "n1"))
	if err != nil || !p.OK || p.Accepted != nil {
		t.Fatalf("prepare after commit must be clean: %+v err=%v", p, err)
	}
}

func TestPrepareRejectsLowerBallot(t *testing.T) {
	a := NewAcceptor()
	if _, err := a.Prepare("k", b(10, "n2")); err != nil {
		t.Fatal(err)
	}
	p, err := a.Prepare("k", b(9, "n1"))
	if err != nil || p.OK {
		t.Fatalf("lower prepare must be rejected: %+v err=%v", p, err)
	}
	if p.Promised != b(10, "n2") {
		t.Fatalf("rejection must report the winning ballot, got %v", p.Promised)
	}
}

func TestAcceptRejectsSupersededBallot(t *testing.T) {
	a := NewAcceptor()
	if _, err := a.Prepare("k", b(10, "n1")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Prepare("k", b(20, "n2")); err != nil {
		t.Fatal(err)
	}
	p, err := a.Accept(Mutation{Key: "k", Value: "v", Ballot: b(10, "n1")})
	if err != nil || p.OK {
		t.Fatalf("accept below promise must be rejected: %+v err=%v", p, err)
	}
}

func TestCommitRecordsBallotAndDropsOlderDebris(t *testing.T) {
	a := NewAcceptor()
	if _, err := a.Prepare("k", b(5, "n1")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Accept(Mutation{Key: "k", Value: "old", Ballot: b(5, "n1")}); err != nil {
		t.Fatal(err)
	}
	// A commit for a later round clears sub-committed debris and records the
	// committed ballot for coordinators to filter against.
	if err := a.Commit("k", b(9, "n2")); err != nil {
		t.Fatal(err)
	}
	p, err := a.Prepare("k", b(12, "n1"))
	if err != nil || !p.OK {
		t.Fatalf("prepare: %+v err=%v", p, err)
	}
	if p.Accepted != nil {
		t.Errorf("debris at ballot 5 must be cleared by a commit at 9, got %+v", p.Accepted)
	}
	if p.Committed != b(9, "n2") {
		t.Errorf("promise must report committed ballot 9, got %v", p.Committed)
	}
}

func TestCommittedBallotSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	a, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Commit("k", b(9, "n2")); err != nil {
		t.Fatal(err)
	}
	a2, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a2.Close()
	p, err := a2.Prepare("k", b(12, "n1"))
	if err != nil || p.Committed != b(9, "n2") {
		t.Fatalf("committed ballot lost across restart: %+v err=%v", p, err)
	}
}

func TestCommitOnlyClearsItsOwnRound(t *testing.T) {
	a := NewAcceptor()
	if _, err := a.Accept(Mutation{Key: "k", Value: "v2", Ballot: b(20, "n2")}); err != nil {
		t.Fatal(err)
	}
	// A stale commit from a slower round must not clear the newer accept.
	if err := a.Commit("k", b(10, "n1")); err != nil {
		t.Fatal(err)
	}
	p, err := a.Prepare("k", b(30, "n1"))
	if err != nil || p.Accepted == nil || p.Accepted.Value != "v2" {
		t.Fatalf("newer accepted state lost to a stale commit: %+v err=%v", p, err)
	}
}

func TestPromisesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	a, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Prepare("k", b(10, "n1")); err != nil {
		t.Fatal(err)
	}
	m := Mutation{Key: "k", Value: "v1", Clocks: map[string]uint64{"n1": 1}, Ballot: b(10, "n1")}
	if _, err := a.Accept(m); err != nil {
		t.Fatal(err)
	}
	// No clean close: simulate a crash by reopening the directory.
	a2, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a2.Close()

	// The pre-crash promise must still gate lower ballots...
	p, err := a2.Prepare("k", b(9, "n2"))
	if err != nil || p.OK {
		t.Fatalf("promise forgotten across restart: %+v err=%v", p, err)
	}
	// ...and the accepted mutation must still be reported for resurrection.
	p, err = a2.Prepare("k", b(11, "n2"))
	if err != nil || !p.OK || p.Accepted == nil || p.Accepted.Value != "v1" {
		t.Fatalf("accepted mutation lost across restart: %+v err=%v", p, err)
	}
}

func TestRecoveryCompactsLog(t *testing.T) {
	dir := t.TempDir()
	a, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Many rounds on few keys: the log holds one record per state change.
	for i := uint64(1); i <= 50; i++ {
		key := fmt.Sprintf("k%d", i%3)
		bal := b(i, "n1")
		if _, err := a.Prepare(key, bal); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Accept(Mutation{Key: key, Value: "v", Ballot: bal}); err != nil {
			t.Fatal(err)
		}
		if err := a.Commit(key, bal); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	a2, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.Close(); err != nil {
		t.Fatal(err)
	}

	// After compaction a third open replays at most one record per key.
	r, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.mu.Lock()
	keys := len(r.keys)
	r.mu.Unlock()
	if keys != 3 {
		t.Fatalf("expected 3 keys after recovery, got %d", keys)
	}
	// State must have survived both compactions.
	p, err := r.Prepare("k1", b(1, "n0"))
	if err != nil || p.OK {
		t.Fatalf("compaction lost the promise gate: %+v err=%v", p, err)
	}
}

func TestMemoryAcceptorCloseIsNoop(t *testing.T) {
	a := NewAcceptor()
	if _, err := a.Prepare("k", b(1, "n1")); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}

// A crash can leave the log's tail zero-filled. The acceptor must still open,
// keeping every promise made before it: a WAL that refused to open blocked
// the node from starting at all.
func TestPromiseSurvivesZeroFilledLogTail(t *testing.T) {
	dir := t.TempDir()
	a, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Prepare("k", b(9, "n2")); err != nil {
		t.Fatal(err)
	}
	a.Close()
	zeroFillNewestSegment(t, dir)

	a2, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatalf("open after zero-filled tail: %v", err)
	}
	defer a2.Close()
	if p, err := a2.Prepare("k", b(5, "n1")); err != nil || p.OK {
		t.Fatalf("promise for ballot 9 lost: lower prepare got %+v err=%v", p, err)
	}
}

// zeroFillNewestSegment extends the log's newest segment with zeros, as a
// crash can leave it.
func zeroFillNewestSegment(t *testing.T, dir string) {
	t.Helper()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.wal"))
	f, err := os.OpenFile(segs[len(segs)-1], os.O_WRONLY|os.O_APPEND, 0o644)
	if err == nil {
		_, err = f.Write(make([]byte, 4096))
		f.Close()
	}
	if err != nil {
		t.Fatalf("zero-fill log tail: %v", err)
	}
}

// Damage before the log's tail is corruption, not a torn write. The acceptor
// must refuse to open rather than replay a prefix: a silently shortened log
// forgets the promises and accepts after the damage, and a forgotten promise
// lets two majorities accept conflicting values.
func TestOpenRefusesMidLogCorruption(t *testing.T) {
	cases := []struct {
		name    string
		corrupt func(t *testing.T, segs []string)
	}{
		{"crc in an older segment", func(t *testing.T, segs []string) {
			overwriteAt(t, segs[0], 17, []byte{0xff}) // a byte of the first payload
		}},
		{"record that is not a log record", func(t *testing.T, segs []string) {
			appendRaw(t, filepath.Dir(segs[0]), "not json")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			segs := writeRotatedAcceptorLog(t, dir)
			tc.corrupt(t, segs)
			if a, err := OpenAcceptor(dir); err == nil {
				a.Close()
				t.Fatal("OpenAcceptor replayed a corrupt log instead of failing")
			}
		})
	}
}

// writeRotatedAcceptorLog writes promises for several keys under a tiny
// rotation threshold so the log spans more than one segment.
func writeRotatedAcceptorLog(t *testing.T, dir string) []string {
	t.Helper()
	w, err := wal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	w.SetMaxSegmentBytes(64)
	for i := range 4 {
		st := keyState{Promised: b(uint64(i+1), "n1")}
		payload, _ := json.Marshal(logRecord{Key: fmt.Sprintf("k%d", i), State: st})
		if _, err := w.Append(payload); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.wal"))
	if len(segs) < 2 {
		t.Fatalf("need at least 2 segments, got %d", len(segs))
	}
	return segs
}

// appendRaw appends a CRC-valid record whose payload is not a log record.
func appendRaw(t *testing.T, dir, payload string) {
	t.Helper()
	w, err := wal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Append([]byte(payload)); err != nil {
		t.Fatal(err)
	}
}

// overwriteAt replaces bytes of the file at path starting at off.
func overwriteAt(t *testing.T, path string, off int64, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err == nil {
		_, err = f.WriteAt(data, off)
		f.Close()
	}
	if err != nil {
		t.Fatalf("overwrite: %v", err)
	}
}

// Compaction must actually shrink the log. While the log fit in one segment,
// TruncateThrough could not drop it (it never removes the open segment), so
// each restart appended another copy of every live key and replayed all the
// earlier copies, until the segment finally rotated at 64 MiB.
func TestCompactionShrinksSingleSegmentLog(t *testing.T) {
	dir := t.TempDir()
	a, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 30; i++ {
		if _, err := a.Prepare(fmt.Sprintf("k%d", i%3), b(i, "n1")); err != nil {
			t.Fatal(err)
		}
	}
	a.Close()

	var sizes []int64
	for range 4 {
		a, err := OpenAcceptor(dir)
		if err != nil {
			t.Fatal(err)
		}
		a.Close()
		sizes = append(sizes, logBytes(t, dir))
	}
	for i := 1; i < len(sizes); i++ {
		if sizes[i] > sizes[0] {
			t.Fatalf("log grows across restarts: %v bytes", sizes)
		}
	}
	if p, err := openAndPrepare(t, dir, "k1", b(1, "n0")); err != nil || p.OK {
		t.Fatalf("compaction lost the promise gate: %+v err=%v", p, err)
	}
}

func logBytes(t *testing.T, dir string) int64 {
	t.Helper()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.wal"))
	var n int64
	for _, s := range segs {
		fi, err := os.Stat(s)
		if err != nil {
			t.Fatal(err)
		}
		n += fi.Size()
	}
	return n
}

func openAndPrepare(t *testing.T, dir, key string, bal Ballot) (Promise, error) {
	t.Helper()
	a, err := OpenAcceptor(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	return a.Prepare(key, bal)
}

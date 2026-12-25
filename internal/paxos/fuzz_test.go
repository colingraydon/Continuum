package paxos

import (
	"encoding/json"
	"testing"

	"github.com/colingraydon/continuum/internal/wal"
)

// FuzzOpenAcceptor replays a log holding one arbitrary, CRC-valid record. A
// record from a buggy or older writer must make OpenAcceptor fail cleanly or
// recover a usable acceptor, never panic.
func FuzzOpenAcceptor(f *testing.F) {
	rec, _ := json.Marshal(logRecord{Key: "k", State: keyState{Promised: b(3, "n1")}})
	f.Add(rec)
	f.Add([]byte(`{"key":"k","state":{"accepted":{"key":"k","value":"v","ballot":{"counter":2,"node":"n1"}}}}`))
	f.Add([]byte(`{"key":"","state":null}`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, payload []byte) {
		dir := t.TempDir()
		w, err := wal.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Append(payload); err != nil {
			return
		}
		w.Close()
		a, err := OpenAcceptor(dir)
		if err != nil {
			return
		}
		defer a.Close()
		_, _ = a.Prepare("k", b(5, "n2"))
	})
}

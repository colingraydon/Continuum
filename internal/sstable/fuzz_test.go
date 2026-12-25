package sstable

import (
	"bytes"
	"testing"
)

// FuzzReader opens arbitrary bytes as a table and reads through it. A table
// file can be truncated or corrupted on disk, so every path from the footer to
// the last block must fail with an error, never a panic.
func FuzzReader(f *testing.F) {
	f.Add(buildTable(f, Options{}, sortedEntries(20)))
	f.Add(buildTable(f, Options{DisableCompression: true}, sortedEntries(5)))
	f.Add(buildV1Table(sortedEntries(5), 64))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return
		}
		defer r.Close()
		_, _, _ = r.Get([]byte("key-00003"))
		it := r.Iter()
		for i := 0; i < 10_000 && it.Next(); i++ {
			_, _ = it.Key(), it.Value()
		}
		it = r.IterFrom([]byte("key-00002"))
		for i := 0; i < 10_000 && it.Next(); i++ {
		}
	})
}

package wal

import (
	"bytes"
	"testing"
)

// FuzzReadFrame feeds arbitrary bytes to the frame decoder, which reads
// whatever is on disk after a crash. It must never panic, and any frame it
// accepts must re-encode to exactly the bytes it was read from.
func FuzzReadFrame(f *testing.F) {
	f.Add(encodeFrame(1, []byte("hello")))
	f.Add(make([]byte, headerSize))
	f.Add(append(encodeFrame(7, nil), encodeFrame(8, []byte("x"))...))
	f.Fuzz(func(t *testing.T, data []byte) {
		rec, err := readFrame(bytes.NewReader(data))
		if err != nil {
			return
		}
		if re := encodeFrame(rec.Seq, rec.Payload); !bytes.HasPrefix(data, re) {
			t.Fatalf("accepted frame does not re-encode to its input")
		}
	})
}

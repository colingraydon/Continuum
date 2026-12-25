package fsutil

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWriteFileAtomicReplacesAndCleansUp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "target")
	if err := WriteFileAtomic(path, []byte("v1")); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if err := WriteFileAtomic(path, []byte("v2")); err != nil {
		t.Fatalf("second write: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "v2" {
		t.Fatalf("read back %q, err=%v; want v2", data, err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Error("temp file left behind")
	}
}

func TestWriteFileAtomicCreateFailure(t *testing.T) {
	// The temp file lands next to the target, so a nonexistent parent
	// directory fails the create step.
	path := filepath.Join(t.TempDir(), "no-such-dir", "target")
	if err := WriteFileAtomic(path, []byte("x")); err == nil {
		t.Fatal("expected create error for missing parent directory")
	}
}

func TestWriteFileAtomicRenameFailure(t *testing.T) {
	// Renaming a file over an existing non-empty directory fails; the temp
	// file must be cleaned up.
	dir := t.TempDir()
	path := filepath.Join(dir, "occupied")
	if err := os.MkdirAll(filepath.Join(path, "child"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := WriteFileAtomic(path, []byte("x")); err == nil {
		t.Fatal("expected rename error over a non-empty directory")
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Error("temp file left behind after failed rename")
	}
}

func TestSyncDirMissing(t *testing.T) {
	if err := SyncDir(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("expected error for missing directory")
	}
}

func TestReadN(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 3<<20)
	cases := []struct {
		name string
		in   []byte
		n    uint64
		want error
	}{
		{"small exact", data[:10], 10, nil},
		{"large exact", data, uint64(len(data)), nil},
		{"small empty", nil, 10, io.EOF},
		{"small short", data[:5], 10, io.ErrUnexpectedEOF},
		{"large empty", nil, 2 << 20, io.EOF},
		{"large short", data[:5], 2 << 20, io.ErrUnexpectedEOF},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReadN(bytes.NewReader(tc.in), tc.n)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if err == nil && uint64(len(got)) != tc.n {
				t.Fatalf("read %d bytes, want %d", len(got), tc.n)
			}
		})
	}
}

// A length field claiming 4 GiB over a few bytes of data must not allocate
// 4 GiB: that is an OOM kill during recovery.
func TestReadNDoesNotAllocateClaimedLength(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := ReadN(bytes.NewReader(make([]byte, 4096)), math.MaxUint32)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 64<<20 {
		t.Fatalf("allocated %d MiB for a 4 KiB input", grew>>20)
	}
}

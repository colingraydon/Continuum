// Package fsutil holds the small crash-safe filesystem primitives shared by
// the persistence layers (table manifest, Merkle snapshots, log decoding).
package fsutil

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// WriteFileAtomic replaces path with data crash-safely: write a temp file in
// the same directory, fsync it, rename it over path, then fsync the directory
// so the rename is durable. A crash leaves either the old file or the new
// one, never a partial write - this is the atomic commit point used by the
// store manifest and the anti-entropy Merkle snapshot.
func WriteFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("fsutil: create %s: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("fsutil: write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("fsutil: sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("fsutil: close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("fsutil: rename %s: %w", path, err)
	}
	return SyncDir(filepath.Dir(path))
}

// SyncDir fsyncs a directory so a rename or file creation within it is
// durable across a crash.
func SyncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

// maxPrealloc caps the up-front allocation in ReadN.
const maxPrealloc = 1 << 20

// ReadN reads exactly n bytes from r, like io.ReadFull into a fresh buffer.
// Persistence formats prefix records and strings with a length that is read
// before anything can vouch for it, and a corrupt length would otherwise
// demand up to 4 GiB. Up to 1 MiB is allocated at once; beyond that the
// buffer grows only as bytes arrive, so a length that runs past the data
// costs about the data's size. Like io.ReadFull, it returns io.EOF if r ends
// before any byte and io.ErrUnexpectedEOF if it ends partway.
func ReadN(r io.Reader, n uint64) ([]byte, error) {
	if n <= maxPrealloc {
		buf := make([]byte, n)
		_, err := io.ReadFull(r, buf)
		return buf, err
	}
	var buf bytes.Buffer
	buf.Grow(maxPrealloc)
	m, err := io.CopyN(&buf, r, int64(min(n, 1<<62)))
	if errors.Is(err, io.EOF) && m > 0 {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

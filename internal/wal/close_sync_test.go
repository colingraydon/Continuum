package wal

import "testing"

// TestClose_MarksRecordsSynced: Close fsyncs every appended record, so a
// SyncUpTo that reaches the writer after Close (a caller that appended just
// before it) must report success instead of failing on the closed file.
func TestClose_MarksRecordsSynced(t *testing.T) {
	w, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	seq, err := w.Append([]byte("rec"))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.SyncUpTo(seq); err != nil {
		t.Fatalf("SyncUpTo(%d) after Close = %v, want nil: Close already fsynced it", seq, err)
	}
}

package harness

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBackdateMetaRewritesOnlyNamedFields(t *testing.T) {
	dir := t.TempDir()
	if _, ok, err := ReadMeta(dir); ok || err != nil {
		t.Fatalf("ReadMeta on empty dir: ok=%v err=%v", ok, err)
	}
	if err := BackdateMeta(dir, time.Hour, "last_alive"); err == nil {
		t.Fatal("BackdateMeta without meta.json succeeded")
	}
	seed := `{"node_id":"n1","last_alive":"2026-01-01T00:00:00Z","last_clean_shutdown":"2026-01-01T00:00:00Z"}`
	if err := os.WriteFile(filepath.Join(dir, MetaFile), []byte(seed), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := BackdateMeta(dir, 25*time.Hour, "last_alive"); err != nil {
		t.Fatalf("BackdateMeta: %v", err)
	}
	m, ok, err := ReadMeta(dir)
	if err != nil || !ok {
		t.Fatalf("ReadMeta: ok=%v err=%v", ok, err)
	}
	got, err := time.Parse(time.RFC3339Nano, m["last_alive"].(string))
	if err != nil {
		t.Fatalf("parse last_alive: %v", err)
	}
	if d := time.Since(got); d < 25*time.Hour || d > 25*time.Hour+time.Minute {
		t.Fatalf("last_alive is %v ago, want about 25h", d)
	}
	if m["last_clean_shutdown"] != "2026-01-01T00:00:00Z" || m["node_id"] != "n1" {
		t.Fatalf("other fields changed: %v", m)
	}
}

func TestReadMetaRejectsCorruptFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, MetaFile), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadMeta(dir); err == nil {
		t.Fatal("ReadMeta accepted corrupt JSON")
	}
}

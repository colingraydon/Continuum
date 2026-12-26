package harness

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// MetaFile is the node's persistence metadata file under DATA_DIR.
const MetaFile = "meta.json"

// ReadMeta returns a stopped or running node's meta.json as generic JSON, and
// false when the file does not exist yet.
func ReadMeta(dataDir string) (map[string]any, bool, error) {
	data, err := os.ReadFile(filepath.Join(dataDir, MetaFile))
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, false, fmt.Errorf("parse %s: %w", MetaFile, err)
	}
	return m, true, nil
}

// BackdateMeta rewrites a stopped node's meta.json so each named timestamp
// field reads as ago in the past. It simulates a node that was last alive, or
// last shut down cleanly, that long ago, without waiting for it.
func BackdateMeta(dataDir string, ago time.Duration, fields ...string) error {
	m, ok, err := ReadMeta(dataDir)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%s missing in %s", MetaFile, dataDir)
	}
	when := time.Now().Add(-ago).Format(time.RFC3339Nano)
	for _, f := range fields {
		m[f] = when
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dataDir, MetaFile), data, 0o644)
}

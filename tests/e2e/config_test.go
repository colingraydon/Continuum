//go:build e2e

package e2e

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestProcessRefusesUnsafeSafetyWindows checks that a real process will not
// start with a hint TTL that outlives the tombstone GC window, a setting that
// can bring deleted values back. It must exit with the reason, not serve.
func TestProcessRefusesUnsafeSafetyWindows(t *testing.T) {
	requireConfigRefused(t, "must be shorter than TOMBSTONE_GC_TTL_MS",
		"TOMBSTONE_GC_TTL_MS=3600000", // 1h
		"HINT_TTL_MS=7200000",         // 2h, outlives the window
	)
}

// TestProcessRefusesGCWindowShorterThanSync checks that a real process will
// not start with a GC window shorter than a few full anti-entropy passes
// (#214). At the defaults a pass is 150 vnodes × 30s = 75 minutes, so a
// 1-hour window could purge a tombstone before a replica that missed the
// delete is synced.
func TestProcessRefusesGCWindowShorterThanSync(t *testing.T) {
	requireConfigRefused(t, "full anti-entropy passes",
		"TOMBSTONE_GC_TTL_MS=3600000", // 1h
		"HINT_TTL_MS=600000",          // 10m, so only the sync rule fails
	)
}

// requireConfigRefused starts the binary with env added and checks that it
// exits non-zero, before serving, with want in its output.
func requireConfigRefused(t *testing.T, want string, env ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binaryPath)
	cmd.Env = append(append(os.Environ(), "SELF_ADDRESS=127.0.0.1:0"), env...)

	out, err := cmd.CombinedOutput()

	if ctx.Err() != nil {
		t.Fatalf("process kept running with an unsafe configuration; output: %s", out)
	}
	if err == nil {
		t.Fatalf("process exited 0, want a fatal configuration error; output: %s", out)
	}
	if !strings.Contains(string(out), want) {
		t.Errorf("exit output does not name the problem (want %q): %s", want, out)
	}
}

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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binaryPath)
	cmd.Env = append(os.Environ(),
		"SELF_ADDRESS=127.0.0.1:0",
		"TOMBSTONE_GC_TTL_MS=3600000", // 1h
		"HINT_TTL_MS=7200000",         // 2h, outlives the window
	)

	out, err := cmd.CombinedOutput()

	if ctx.Err() != nil {
		t.Fatalf("process kept running with an unsafe configuration; output: %s", out)
	}
	if err == nil {
		t.Fatalf("process exited 0, want a fatal configuration error; output: %s", out)
	}
	if !strings.Contains(string(out), "must be shorter than TOMBSTONE_GC_TTL_MS") {
		t.Errorf("exit output does not name the problem: %s", out)
	}
}

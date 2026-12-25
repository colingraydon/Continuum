// Package harness holds what the process-based test harnesses (tests/e2e and
// tests/fault) share: building the continuum binary they launch, and
// reserving the ports each launched node binds.
package harness

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// continuumPkg is the binary every process-based harness launches.
const continuumPkg = "github.com/colingraydon/continuum/cmd/continuum"

// runner is the part of *testing.M that RunWithBinary needs.
type runner interface{ Run() int }

// RunWithBinary builds the continuum binary into a temporary directory, points
// *path at it, runs the tests, and removes the directory. It returns the exit
// code for TestMain to pass to os.Exit, so the cleanup runs first: a deferred
// RemoveAll in TestMain itself never runs, because os.Exit skips defers.
func RunWithBinary(m runner, path *string) int {
	return runWithBinary(m, path, continuumPkg)
}

func runWithBinary(m runner, path *string, pkg string) int {
	tmp, err := os.MkdirTemp("", "continuum-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "temp dir: %v\n", err)
		return 1
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	*path = filepath.Join(tmp, "continuum")
	if err := build(*path, pkg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// build compiles pkg with the go command found on PATH. Sonar's go:S4036
// warns that PATH could point at a planted binary. That is the point here:
// these harnesses run under `go test`, and must build with the same toolchain
// the developer or CI job is testing with, which is the one on PATH.
func build(out, pkg string) error {
	cmd := exec.Command("go", "build", "-o", out, pkg) //NOSONAR go:S4036, see above
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build failed: %w\n%s", err, output)
	}
	return nil
}

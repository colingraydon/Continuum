package harness

import (
	"os"
	"testing"
)

// fakeRun records what RunWithBinary hands the tests.
type fakeRun struct {
	path    *string
	sawFile bool
	ran     bool
}

func (f *fakeRun) Run() int {
	f.ran = true
	fi, err := os.Stat(*f.path)
	f.sawFile = err == nil && fi.Size() > 0
	return 7
}

// The tests run against a freshly built binary, get their exit code passed
// through, and the binary's directory is gone once they finish.
func TestRunWithBinary(t *testing.T) {
	var path string
	f := &fakeRun{path: &path}
	if code := RunWithBinary(f, &path); code != 7 {
		t.Fatalf("exit code %d, want the tests' 7", code)
	}
	if !f.sawFile {
		t.Fatal("tests ran without a built binary at the path")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("binary left behind at %s", path)
	}
}

// A failed build fails the run without starting the tests.
func TestRunWithBinaryBuildFailure(t *testing.T) {
	var path string
	f := &fakeRun{path: &path}
	if code := runWithBinary(f, &path, "./does-not-exist"); code != 1 || f.ran {
		t.Fatalf("build failure: code=%d ran=%v, want 1 and no run", code, f.ran)
	}
}

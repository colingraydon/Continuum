//go:build linux

package metrics

import "os"

// newProcessCollector exports all nine process families from /proc.
func newProcessCollector() collector {
	p := procFS{root: "/proc", realProc: true, pageSize: os.Getpagesize()}
	return snapshotCollector(procDescs, p.read)
}

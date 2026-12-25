// Package testports reserves localhost ports for the process-based test
// harnesses (tests/e2e and tests/fault), which start real continuum binaries
// that must each bind their own HTTP and gossip ports.
package testports

import (
	"fmt"
	"io"
	"net"
	"testing"
)

// Reserver hands out ports and keeps each one bound until Release. Probing a
// port and closing it straight away lets the kernel return the same number to
// the next probe, so two listeners could be given one port and the second to
// bind would fail at startup. Each port is also reserved on the protocol that
// will bind it (HTTP is TCP, gossip is UDP): a TCP probe says nothing about
// whether the UDP port is free.
type Reserver struct {
	t    testing.TB
	held []io.Closer
}

// New returns a Reserver whose ports are released at the latest when t ends.
func New(t testing.TB) *Reserver {
	r := &Reserver{t: t}
	t.Cleanup(r.Release)
	return r
}

// TCP reserves a TCP port on 127.0.0.1 and returns its number.
func (r *Reserver) TCP() string {
	r.t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		r.t.Fatalf("reserve tcp port: %v", err)
	}
	r.held = append(r.held, l)
	return fmt.Sprintf("%d", l.Addr().(*net.TCPAddr).Port)
}

// UDP reserves a UDP port on 127.0.0.1 and returns its number.
func (r *Reserver) UDP() string {
	r.t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		r.t.Fatalf("reserve udp port: %v", err)
	}
	r.held = append(r.held, conn)
	return fmt.Sprintf("%d", conn.LocalAddr().(*net.UDPAddr).Port)
}

// Release frees every reserved port so the processes can bind them. Call it
// only once nothing else in the harness will ask the kernel for a port, or
// that request could be handed one a process is about to bind.
func (r *Reserver) Release() {
	for _, h := range r.held {
		_ = h.Close()
	}
	r.held = nil
}

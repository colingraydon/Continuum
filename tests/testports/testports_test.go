package testports

import (
	"net"
	"testing"
)

// Held ports stay bound, so no two reservations share a number, and Release
// makes them bindable again.
func TestReservationsAreDistinctUntilReleased(t *testing.T) {
	r := New(t)
	seen := map[string]bool{}
	for range 20 {
		for _, p := range []string{"tcp:" + r.TCP(), "udp:" + r.UDP()} {
			if seen[p] {
				t.Fatalf("port %s handed out twice", p)
			}
			seen[p] = true
		}
	}
	tcp, udp := r.TCP(), r.UDP()
	if _, err := net.Listen("tcp", "127.0.0.1:"+tcp); err == nil {
		t.Fatal("reserved tcp port was bindable before Release")
	}
	r.Release()
	l, err := net.Listen("tcp", "127.0.0.1:"+tcp)
	if err != nil {
		t.Fatalf("tcp port not bindable after Release: %v", err)
	}
	l.Close()
	c, err := net.ListenPacket("udp", "127.0.0.1:"+udp)
	if err != nil {
		t.Fatalf("udp port not bindable after Release: %v", err)
	}
	c.Close()
}

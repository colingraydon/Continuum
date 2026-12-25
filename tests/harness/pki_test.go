package harness

import (
	"crypto/tls"
	"crypto/x509"
	"testing"
)

// An issued certificate loads as a key pair and verifies against the CA for
// each host it names, IP and DNS alike.
func TestPKIIssuesVerifiableCerts(t *testing.T) {
	p := NewPKI(t)
	certFile, keyFile := p.Issue(t, "node1", "127.0.0.1", "node1.local")
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatalf("load issued pair: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"127.0.0.1", "node1.local"} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: p.Pool, DNSName: host}); err != nil {
			t.Errorf("verify for %s: %v", host, err)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: p.Pool, DNSName: "other.local"}); err == nil {
		t.Error("certificate verified for a host it does not name")
	}
}

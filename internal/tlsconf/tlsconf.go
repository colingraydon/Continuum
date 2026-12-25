// Package tlsconf builds the TLS configuration a node serves and dials with.
// TLS is optional: with no certificate configured, nodes speak plaintext HTTP
// as they always have, which suits a trusted network or a local cluster.
package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// Files names the PEM files a node's TLS configuration is loaded from.
type Files struct {
	// Cert and Key are this node's certificate chain and private key. Peers
	// verify the certificate against their CA, and the hostname they dial
	// (the host part of this node's SELF_ADDRESS) must appear in it.
	Cert, Key string
	// CA is the certificate authority bundle used to verify peers. Empty
	// means the system roots.
	CA string
	// RequirePeer makes the server ask every caller for a certificate and
	// verify any it gets against CA. The API layer then refuses its
	// node-to-node routes to callers without one. Requires CA, because a
	// cluster's membership is "holds a certificate from this CA", and the
	// system roots would admit anyone with a public certificate.
	RequirePeer bool
}

// Enabled reports whether TLS is configured at all.
func (f Files) Enabled() bool { return f.Cert != "" || f.Key != "" }

// Validate rejects a half-configured setup. A certificate without its key
// (or the reverse) is a deployment mistake, and silently falling back to
// plaintext would hide it.
func (f Files) Validate() error {
	if (f.Cert == "") != (f.Key == "") {
		return errors.New("tlsconf: TLS_CERT_FILE and TLS_KEY_FILE must be set together")
	}
	if f.CA != "" && !f.Enabled() {
		return errors.New("tlsconf: TLS_CA_FILE is set but TLS_CERT_FILE and TLS_KEY_FILE are not")
	}
	if f.RequirePeer && f.CA == "" {
		return errors.New("tlsconf: TLS_REQUIRE_PEER_CERT needs TLS_CERT_FILE, TLS_KEY_FILE and TLS_CA_FILE")
	}
	return nil
}

// Server returns the configuration the node's HTTP server listens with. With
// RequirePeer, a caller's certificate is requested and verified against CA
// but not demanded at the handshake: clients of the public API need none,
// and which routes need one is the API layer's decision.
func (f Files) Server() (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("tlsconf: load key pair: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	if f.RequirePeer {
		pool, err := loadPool(f.CA)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.VerifyClientCertIfGiven
	}
	return cfg, nil
}

// Client returns the configuration the node dials its peers with. It
// presents the node's own certificate, which a peer requiring certificates
// checks against its CA.
func (f Files) Client() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	if f.Enabled() {
		cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
		if err != nil {
			return nil, fmt.Errorf("tlsconf: load key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	if f.CA == "" {
		return cfg, nil
	}
	pool, err := loadPool(f.CA)
	if err != nil {
		return nil, err
	}
	cfg.RootCAs = pool
	return cfg, nil
}

func loadPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("tlsconf: read CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tlsconf: no certificates in CA file %s", path)
	}
	return pool, nil
}

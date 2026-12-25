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
	return nil
}

// Server returns the configuration the node's HTTP server listens with.
func (f Files) Server() (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("tlsconf: load key pair: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}, nil
}

// Client returns the configuration the node dials its peers with.
func (f Files) Client() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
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

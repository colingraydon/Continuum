package tlsconf

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"testing"

	"github.com/colingraydon/continuum/tests/harness"
)

func TestValidate(t *testing.T) {
	cases := []struct {
		name  string
		files Files
		ok    bool
	}{
		{"plaintext", Files{}, true},
		{"cert and key", Files{Cert: "c", Key: "k"}, true},
		{"cert, key and CA", Files{Cert: "c", Key: "k", CA: "ca"}, true},
		{"cert without key", Files{Cert: "c"}, false},
		{"key without cert", Files{Key: "k"}, false},
		{"CA alone", Files{CA: "ca"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.files.Validate(); (err == nil) != tc.ok {
				t.Fatalf("Validate() = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestServerAndClientLoad(t *testing.T) {
	pki := harness.NewPKI(t)
	cert, key := pki.Issue(t, "node1", "127.0.0.1")
	f := Files{Cert: cert, Key: key, CA: pki.CAFile}

	srv, err := f.Server()
	if err != nil || len(srv.Certificates) != 1 || srv.MinVersion != tls.VersionTLS13 {
		t.Fatalf("Server() = %+v, %v", srv, err)
	}
	cli, err := f.Client()
	if err != nil || cli.RootCAs == nil || cli.MinVersion != tls.VersionTLS13 {
		t.Fatalf("Client() = %+v, %v", cli, err)
	}
	// Without a CA the client trusts the system roots.
	if cli, err := (Files{Cert: cert, Key: key}).Client(); err != nil || cli.RootCAs != nil {
		t.Fatalf("Client() without CA = %+v, %v", cli, err)
	}
}

func TestLoadErrors(t *testing.T) {
	dir := t.TempDir()
	notPEM := filepath.Join(dir, "not.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := (Files{Cert: notPEM, Key: notPEM}).Server(); err == nil {
		t.Error("Server() accepted a file that is not a key pair")
	}
	if _, err := (Files{CA: filepath.Join(dir, "absent.pem")}).Client(); err == nil {
		t.Error("Client() accepted a missing CA file")
	}
	if _, err := (Files{CA: notPEM}).Client(); err == nil {
		t.Error("Client() accepted a CA file with no certificates")
	}
}

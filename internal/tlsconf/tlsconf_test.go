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

// RequirePeer needs a CA, asks callers for a certificate without demanding
// one at the handshake, and the client side presents the node's own.
func TestRequirePeer(t *testing.T) {
	if err := (Files{Cert: "c", Key: "k", RequirePeer: true}).Validate(); err == nil {
		t.Error("RequirePeer without a CA validated")
	}
	pki := harness.NewPKI(t)
	cert, key := pki.Issue(t, "node1", "127.0.0.1")
	f := Files{Cert: cert, Key: key, CA: pki.CAFile, RequirePeer: true}
	if err := f.Validate(); err != nil {
		t.Fatal(err)
	}
	srv, err := f.Server()
	if err != nil || srv.ClientAuth != tls.VerifyClientCertIfGiven || srv.ClientCAs == nil {
		t.Fatalf("Server() = ClientAuth %v ClientCAs %v err %v", srv.ClientAuth, srv.ClientCAs, err)
	}
	cli, err := f.Client()
	if err != nil || len(cli.Certificates) != 1 {
		t.Fatalf("Client() presents %d certificates, err %v", len(cli.Certificates), err)
	}
	if _, err := (Files{Cert: cert, Key: key, CA: cert + ".absent", RequirePeer: true}).Server(); err == nil {
		t.Error("Server() with RequirePeer accepted a missing CA")
	}
	if _, err := (Files{Cert: cert, Key: pki.CAFile}).Client(); err == nil {
		t.Error("Client() accepted a mismatched key")
	}
}

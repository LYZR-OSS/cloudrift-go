package sql

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/microsoft/go-mssqldb/msdsn"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// selfSigned returns a fresh self-signed certificate and its PEM.
func selfSigned(t *testing.T, cn string) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{cn},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// handshake runs a TLS handshake against a local server presenting served,
// with the client config the pin produces.
func handshake(t *testing.T, served tls.Certificate, client *tls.Config) error {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{served}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		if c, err := ln.Accept(); err == nil {
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()
	conn, err := tls.Dial("tcp", ln.Addr().String(), client)
	if conn != nil {
		_ = conn.Close()
	}
	return err
}

func TestPinnedCertificateHandshake(t *testing.T) {
	served, servedPEM := selfSigned(t, "sql.internal")
	_, otherPEM := selfSigned(t, "sql.internal")

	// The pinned self-signed certificate is accepted although no CA trusts it
	// and the dialled address (127.0.0.1) is not in it.
	var ok msdsn.Config
	if err := pinServerCertificate(&ok, servedPEM); err != nil {
		t.Fatal(err)
	}
	if err := handshake(t, served, ok.TLSConfig); err != nil {
		t.Fatalf("handshake with the pinned certificate: %v", err)
	}

	// A different certificate — even with the same subject — is rejected.
	var bad msdsn.Config
	if err := pinServerCertificate(&bad, otherPEM); err != nil {
		t.Fatal(err)
	}
	err := handshake(t, served, bad.TLSConfig)
	if !errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("handshake err = %v; want a pinning mismatch (core.ErrSQLConnection)", err)
	}
}

func TestPinnedCertificateParseErrors(t *testing.T) {
	var c msdsn.Config
	for _, bad := range []string{"not a pem", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"} {
		if err := pinServerCertificate(&c, bad); !errors.Is(err, core.ErrSQLConnection) {
			t.Fatalf("pin(%q) err = %v; want core.ErrSQLConnection", bad, err)
		}
	}
}

func TestMSSQLPinningForcesEncryption(t *testing.T) {
	_, certPEM := selfSigned(t, "sql.internal")
	b, err := NewMSSQLFromCredentials(Config{Host: "sql.internal", Database: "d", Username: "u", Password: "p",
		ServerCertificate: certPEM,
		// Python drops caller overrides of these two in pinning mode.
		ConnectKwargs: map[string]string{"encrypt": "no", "TrustServerCertificate": "no"}})
	if err != nil {
		t.Fatalf("NewMSSQLFromCredentials: %v", err)
	}
	closeBackend(t, b)
	want := "SERVER=sql.internal;DATABASE=d;UID=u;PWD=p;Encrypt=yes;TrustServerCertificate=yes;"
	if got := b.ConnectionString(); got != want {
		t.Fatalf("ConnectionString = %q; want %q", got, want)
	}

	if _, err := NewMSSQLFromCredentials(Config{Host: "h", ServerCertificate: "garbage"}); !errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("err = %v; want core.ErrSQLConnection", err)
	}
}

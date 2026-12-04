package sql

// Live check of the token-auth wiring: a token source stands in for IAM,
// Entra, or Cloud SQL and returns the real password, so a real server proves
// the minted token is what each new physical connection logs in with. Skips
// unless the integration suite's URLs are set (see integration/sql_test.go).

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
)

// countingToken returns password, counting how often it is minted.
func countingToken(password string, n *atomic.Int32) tokenFunc {
	return func(context.Context) (string, error) {
		n.Add(1)
		return password, nil
	}
}

func TestLiveTokenPerConnectionPostgres(t *testing.T) {
	raw := os.Getenv("CLOUDRIFT_POSTGRES_URL")
	if raw == "" {
		t.Skip("CLOUDRIFT_POSTGRES_URL is not set")
	}
	p, err := ParseURL(raw, postgresDefaultPort)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var minted atomic.Int32
	cfg := Config{Host: p.Host, Port: p.Port, Username: p.Username, Database: p.Database,
		ConnectKwargs: map[string]string{"sslmode": "prefer"}, PoolMaxSize: 2}
	b, err := newPostgres("postgresql", cfg, countingToken(p.Password, &minted))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close(ctx) }()

	// database/sql without Pool: a fresh connection, and token, per lease.
	for i := 0; i < 2; i++ {
		conn, err := b.Connect(ctx)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		_ = conn.Close()
	}
	if got := minted.Load(); got != 2 {
		t.Fatalf("tokens minted = %d after 2 leases; want 2", got)
	}

	// pgx pool: one token per physical connection, none per query.
	pool, err := b.Pool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		var one int
		if err := pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			t.Fatalf("pool query: %v", err)
		}
	}
	if got := minted.Load(); got != 3 {
		t.Fatalf("tokens minted = %d; want 3 (one more for the pool's single connection)", got)
	}
}

func TestLiveTokenPerConnectionMySQL(t *testing.T) {
	raw := os.Getenv("CLOUDRIFT_MYSQL_URL")
	if raw == "" {
		t.Skip("CLOUDRIFT_MYSQL_URL is not set")
	}
	p, err := ParseURL(raw, mysqlDefaultPort)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var minted atomic.Int32
	// Token settings: cleartext plugin allowed, TLS required. A local test
	// server's certificate is self-signed, so verification is turned off here
	// the way a caller would: explicitly.
	b, err := newMySQL(Config{Host: p.Host, Port: p.Port, Username: p.Username, Database: p.Database,
		ConnectKwargs: map[string]string{"tls": "skip-verify"}},
		countingToken(p.Password, &minted))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close(ctx) }()
	for i := 0; i < 2; i++ {
		conn, err := b.Connect(ctx)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		var cipher, name string
		if err := conn.QueryRowContext(ctx, "SHOW SESSION STATUS LIKE 'Ssl_cipher'").Scan(&name, &cipher); err != nil || cipher == "" {
			t.Fatalf("token connection not encrypted: %q, %v", cipher, err)
		}
		_ = conn.Close()
	}
	if got := minted.Load(); got != 2 {
		t.Fatalf("tokens minted = %d after 2 leases; want 2", got)
	}
}

package integration

// Live SQL suite. Each test reads a connection URL from the environment and
// skips when it is unset:
//
//	CLOUDRIFT_POSTGRES_URL   postgresql://user:pass@host:5432/db
//	CLOUDRIFT_MYSQL_URL      mysql://user:pass@host:3306/db
//
// For a local run:
//
//	docker run -d --rm -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=pw postgres:17-alpine
//	docker run -d --rm -p 127.0.0.1:53306:3306 -e MYSQL_ROOT_PASSWORD=pw -e MYSQL_DATABASE=app mysql:8.4
//	CLOUDRIFT_POSTGRES_URL=postgresql://postgres:pw@127.0.0.1:55432/postgres \
//	CLOUDRIFT_MYSQL_URL=mysql://root:pw@127.0.0.1:53306/app go test ./integration -run SQL

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
	cloudsql "github.com/LYZR-OSS/cloudrift-go/sql"
)

// backendPID returns the server-side session id of one leased connection.
func backendPID(t *testing.T, b cloudsql.Backend, query string) int64 {
	t.Helper()
	ctx := context.Background()
	conn, err := b.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = conn.Close() }()
	var pid int64
	if err := conn.QueryRowContext(ctx, query).Scan(&pid); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return pid
}

func testSQLEngine(t *testing.T, provider, rawURL, pidQuery string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Without Pool every lease is a new physical connection (Python's
	// connect()); with Pool connections are reused.
	fresh, err := cloudsql.New(ctx, provider, "from_url", cloudsql.Config{URL: rawURL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = fresh.Close(ctx) }()
	if first, second := backendPID(t, fresh, pidQuery), backendPID(t, fresh, pidQuery); first == second {
		t.Fatal("without Pool two leases shared a server session")
	}

	pooled, err := cloudsql.New(ctx, provider, "from_url", cloudsql.Config{URL: rawURL, Pool: true, PoolMaxSize: 2})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = pooled.Close(ctx) }()
	if first, second := backendPID(t, pooled, pidQuery), backendPID(t, pooled, pidQuery); first != second {
		t.Fatal("with Pool the idle connection was not reused")
	}

	var n int
	if err := pooled.DB().QueryRowContext(ctx, "SELECT 41 + 1").Scan(&n); err != nil || n != 42 {
		t.Fatalf("query = %d, %v", n, err)
	}
	if !pooled.HealthCheck(ctx) {
		t.Fatal("HealthCheck = false")
	}

	// Wrong password: a connection error, not an auth (token) error.
	p, err := cloudsql.ParseURL(rawURL, 0)
	if err != nil {
		t.Fatal(err)
	}
	p.Password = "definitely-wrong"
	bad, err := cloudsql.New(ctx, provider, "from_url", cloudsql.Config{URL: cloudsql.BuildURL(provider, p)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bad.Close(ctx) }()
	if _, err := bad.Connect(ctx); !errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("wrong password: err = %v; want core.ErrSQLConnection", err)
	}
	if bad.HealthCheck(ctx) {
		t.Fatal("HealthCheck = true with a wrong password")
	}
}

func TestLiveSQLPostgres(t *testing.T) {
	rawURL := env(t, "CLOUDRIFT_POSTGRES_URL")[0]
	testSQLEngine(t, "postgres", rawURL, "SELECT pg_backend_pid()::bigint")

	// The native pgx pool.
	ctx := context.Background()
	b, err := cloudsql.New(ctx, "postgres", "from_url", cloudsql.Config{URL: rawURL, PoolMinSize: 1, PoolMaxSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close(ctx) }()
	pool, err := b.(*cloudsql.PostgresBackend).Pool(ctx)
	if err != nil {
		t.Fatalf("Pool: %v", err)
	}
	var s string
	if err := pool.QueryRow(ctx, "SELECT current_user").Scan(&s); err != nil || s == "" {
		t.Fatalf("pool query = %q, %v", s, err)
	}
	if got := pool.Config().MaxConns; got != 2 {
		t.Fatalf("MaxConns = %d; want 2", got)
	}
}

func TestLiveSQLMySQL(t *testing.T) {
	rawURL := env(t, "CLOUDRIFT_MYSQL_URL")[0]
	testSQLEngine(t, "mysql", rawURL, "SELECT CONNECTION_ID()")

	// TLS is on by default (mysql-connector's behaviour), when the server offers it.
	ctx := context.Background()
	b, err := cloudsql.New(ctx, "mysql", "from_url", cloudsql.Config{URL: rawURL})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close(ctx) }()
	var name, cipher string
	if err := b.DB().QueryRowContext(ctx, "SHOW SESSION STATUS LIKE 'Ssl_cipher'").Scan(&name, &cipher); err != nil {
		t.Fatal(err)
	}
	t.Logf("Ssl_cipher = %q", cipher)
}

package sql

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func closeBackend(t *testing.T, b Backend) {
	t.Helper()
	t.Cleanup(func() { _ = b.Close(context.Background()) })
}

func TestPostgresFromCredentials(t *testing.T) {
	b, err := NewPostgresFromCredentials(Config{
		Host: "db.internal", Port: 6432, Username: "app", Password: "p'w\\d", Database: "lyzr",
		ConnectKwargs:  map[string]string{"sslmode": "disable", "application_name": "svc one"},
		ConnectTimeout: 7 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPostgresFromCredentials: %v", err)
	}
	closeBackend(t, b)

	cc := b.connConfig
	if cc.Host != "db.internal" || cc.Port != 6432 || cc.User != "app" || cc.Database != "lyzr" {
		t.Fatalf("conn config = %s:%d user=%s db=%s", cc.Host, cc.Port, cc.User, cc.Database)
	}
	if cc.Password != "p'w\\d" {
		t.Fatal("static password not set verbatim")
	}
	if cc.ConnectTimeout != 7*time.Second {
		t.Fatalf("ConnectTimeout = %v; want 7s", cc.ConnectTimeout)
	}
	if cc.TLSConfig != nil {
		t.Fatal("sslmode=disable from ConnectKwargs was not applied")
	}
	if cc.RuntimeParams["application_name"] != "svc one" {
		t.Fatalf("application_name = %q", cc.RuntimeParams["application_name"])
	}
	if b.Dialect() != "postgresql" {
		t.Fatalf("Dialect = %q", b.Dialect())
	}
}

func TestPostgresDefaults(t *testing.T) {
	b, err := NewPostgresFromCredentials(Config{Host: "h", Username: "u", Password: "p", Database: "d"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.connConfig.Port != 5432 {
		t.Fatalf("Port = %d; want 5432", b.connConfig.Port)
	}
	// Like psycopg/libpq, no sslmode means "prefer": TLS first, plaintext fallback.
	if b.connConfig.TLSConfig == nil || len(b.connConfig.Fallbacks) == 0 {
		t.Fatal("default sslmode should be prefer (TLS with plaintext fallback)")
	}
}

func TestPostgresSubSecondTimeoutIsNotInfinite(t *testing.T) {
	// libpq's connect_timeout=0 means wait forever; Python's int(0.5) hits it.
	b, err := NewPostgresFromCredentials(Config{Host: "h", ConnectTimeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.connConfig.ConnectTimeout != time.Second {
		t.Fatalf("ConnectTimeout = %v; want 1s", b.connConfig.ConnectTimeout)
	}
}

func TestPostgresFromURL(t *testing.T) {
	b, err := NewPostgresFromURL(Config{URL: "postgresql+psycopg://u:p%40ss@DB:6543/app?sslmode=require"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	cc := b.connConfig
	if cc.Host != "db" || cc.Port != 6543 || cc.User != "u" || cc.Password != "p@ss" || cc.Database != "app" {
		t.Fatalf("conn config = %s:%d user=%s db=%s", cc.Host, cc.Port, cc.User, cc.Database)
	}

	if _, err := NewPostgresFromURL(Config{URL: "postgresql:///nohost"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

func TestPostgresURL(t *testing.T) {
	b, err := NewPostgresFromCredentials(Config{Host: "h", Username: "u", Password: "pw", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if got, _ := b.URL(""); got != "postgresql://u:pw@h:5432/app" {
		t.Fatalf("URL = %q", got)
	}
	if got, _ := b.URL("postgresql+psycopg"); !strings.HasPrefix(got, "postgresql+psycopg://u:pw@") {
		t.Fatalf("URL = %q", got)
	}
}

func TestRedshiftDefaultsClientEncoding(t *testing.T) {
	ctx := context.Background()
	for _, method := range []string{"from_credentials", "from_url"} {
		b, err := New(ctx, "redshift", method, Config{URL: "redshift://u:p@cluster:5439/dev", Host: "cluster", Port: 5439})
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		closeBackend(t, b)
		pg := b.(*PostgresBackend)
		if pg.Dialect() != "redshift" || pg.connConfig.RuntimeParams["client_encoding"] != "utf8" {
			t.Fatalf("%s: dialect=%q client_encoding=%q", method, pg.Dialect(), pg.connConfig.RuntimeParams["client_encoding"])
		}
	}
	// An explicit encoding wins.
	b, err := New(ctx, "redshift", "from_credentials", Config{Host: "c",
		ConnectKwargs: map[string]string{"client_encoding": "latin1"}})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if got := b.(*PostgresBackend).connConfig.RuntimeParams["client_encoding"]; got != "latin1" {
		t.Fatalf("client_encoding = %q; want latin1", got)
	}
	// Plain Postgres gets no encoding default.
	pg, _ := NewPostgresFromCredentials(Config{Host: "h"})
	closeBackend(t, pg)
	if _, ok := pg.connConfig.RuntimeParams["client_encoding"]; ok {
		t.Fatal("postgres should not default client_encoding")
	}
}

func TestPostgresPoolConfig(t *testing.T) {
	b, err := NewPostgresFromCredentials(Config{Host: "h", Username: "u", Password: "pw", Database: "d",
		PoolMinSize: 2, PoolMaxSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	pc, err := b.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	if pc.MinConns != 2 || pc.MaxConns != 8 {
		t.Fatalf("Min/MaxConns = %d/%d; want 2/8", pc.MinConns, pc.MaxConns)
	}
	if pc.ConnConfig.Password != "pw" || pc.ConnConfig.Host != "h" {
		t.Fatal("pool config does not carry the connection settings")
	}
	// Static credentials need no per-connection hook.
	if pc.BeforeConnect != nil {
		t.Fatal("BeforeConnect set for static credentials")
	}
	// The returned config is a copy: changing it leaves the backend alone.
	pc.ConnConfig.Host = "elsewhere"
	if b.connConfig.Host != "h" {
		t.Fatal("PoolConfig leaked the backend's ConnConfig")
	}

	// Python's pool_max_size default.
	b2, _ := NewPostgresFromCredentials(Config{Host: "h"})
	closeBackend(t, b2)
	pc2, _ := b2.PoolConfig()
	if pc2.MaxConns != 10 || pc2.MinConns != 0 {
		t.Fatalf("default Min/MaxConns = %d/%d; want 0/10", pc2.MinConns, pc2.MaxConns)
	}
}

func TestPostgresPoolIsCachedAndClosed(t *testing.T) {
	ctx := context.Background()
	b, err := NewPostgresFromCredentials(Config{Host: "127.0.0.1", Port: 1, Username: "u", Database: "d"})
	if err != nil {
		t.Fatal(err)
	}
	// pgxpool does not dial with MinConns 0, so this needs no server.
	p1, err := b.Pool(ctx)
	if err != nil {
		t.Fatalf("Pool: %v", err)
	}
	p2, _ := b.Pool(ctx)
	if p1 != p2 {
		t.Fatal("Pool should return the same pool on every call")
	}
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if b.pool != nil {
		t.Fatal("Close did not release the pool")
	}
	// A closed backend builds no new pool, which nothing would close.
	if p, err := b.Pool(ctx); p != nil || !errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("Pool after Close = %v, %v; want core.ErrSQLConnection", p, err)
	}
}

func TestNewDispatch(t *testing.T) {
	ctx := context.Background()
	for _, provider := range []string{"postgres", "postgresql", "POSTGRES", "redshift"} {
		b, err := New(ctx, provider, "from_credentials", Config{Host: "h"})
		if err != nil {
			t.Fatalf("New(%q): %v", provider, err)
		}
		closeBackend(t, b)
	}
	if _, err := New(ctx, "db2", "from_credentials", Config{}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("unknown provider err = %v; want core.ErrSQL", err)
	}
	if _, err := New(ctx, "postgres", "from_magic", Config{}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("unknown auth method err = %v; want core.ErrSQL", err)
	}
}

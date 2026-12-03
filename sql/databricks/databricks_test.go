package databricks

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
	cloudsql "github.com/LYZR-OSS/cloudrift-go/sql"
)

func TestDSN(t *testing.T) {
	dsn := DSN(cloudsql.Config{Host: "adb-1.azuredatabricks.net", HTTPPath: "/sql/1.0/warehouses/abc",
		Token: "dapi/+x", Catalog: "main", Schema: "sales",
		ConnectKwargs: map[string]string{"maxRows": "500", "ansi_mode": "true"}})
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pw, _ := u.User.Password()
	if u.Scheme != "https" || u.User.Username() != "token" || pw != "dapi/+x" {
		t.Fatalf("auth part of %q", dsn)
	}
	// Python: server_hostname is host when the port is 443; the driver's DSN
	// always carries the port.
	if u.Host != "adb-1.azuredatabricks.net:443" || u.Path != "/sql/1.0/warehouses/abc" {
		t.Fatalf("host/path = %s %s", u.Host, u.Path)
	}
	q := u.Query()
	if q.Get("catalog") != "main" || q.Get("schema") != "sales" || q.Get("maxRows") != "500" || q.Get("ansi_mode") != "true" {
		t.Fatalf("query = %v", q)
	}

	if got := DSN(cloudsql.Config{Host: "h", Port: 8443, HTTPPath: "/p", Token: "t"}); !strings.Contains(got, "@h:8443/p") {
		t.Fatalf("custom port: %q", got)
	}
}

func TestNewFromToken(t *testing.T) {
	b, err := NewFromToken(cloudsql.Config{Host: "adb-1.azuredatabricks.net", HTTPPath: "/sql/1.0/warehouses/abc",
		Token: "dapi123", Pool: true, PoolMaxSize: 3})
	if err != nil {
		t.Fatalf("NewFromToken: %v", err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	if b.Dialect() != "databricks" {
		t.Fatalf("Dialect = %q", b.Dialect())
	}
	if got := b.DB().Stats().MaxOpenConnections; got != 3 {
		t.Fatalf("MaxOpenConnections = %d; want 3", got)
	}
}

func TestNewValidation(t *testing.T) {
	ctx := context.Background()
	for _, cfg := range []cloudsql.Config{
		{HTTPPath: "/p", Token: "t"},
		{Host: "h", Token: "t"},
		{Host: "h", HTTPPath: "/p"},
	} {
		if _, err := New(ctx, "from_token", cfg); !errors.Is(err, core.ErrSQL) {
			t.Fatalf("%+v: err = %v; want core.ErrSQL", cfg, err)
		}
	}
	if _, err := New(ctx, "from_credentials", cloudsql.Config{Host: "h", HTTPPath: "/p", Token: "t"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("unknown auth method: err = %v", err)
	}
	// A driver-rejected parameter fails at construction without echoing the token.
	_, err := New(ctx, "from_token", cloudsql.Config{Host: "h", HTTPPath: "/p", Token: "dapiSECRET",
		ConnectKwargs: map[string]string{"maxRows": "lots"}})
	if !errors.Is(err, core.ErrSQL) || strings.Contains(err.Error(), "dapiSECRET") {
		t.Fatalf("err = %v; want core.ErrSQL without the token", err)
	}
}

func TestConnectFailureIsConnectionError(t *testing.T) {
	b, err := NewFromToken(cloudsql.Config{Host: "127.0.0.1", Port: 1, HTTPPath: "/p", Token: "dapiSECRET",
		ConnectTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = b.Connect(ctx)
	if !errors.Is(err, core.ErrSQLConnection) || strings.Contains(err.Error(), "dapiSECRET") {
		t.Fatalf("err = %v; want core.ErrSQLConnection without the token", err)
	}
	if b.HealthCheck(ctx) {
		t.Fatal("HealthCheck = true against a closed port")
	}
}

func TestRootFactoryPointsHere(t *testing.T) {
	_, err := cloudsql.New(context.Background(), "databricks", "from_token", cloudsql.Config{})
	if !errors.Is(err, core.ErrSQL) || !strings.Contains(err.Error(), "cloudrift-go/sql/databricks") {
		t.Fatalf("err = %v; want a pointer to this module", err)
	}
}

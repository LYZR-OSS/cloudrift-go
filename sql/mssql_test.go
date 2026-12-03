package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/microsoft/go-mssqldb/msdsn"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestMSSQLConnectionString(t *testing.T) {
	b, err := NewMSSQLFromCredentials(Config{Host: "x.database.windows.net", Port: 1433, Database: "app",
		Username: "sa", Password: "p;w\"d", ConnectKwargs: map[string]string{"app name": "svc"}})
	if err != nil {
		t.Fatalf("NewMSSQLFromCredentials: %v", err)
	}
	closeBackend(t, b)

	want := `SERVER=x.database.windows.net,1433;DATABASE=app;UID=sa;PWD="p;w""d";` +
		`Encrypt=yes;TrustServerCertificate=no;app name=svc;`
	if got := b.ConnectionString(); got != want {
		t.Fatalf("ConnectionString =\n %s\nwant\n %s", got, want)
	}

	// go-mssqldb reads it back field for field, including the quoted password.
	p, err := msdsn.Parse(b.ConnectionString())
	if err != nil {
		t.Fatalf("msdsn.Parse: %v", err)
	}
	if p.Host != "x.database.windows.net" || p.Port != 1433 || p.Database != "app" || p.User != "sa" ||
		p.Password != `p;w"d` || p.AppName != "svc" {
		t.Fatalf("parsed = host %s port %d db %s user %s app %s", p.Host, p.Port, p.Database, p.User, p.AppName)
	}
	if p.Encryption != msdsn.EncryptionRequired || p.TLSConfig == nil || p.TLSConfig.InsecureSkipVerify {
		t.Fatal("default must be Encrypt=yes with server certificate verification")
	}
	// The login timeout is not handed to go-mssqldb, whose "connection
	// timeout" is a per-packet read/write deadline.
	if p.ConnTimeout != 0 {
		t.Fatalf("ConnTimeout = %v; want 0", p.ConnTimeout)
	}
	if b.Dialect() != "mssql" {
		t.Fatalf("Dialect = %q", b.Dialect())
	}
}

func TestMSSQLServerWithoutPort(t *testing.T) {
	b, err := NewMSSQLFromCredentials(Config{Host: "sql.internal", Database: "d", Username: "u", Password: "p"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	p, _ := msdsn.Parse(b.ConnectionString())
	if b.server != "sql.internal" || p.Host != "sql.internal" {
		t.Fatalf("server = %q, host = %q", b.server, p.Host)
	}
}

func TestMSSQLKwargOverridesAnyCase(t *testing.T) {
	b, err := NewMSSQLFromCredentials(Config{Host: "h", Database: "d", Username: "u", Password: "p",
		ConnectKwargs: map[string]string{"encrypt": "no", "TRUSTSERVERCERTIFICATE": "yes", "connection timeout": "12"}})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	// The overrides replace the defaults instead of appearing twice.
	want := "SERVER=h;DATABASE=d;UID=u;PWD=p;Encrypt=no;TrustServerCertificate=yes;"
	if got := b.ConnectionString(); got != want {
		t.Fatalf("ConnectionString = %q; want %q", got, want)
	}
	if b.loginTimeout != 12*time.Second {
		t.Fatalf("loginTimeout = %v; want 12s", b.loginTimeout)
	}
}

func TestMSSQLLoginTimeout(t *testing.T) {
	b, _ := NewMSSQLFromCredentials(Config{Host: "h"})
	closeBackend(t, b)
	if b.loginTimeout != 30*time.Second {
		t.Fatalf("default loginTimeout = %v; want 30s (Python's Connection Timeout)", b.loginTimeout)
	}
	b2, _ := NewMSSQLFromCredentials(Config{Host: "h", ConnectTimeout: 5 * time.Second,
		ConnectKwargs: map[string]string{"Connection Timeout": "12"}})
	closeBackend(t, b2)
	if b2.loginTimeout != 5*time.Second {
		t.Fatalf("loginTimeout = %v; ConnectTimeout should win", b2.loginTimeout)
	}
	if _, err := NewMSSQLFromCredentials(Config{Host: "h", ConnectKwargs: map[string]string{"Connection Timeout": "soon"}}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

func TestMSSQLBackendDialTimeout(t *testing.T) {
	// The backend's connector gets the login timeout as its dial timeout.
	for _, tc := range []struct {
		name string
		cfg  Config
		want time.Duration
	}{
		{"default", Config{Host: "h"}, 30 * time.Second},
		{"ConnectTimeout", Config{Host: "h", ConnectTimeout: 45 * time.Second}, 45 * time.Second},
		{"Connection Timeout kwarg", Config{Host: "h", ConnectKwargs: map[string]string{"Connection Timeout": "40"}}, 40 * time.Second},
		{"explicit dial timeout wins", Config{Host: "h", ConnectTimeout: 45 * time.Second,
			ConnectKwargs: map[string]string{"Dial Timeout": "7"}}, 7 * time.Second},
		{"no login deadline keeps the driver default", Config{Host: "h",
			ConnectKwargs: map[string]string{"Connection Timeout": "0"}}, 15 * time.Second},
	} {
		b, err := NewMSSQLFromCredentials(tc.cfg)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		closeBackend(t, b)
		if b.dsn.DialTimeout != tc.want {
			t.Errorf("%s: DialTimeout = %v; want %v", tc.name, b.dsn.DialTimeout, tc.want)
		}
	}
}

func TestMSSQLLoginTimeoutCoversDial(t *testing.T) {
	// The driver's 15s dial default must not cut the 30s login timeout short.
	var dsn msdsn.Config
	applyLoginTimeout(&dsn, 30*time.Second, nil)
	if dsn.DialTimeout != 30*time.Second {
		t.Fatalf("DialTimeout = %v; want the login timeout", dsn.DialTimeout)
	}
	dsn = msdsn.Config{DialTimeout: 7 * time.Second}
	applyLoginTimeout(&dsn, 30*time.Second, map[string]string{"Dial Timeout": "7"})
	if dsn.DialTimeout != 7*time.Second {
		t.Fatalf("DialTimeout = %v; an explicit dial timeout should win", dsn.DialTimeout)
	}
}

// blockingConnector never connects until its context ends.
type blockingConnector struct{}

func (blockingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (blockingConnector) Driver() driver.Driver { return nil }

func TestLoginTimeoutConnector(t *testing.T) {
	c := loginTimeoutConnector{Connector: blockingConnector{}, timeout: 20 * time.Millisecond}
	start := time.Now()
	_, err := c.Connect(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("err = %v after %v; want a deadline after ~20ms", err, time.Since(start))
	}
}

func TestNewMSSQLAliases(t *testing.T) {
	ctx := context.Background()
	for _, p := range []string{"mssql", "azuresql", "sqlserver", "AzureSQL"} {
		b, err := New(ctx, p, "from_credentials", Config{Host: "h", Database: "d", Username: "u", Password: "p"})
		if err != nil {
			t.Fatalf("New(%q): %v", p, err)
		}
		closeBackend(t, b)
		if _, ok := b.(*MSSQLBackend); !ok {
			t.Fatalf("New(%q) = %T", p, b)
		}
	}
	// MSSQL has no from_url in Python.
	if _, err := New(ctx, "mssql", "from_url", Config{}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

func TestMSSQLPool(t *testing.T) {
	b, err := NewMSSQLFromCredentials(Config{Host: "h", Database: "d", Username: "u", Password: "p", Pool: true, PoolMaxSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if got := b.DB().Stats().MaxOpenConnections; got != 5 {
		t.Fatalf("MaxOpenConnections = %d; want 5", got)
	}
}

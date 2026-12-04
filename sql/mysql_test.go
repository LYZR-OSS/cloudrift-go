package sql

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestMySQLFromCredentials(t *testing.T) {
	cfg := Config{Host: "db.internal", Username: "app", Password: "p@ss;w", Database: "lyzr",
		ConnectKwargs: map[string]string{"charset": "utf8mb4", "parseTime": "true", "sql_mode": "ANSI"}, ConnectTimeout: 5 * time.Second}
	b, err := NewMySQLFromCredentials(cfg)
	if err != nil {
		t.Fatalf("NewMySQLFromCredentials: %v", err)
	}
	closeBackend(t, b)
	if b.Dialect() != "mysql" {
		t.Fatalf("Dialect = %q", b.Dialect())
	}

	mc, err := mysqlConfig(b.cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	if mc.Addr != "db.internal:3306" || mc.User != "app" || mc.Passwd != "p@ss;w" || mc.DBName != "lyzr" {
		t.Fatalf("config = addr %s user %s db %s", mc.Addr, mc.User, mc.DBName)
	}
	// Driver parameters land on their fields; other keys become session variables.
	if !mc.ParseTime || mc.Params["sql_mode"] != "ANSI" || !strings.Contains(mc.FormatDSN(), "charset=utf8mb4") {
		t.Fatalf("ConnectKwargs not applied: parseTime=%v params=%v", mc.ParseTime, mc.Params)
	}
	if mc.Timeout != 5*time.Second {
		t.Fatalf("Timeout = %v; want 5s", mc.Timeout)
	}
	// mysql-connector's default: TLS when the server offers it, unverified.
	if mc.TLSConfig != "preferred" {
		t.Fatalf("TLSConfig = %q; want preferred", mc.TLSConfig)
	}
	// Static credentials never enable the cleartext auth plugin.
	if mc.AllowCleartextPasswords {
		t.Fatal("cleartext passwords enabled for static credentials")
	}
}

func TestMySQLTLSOverride(t *testing.T) {
	mc, err := mysqlConfig(Config{Host: "h", Port: 3306, ConnectKwargs: map[string]string{"tls": "false"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	if mc.TLSConfig != "false" || mc.TLS != nil {
		t.Fatalf("TLSConfig = %q; want an explicit tls=false honoured", mc.TLSConfig)
	}
}

func TestMySQLVerifiedTLSChecksTheConfiguredHost(t *testing.T) {
	// Verified TLS must check the certificate against cfg.Host, for the token
	// default (tls=true) and for a caller-registered CA config.
	if err := mysql.RegisterTLSConfig("cloudrift-test-ca", &tls.Config{MinVersion: tls.VersionTLS12}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mysql.DeregisterTLSConfig("cloudrift-test-ca") })
	for _, tc := range []struct {
		host string
		tls  string
	}{
		{"db.example.com", ""},
		{"db.example.com", "true"},
		{"db.example.com", "cloudrift-test-ca"},
		{"2001:db8::7", "true"},
	} {
		mc, err := mysqlConfig(Config{Host: tc.host, Port: 3306, ConnectKwargs: map[string]string{"tls": tc.tls}}, true)
		if err != nil {
			t.Fatal(err)
		}
		if mc.TLS == nil || mc.TLS.InsecureSkipVerify || mc.TLS.ServerName != tc.host {
			t.Fatalf("host %q tls=%q: TLS = %+v; want ServerName %q, verified", tc.host, tc.tls, mc.TLS, tc.host)
		}
	}
}

func TestMySQLTokenAuthConfig(t *testing.T) {
	// The settings an IAM token needs: cleartext plugin, verified TLS, no static password.
	mc, err := mysqlConfig(Config{Host: "h", Port: 3306, Password: "ignored"}, true)
	if err != nil {
		t.Fatal(err)
	}
	if !mc.AllowCleartextPasswords || mc.TLSConfig != "true" || mc.Passwd != "" {
		t.Fatalf("token config: cleartext=%v tls=%q passwd set=%v", mc.AllowCleartextPasswords, mc.TLSConfig, mc.Passwd != "")
	}
}

func TestMySQLFromURL(t *testing.T) {
	b, err := NewMySQLFromURL(Config{URL: "mysql+aiomysql://u:p%40ss@DB/app"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.cfg.Host != "db" || b.cfg.Port != 3306 || b.cfg.Username != "u" || b.cfg.Password != "p@ss" || b.cfg.Database != "app" {
		t.Fatalf("cfg = %+v", b.cfg)
	}
	// Database may be omitted.
	b2, err := NewMySQLFromURL(Config{URL: "mysql://u@h"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b2)
	if b2.cfg.Database != "" {
		t.Fatalf("Database = %q; want empty", b2.cfg.Database)
	}
	if _, err := NewMySQLFromURL(Config{URL: "mysql://u:p@h:x/db"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

func TestMySQLURL(t *testing.T) {
	b, err := NewMySQLFromCredentials(Config{Host: "h", Username: "u", Password: "p@ss", Database: "d"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if got, _ := b.URL(""); got != "mysql://u:p%40ss@h:3306/d" {
		t.Fatalf("URL = %q", got)
	}
	if got, _ := b.URL("mysql+aiomysql"); got != "mysql+aiomysql://u:p%40ss@h:3306/d" {
		t.Fatalf("URL = %q", got)
	}
}

func TestNewMySQL(t *testing.T) {
	ctx := context.Background()
	for _, m := range []string{"from_credentials", "from_url"} {
		b, err := New(ctx, "MySQL", m, Config{Host: "h", URL: "mysql://u@h/d"})
		if err != nil {
			t.Fatalf("New(mysql, %s): %v", m, err)
		}
		closeBackend(t, b)
		if _, ok := b.(*MySQLBackend); !ok {
			t.Fatalf("New(mysql, %s) = %T", m, b)
		}
	}
	// MySQL has no Entra auth (Python's MySQLSQLBackend has none either).
	if _, err := New(ctx, "mysql", "from_entra_managed_identity", Config{}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

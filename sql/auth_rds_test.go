package sql

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// isolateAWS points the AWS default chain at static env credentials only.
func isolateAWS(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func TestRDSIAMTokenIsAPresignedConnectURL(t *testing.T) {
	isolateAWS(t)
	ctx := context.Background()
	token, err := rdsIAMToken(ctx, "db.cluster-x.us-east-1.rds.amazonaws.com", 5432, "svc", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	tok, err := token(ctx)
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	// host:port?Action=connect&DBUser=...&X-Amz-... — the AWS Go SDK's form;
	// boto3 writes "host:port/?..."; RDS accepts both.
	if !strings.HasPrefix(tok, "db.cluster-x.us-east-1.rds.amazonaws.com:5432?") {
		t.Fatalf("token = %q", tok)
	}
	q, err := url.ParseQuery(tok[strings.Index(tok, "?")+1:])
	if err != nil {
		t.Fatal(err)
	}
	if q.Get("Action") != "connect" || q.Get("DBUser") != "svc" || q.Get("X-Amz-Expires") != "900" ||
		!strings.Contains(q.Get("X-Amz-Credential"), "/us-east-1/rds-db/aws4_request") || q.Get("X-Amz-Signature") == "" {
		t.Fatalf("token query = %v", q)
	}
}

func TestRDSIAMRequiresRegion(t *testing.T) {
	if _, err := NewPostgresFromIAMAuth(context.Background(), Config{Host: "h", Username: "u"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
	if _, err := NewMySQLFromIAMAuth(context.Background(), Config{Host: "h", Username: "u"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

func TestPostgresIAMDefaults(t *testing.T) {
	isolateAWS(t)
	b, err := NewPostgresFromIAMAuth(context.Background(), Config{Host: "db.rds.amazonaws.com", Username: "svc",
		Database: "app", Region: "us-east-1", Password: "ignored"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	// Token auth verifies the server by default: sslmode=verify-full — TLS, no
	// plaintext fallback, certificate and hostname checked.
	cc := b.connConfig
	if cc.TLSConfig == nil || cc.TLSConfig.InsecureSkipVerify || cc.TLSConfig.ServerName == "" || len(cc.Fallbacks) != 0 {
		t.Fatal("sslmode should default to verify-full")
	}
	if cc.Password != "" || cc.Port != 5432 {
		t.Fatalf("password set=%v port=%d; want no static password, port 5432", cc.Password != "", cc.Port)
	}
	// A dynamic token cannot be embedded in a static URL.
	if _, err := b.URL(""); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("URL err = %v; want core.ErrSQLAuth", err)
	}
}

func TestPostgresIAMSSLModeCanBeOverridden(t *testing.T) {
	isolateAWS(t)
	b, err := NewPostgresFromIAMAuth(context.Background(), Config{Host: "h", Username: "u", Region: "us-east-1",
		ConnectKwargs: map[string]string{"sslmode": "verify-full"}})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.connConfig.TLSConfig == nil || b.connConfig.TLSConfig.InsecureSkipVerify {
		t.Fatal("sslmode=verify-full should verify the server")
	}
}

// Ports test_iam_pool_mints_fresh_token_per_connection.
func TestPostgresTokenPoolMintsFreshTokenPerConnection(t *testing.T) {
	n := 0
	token := func(context.Context) (string, error) { n++; return fmt.Sprintf("tok-%d", n), nil }
	b, err := newPostgres("postgresql", Config{Host: "db.cluster.us-east-1.rds.amazonaws.com", Username: "svc",
		Database: "app", PoolMinSize: 1, PoolMaxSize: 5,
		ConnectKwargs: map[string]string{"sslmode": "require"}}, token)
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)

	pc, err := b.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	if pc.ConnConfig.Password != "" {
		t.Fatal("pool config carries a static password; each connection must authenticate with its own token")
	}
	if pc.ConnConfig.Host != "db.cluster.us-east-1.rds.amazonaws.com" || pc.ConnConfig.User != "svc" {
		t.Fatalf("pool conn config = %s / %s", pc.ConnConfig.Host, pc.ConnConfig.User)
	}
	if pc.MinConns != 1 || pc.MaxConns != 5 {
		t.Fatalf("Min/MaxConns = %d/%d; want 1/5", pc.MinConns, pc.MaxConns)
	}
	if pc.BeforeConnect == nil {
		t.Fatal("no BeforeConnect hook for token auth")
	}
	var got []string
	for i := 0; i < 2; i++ {
		cc := pc.ConnConfig.Copy()
		if err := pc.BeforeConnect(context.Background(), cc); err != nil {
			t.Fatal(err)
		}
		got = append(got, cc.Password)
	}
	if got[0] != "tok-1" || got[1] != "tok-2" {
		t.Fatalf("passwords = %v; want a fresh token per connection", got)
	}
}

func TestPostgresTokenFailureIsAuthError(t *testing.T) {
	authErr := fmt.Errorf("%w: sts unavailable", core.ErrSQLAuth)
	b, err := newPostgres("postgresql", Config{Host: "127.0.0.1", Port: 1},
		func(context.Context) (string, error) { return "", authErr })
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	// The token is minted before dialling, so no server is needed.
	_, err = b.Connect(context.Background())
	if !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("Connect err = %v; want core.ErrSQLAuth", err)
	}
	if err := b.beforeConnect(context.Background(), &pgx.ConnConfig{}); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("beforeConnect err = %v", err)
	}
}

// Ports test_from_iam_auth_without_pool_unchanged.
func TestPostgresIAMWithoutPool(t *testing.T) {
	isolateAWS(t)
	b, err := NewPostgresFromIAMAuth(context.Background(), Config{Host: "h", Username: "u", Database: "d", Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.cfg.Pool || b.token == nil {
		t.Fatalf("pool=%v token=%v; want an unpooled token backend", b.cfg.Pool, b.token != nil)
	}
}

func TestMySQLIAM(t *testing.T) {
	isolateAWS(t)
	ctx := context.Background()
	b, err := New(ctx, "mysql", "from_iam_auth", Config{Host: "db.rds.amazonaws.com", Username: "svc", Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	mb := b.(*MySQLBackend)
	if mb.token == nil || mb.cfg.Port != 3306 {
		t.Fatalf("token=%v port=%d", mb.token != nil, mb.cfg.Port)
	}
	if _, err := mb.URL(""); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("URL err = %v; want core.ErrSQLAuth", err)
	}
	// The GCP-style guard Python tests for: the AWS path must not disturb static auth.
	s, _ := NewMySQLFromCredentials(Config{Host: "h", Password: "pw"})
	closeBackend(t, s)
	if s.token != nil {
		t.Fatal("static credentials must mint no token")
	}
}

func TestNewIAMDispatch(t *testing.T) {
	isolateAWS(t)
	ctx := context.Background()
	for _, p := range []string{"postgres", "postgresql", "redshift"} {
		b, err := New(ctx, p, "from_iam_auth", Config{Host: "h", Username: "u", Region: "us-east-1"})
		if err != nil {
			t.Fatalf("New(%q, from_iam_auth): %v", p, err)
		}
		closeBackend(t, b)
		if b.(*PostgresBackend).token == nil {
			t.Fatalf("New(%q, from_iam_auth) has no token source", p)
		}
	}
	if _, err := New(ctx, "mssql", "from_iam_auth", Config{Region: "us-east-1"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("mssql has no from_iam_auth: err = %v", err)
	}
}

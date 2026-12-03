package sql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/microsoft/go-mssqldb/msdsn"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// fakeCredential records the scopes asked for and hands out numbered tokens.
type fakeCredential struct {
	mu     sync.Mutex
	scopes []string
	n      int
	err    error
}

func (f *fakeCredential) GetToken(_ context.Context, o policy.TokenRequestOptions) (azcore.AccessToken, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scopes = append(f.scopes, strings.Join(o.Scopes, " "))
	if f.err != nil {
		return azcore.AccessToken{}, f.err
	}
	f.n++
	return azcore.AccessToken{Token: fmt.Sprintf("entra-%d", f.n), ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestPostgresEntra(t *testing.T) {
	cred := &fakeCredential{}
	b, err := newPostgresEntra("postgresql", Config{Host: "x.postgres.database.azure.com", Username: "svc-identity",
		Database: "app", Pool: true, PoolMaxSize: 3}, cred)
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)

	// Token auth verifies the server by default: sslmode=verify-full.
	tc := b.connConfig.TLSConfig
	if tc == nil || tc.InsecureSkipVerify || tc.ServerName != "x.postgres.database.azure.com" ||
		len(b.connConfig.Fallbacks) != 0 || b.connConfig.Password != "" {
		t.Fatal("want sslmode=verify-full and no static password")
	}
	// Pooling works with Entra on PostgreSQL (Python pool=True), each
	// physical connection asking for a token — the inference-svc pattern.
	pc, err := b.PoolConfig()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		cc := pc.ConnConfig.Copy()
		if err := pc.BeforeConnect(context.Background(), cc); err != nil {
			t.Fatal(err)
		}
		if cc.Password != fmt.Sprintf("entra-%d", i) {
			t.Fatalf("password = %q; want entra-%d", cc.Password, i)
		}
	}
	if cred.scopes[0] != "https://ossrdbms-aad.database.windows.net/.default" {
		t.Fatalf("scope = %q", cred.scopes[0])
	}
	if _, err := b.URL(""); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("URL err = %v; want core.ErrSQLAuth", err)
	}
}

func TestPostgresEntraTokenFailure(t *testing.T) {
	cred := &fakeCredential{err: errors.New("IMDS unreachable")}
	b, err := newPostgresEntra("postgresql", Config{Host: "127.0.0.1", Port: 1, Username: "u"}, cred)
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	_, err = b.Connect(context.Background())
	if !errors.Is(err, core.ErrSQLAuth) || !strings.Contains(err.Error(), "Entra token for PostgreSQL") {
		t.Fatalf("err = %v; want core.ErrSQLAuth", err)
	}
}

func TestNewPostgresEntraManagedIdentity(t *testing.T) {
	// The real credential chain builds offline; tokens are only requested on connect.
	b, err := New(context.Background(), "postgres", "from_entra_managed_identity",
		Config{Host: "x.postgres.database.azure.com", Username: "u", ClientID: "00000000-0000-0000-0000-000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.(*PostgresBackend).token == nil {
		t.Fatal("no token source")
	}
	b2, err := NewPostgresFromEntraManagedIdentity(Config{Host: "h", ConnectKwargs: map[string]string{"sslmode": "require"}})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b2)
	if b2.connConfig.TLSConfig == nil || !b2.connConfig.TLSConfig.InsecureSkipVerify {
		t.Fatal("an explicit sslmode should win over the verify-full default")
	}
}

func TestMSSQLEntraConnectionStringHasNoCredentials(t *testing.T) {
	b, err := newMSSQLEntra(Config{Host: "x.database.windows.net", Database: "app", Username: "ignored", Password: "ignored"},
		&fakeCredential{})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	want := "SERVER=x.database.windows.net;DATABASE=app;Encrypt=yes;TrustServerCertificate=no;"
	if got := b.ConnectionString(); got != want {
		t.Fatalf("ConnectionString = %q; want %q", got, want)
	}
	p, _ := msdsn.Parse(b.ConnectionString())
	if p.User != "" || p.Password != "" {
		t.Fatal("token auth must not send UID/PWD")
	}
}

func TestMSSQLEntraTokenScopeAndFreshness(t *testing.T) {
	cred := &fakeCredential{}
	token := entraToken(cred, entraSQLScope, "MS SQL")
	for i := 1; i <= 2; i++ {
		tok, err := token(context.Background())
		if err != nil || tok != fmt.Sprintf("entra-%d", i) {
			t.Fatalf("token %d = %q, %v", i, tok, err)
		}
	}
	if cred.scopes[0] != "https://database.windows.net/.default" {
		t.Fatalf("scope = %q", cred.scopes[0])
	}
}

func TestMSSQLEntraRejectsPool(t *testing.T) {
	_, err := newMSSQLEntra(Config{Host: "h", Database: "d", Pool: true}, &fakeCredential{})
	if !errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("err = %v; want core.ErrSQLConnection (Python forbids pooling with Entra)", err)
	}
}

func TestNewMSSQLEntraDispatch(t *testing.T) {
	ctx := context.Background()
	b, err := New(ctx, "azuresql", "from_entra_service_principal", Config{Host: "x.database.windows.net", Database: "app",
		TenantID: "00000000-0000-0000-0000-000000000001", ClientID: "00000000-0000-0000-0000-000000000002", ClientSecret: "s"})
	if err != nil {
		t.Fatalf("service principal: %v", err)
	}
	closeBackend(t, b)
	if b.(*MSSQLBackend).token == nil {
		t.Fatal("service principal has no token source")
	}
	b2, err := New(ctx, "mssql", "from_entra_managed_identity", Config{Host: "x.database.windows.net", Database: "app"})
	if err != nil {
		t.Fatalf("managed identity: %v", err)
	}
	closeBackend(t, b2)

	// An invalid tenant ID fails when the credential is built.
	if _, err := NewMSSQLFromEntraServicePrincipal(Config{Host: "h", TenantID: "not a tenant!", ClientID: "c", ClientSecret: "s"}); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("err = %v; want core.ErrSQLAuth", err)
	}
	// MySQL has no Entra method (none in Python either).
	if _, err := New(ctx, "mysql", "from_entra_managed_identity", Config{}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

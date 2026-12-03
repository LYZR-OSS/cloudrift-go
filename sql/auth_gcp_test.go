package sql

// Ports tests/test_sql_gcp_iam.py: the Cloud SQL access token replaces the
// password; the credential is built once and its token refreshed only when
// expired; the token and scope reach the driver.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/oauth2"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

const gcpHost = "10.20.0.5"

// fakeTokenSource counts refreshes and hands out numbered tokens.
type fakeTokenSource struct {
	mu      sync.Mutex
	calls   int
	expires time.Duration
	err     error
}

func (f *fakeTokenSource) Token() (*oauth2.Token, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	f.calls++
	return &oauth2.Token{AccessToken: fmt.Sprintf("ya29.token-%d", f.calls), Expiry: time.Now().Add(f.expires)}, nil
}

// stubGCP replaces the credential builder, recording each build's identity.
func stubGCP(t *testing.T, src oauth2.TokenSource) *[]gcpIdentity {
	t.Helper()
	var builds []gcpIdentity
	orig := buildCloudSQLTokenSource
	buildCloudSQLTokenSource = func(id gcpIdentity) (oauth2.TokenSource, error) {
		builds = append(builds, id)
		return src, nil
	}
	t.Cleanup(func() { buildCloudSQLTokenSource = orig })
	return &builds
}

func TestCloudSQLLoginScope(t *testing.T) {
	// cloud-platform is rejected at login — only sqlservice.login works.
	if !strings.HasSuffix(cloudSQLLoginScope, "/auth/sqlservice.login") {
		t.Fatalf("scope = %q", cloudSQLLoginScope)
	}
}

func TestCloudSQLMetadataSourceBuildsOffline(t *testing.T) {
	// PreferMetadata goes straight to the metadata server and needs no ADC;
	// building the source makes no network call.
	ts, err := buildCloudSQLTokenSource(gcpIdentity{preferMetadata: true})
	if err != nil || ts == nil {
		t.Fatalf("metadata token source: %v", err)
	}
}

func TestCloudSQLServiceAccountJSONIsParsed(t *testing.T) {
	if _, err := buildCloudSQLTokenSource(gcpIdentity{json: `{"type":"authorized_user"}`}); err == nil {
		t.Fatal("a non-service-account JSON must be rejected")
	}
	if _, err := buildCloudSQLTokenSource(gcpIdentity{file: t.TempDir() + "/missing.json"}); err == nil {
		t.Fatal("a missing key file must fail")
	}
}

func TestCloudSQLTokenRefreshesOnlyWhenExpired(t *testing.T) {
	src := &fakeTokenSource{expires: time.Hour}
	builds := stubGCP(t, src)
	token, err := cloudSQLIAMToken(gcpIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := token(context.Background())
	second, _ := token(context.Background())
	// A still-valid token must not trigger another OAuth round trip.
	if first != "ya29.token-1" || second != "ya29.token-1" || src.calls != 1 {
		t.Fatalf("tokens %q, %q after %d refreshes; want one refresh", first, second, src.calls)
	}
	// The credential is built once, not per connection.
	if len(*builds) != 1 {
		t.Fatalf("built %d times; want 1", len(*builds))
	}
}

func TestCloudSQLMintsFreshTokenOnceExpired(t *testing.T) {
	src := &fakeTokenSource{expires: 0} // already expired when issued
	stubGCP(t, src)
	token, _ := cloudSQLIAMToken(gcpIdentity{})
	first, _ := token(context.Background())
	second, _ := token(context.Background())
	if first != "ya29.token-1" || second != "ya29.token-2" {
		t.Fatalf("tokens = %q, %q; want a refresh per expired token", first, second)
	}
}

func TestCloudSQLRefreshFailureIsAuthError(t *testing.T) {
	stubGCP(t, &fakeTokenSource{err: errors.New("no metadata server")})
	token, _ := cloudSQLIAMToken(gcpIdentity{})
	_, err := token(context.Background())
	if !errors.Is(err, core.ErrSQLAuth) || !strings.Contains(err.Error(), "Cloud SQL IAM access token") {
		t.Fatalf("err = %v; want core.ErrSQLAuth", err)
	}
}

func TestCloudSQLBuildFailureIsRetried(t *testing.T) {
	calls := 0
	orig := buildCloudSQLTokenSource
	buildCloudSQLTokenSource = func(gcpIdentity) (oauth2.TokenSource, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("ADC not found")
		}
		return &fakeTokenSource{expires: time.Hour}, nil
	}
	t.Cleanup(func() { buildCloudSQLTokenSource = orig })

	token, _ := cloudSQLIAMToken(gcpIdentity{})
	if _, err := token(context.Background()); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("first err = %v; want core.ErrSQLAuth", err)
	}
	if tok, err := token(context.Background()); err != nil || tok == "" {
		t.Fatalf("second attempt = %q, %v; a failed build must not be cached", tok, err)
	}
}

func TestCloudSQLIdentityConflicts(t *testing.T) {
	for _, id := range []gcpIdentity{
		{file: "/sa.json", json: "{}"},
		{file: "/sa.json", preferMetadata: true},
		{json: "{}", preferMetadata: true},
	} {
		if _, err := cloudSQLIAMToken(id); !errors.Is(err, core.ErrSQL) {
			t.Fatalf("%+v: err = %v; want core.ErrSQL", id, err)
		}
	}
	if _, err := NewPostgresFromGCPIAMAuth(Config{Host: gcpHost, ServiceAccountFile: "/a", ServiceAccountJSON: "{}"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("err = %v; want core.ErrSQL", err)
	}
}

// --- PostgreSQL ---

func TestPostgresGCPIAMRequiresTLSByDefault(t *testing.T) {
	stubGCP(t, &fakeTokenSource{expires: time.Hour})
	b, err := NewPostgresFromGCPIAMAuth(Config{Host: gcpHost, Username: "sa@p.iam", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	cc := b.connConfig
	if cc.TLSConfig == nil || cc.TLSConfig.InsecureSkipVerify || len(cc.Fallbacks) != 0 || cc.Port != 5432 || b.token == nil {
		t.Fatalf("want sslmode=verify-full, port 5432, token auth; got port %d", cc.Port)
	}
}

func TestPostgresGCPIAMSSLModeCanBeOverridden(t *testing.T) {
	stubGCP(t, &fakeTokenSource{expires: time.Hour})
	b, err := NewPostgresFromGCPIAMAuth(Config{Host: gcpHost, Username: "sa@p.iam", Database: "app",
		ConnectKwargs: map[string]string{"sslmode": "verify-full"}})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.connConfig.TLSConfig == nil || b.connConfig.TLSConfig.InsecureSkipVerify {
		t.Fatal("sslmode=verify-full should verify the server")
	}
}

func TestPostgresGCPIAMTokenReachesTheDriver(t *testing.T) {
	builds := stubGCP(t, &fakeTokenSource{expires: time.Hour})
	b, err := NewPostgresFromGCPIAMAuth(Config{Host: gcpHost, Username: "sa@p.iam", Database: "app",
		ServiceAccountFile: "/tmp/sa.json"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	// Building the backend builds no credential: that happens on first use.
	if len(*builds) != 0 {
		t.Fatal("credential built eagerly")
	}
	cc := b.connConfig.Copy()
	if err := b.beforeConnect(context.Background(), cc); err != nil {
		t.Fatal(err)
	}
	if cc.Password != "ya29.token-1" || cc.User != "sa@p.iam" {
		t.Fatalf("password=%q user=%q", cc.Password, cc.User)
	}
	// Forwards the identity options.
	if (*builds)[0].file != "/tmp/sa.json" {
		t.Fatalf("identity = %+v", (*builds)[0])
	}
	// Cached across connects.
	_ = b.beforeConnect(context.Background(), &pgx.ConnConfig{})
	if len(*builds) != 1 {
		t.Fatalf("built %d times; want 1", len(*builds))
	}
}

func TestPostgresGCPIAMURLUnavailable(t *testing.T) {
	stubGCP(t, &fakeTokenSource{expires: time.Hour})
	b, _ := NewPostgresFromGCPIAMAuth(Config{Host: gcpHost, Username: "sa@p.iam", Database: "app"})
	closeBackend(t, b)
	if _, err := b.URL(""); !errors.Is(err, core.ErrSQLAuth) || !strings.Contains(err.Error(), "dynamic") {
		t.Fatalf("err = %v; want core.ErrSQLAuth", err)
	}
	s, _ := NewPostgresFromCredentials(Config{Host: gcpHost, Username: "u", Password: "pw", Database: "app"})
	closeBackend(t, s)
	if u, _ := s.URL("postgresql+psycopg"); !strings.HasPrefix(u, "postgresql+psycopg://u:pw@") {
		t.Fatalf("URL = %q", u)
	}
}

func TestStaticCredentialsMintNoGCPToken(t *testing.T) {
	builds := stubGCP(t, &fakeTokenSource{expires: time.Hour})
	pg, _ := NewPostgresFromCredentials(Config{Host: gcpHost, Username: "u", Password: "pw", Database: "app"})
	closeBackend(t, pg)
	my, _ := NewMySQLFromCredentials(Config{Host: gcpHost, Username: "u", Password: "pw", Database: "app"})
	closeBackend(t, my)
	if pg.token != nil || my.token != nil || len(*builds) != 0 {
		t.Fatal("static credentials must not mint a token")
	}
}

// --- MySQL ---

func TestMySQLGCPIAMDefaults(t *testing.T) {
	stubGCP(t, &fakeTokenSource{expires: time.Hour})
	b, err := NewMySQLFromGCPIAMAuth(Config{Host: gcpHost, Username: "sa-name", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	// Usernames pass through untouched (GCP uses the SA local part for MySQL).
	if b.cfg.Port != 3306 || b.cfg.Username != "sa-name" || b.token == nil {
		t.Fatalf("port=%d user=%q", b.cfg.Port, b.cfg.Username)
	}
	mc, _ := mysqlConfig(b.cfg, true)
	if mc.TLSConfig != "true" || !mc.AllowCleartextPasswords {
		t.Fatalf("tls=%q cleartext=%v; want verified TLS", mc.TLSConfig, mc.AllowCleartextPasswords)
	}
	tok, err := b.token(context.Background())
	if err != nil || tok != "ya29.token-1" {
		t.Fatalf("token = %q, %v", tok, err)
	}
	if _, err := b.URL(""); !errors.Is(err, core.ErrSQLAuth) {
		t.Fatalf("URL err = %v", err)
	}
}

func TestMySQLGCPIAMTLSCanBeDisabledDeliberately(t *testing.T) {
	mc, err := mysqlConfig(Config{Host: gcpHost, Port: 3306, ConnectKwargs: map[string]string{"tls": "false"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	if mc.TLSConfig != "false" {
		t.Fatalf("tls = %q; an explicit opt-out must be honoured", mc.TLSConfig)
	}
}

// --- Factory reachability ---

func TestNewGCPIAMDispatch(t *testing.T) {
	stubGCP(t, &fakeTokenSource{expires: time.Hour})
	ctx := context.Background()
	for _, p := range []string{"postgres", "postgresql"} {
		b, err := New(ctx, p, "from_gcp_iam_auth", Config{Host: gcpHost, Username: "sa@p.iam", Database: "app"})
		if err != nil {
			t.Fatalf("New(%q): %v", p, err)
		}
		closeBackend(t, b)
		if b.(*PostgresBackend).token == nil {
			t.Fatalf("New(%q) has no token", p)
		}
	}
	b, err := New(ctx, "mysql", "from_gcp_iam_auth", Config{Host: gcpHost, Username: "sa-name", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	if b.(*MySQLBackend).token == nil {
		t.Fatal("mysql has no token")
	}
}

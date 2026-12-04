package sql

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// PostgresBackend is the backend for PostgreSQL and wire-compatible engines
// (Amazon Redshift), on the pgx driver. Python's PostgresSQLBackend and
// RedshiftSQLBackend, on psycopg.
//
// Besides the database/sql handle from DB, it offers pgx's native pool —
// PoolConfig and Pool — which authenticates each new physical connection the
// same way, so token auth keeps working for the life of the pool.
//
// Construct with one of:
//   - NewPostgresFromCredentials — static username/password
//   - NewPostgresFromURL         — postgresql://user:pass@host:5432/db
//   - NewPostgresFromIAMAuth     — AWS RDS/Aurora IAM token per connection
//   - NewPostgresFromEntraManagedIdentity — Azure Entra token per connection
//   - NewPostgresFromGCPIAMAuth  — Cloud SQL / AlloyDB IAM token
//
// Redshift is reached through New(ctx, "redshift", ...), which defaults
// client_encoding to utf8 for from_credentials and from_url.
type PostgresBackend struct {
	*dbBackend
	cfg        Config
	connConfig *pgx.ConnConfig // without a password when token is set
	token      tokenFunc       // nil for static credentials

	poolMu     sync.Mutex
	pool       *pgxpool.Pool
	poolClosed bool // set by Close; Pool then refuses to build a new pool
}

var _ Backend = (*PostgresBackend)(nil)

const postgresDefaultPort = 5432

// tokenFunc mints a short-lived database password: an RDS IAM token, an
// Entra access token, or a Cloud SQL IAM access token. Errors it returns
// wrap core.ErrSQLAuth.
type tokenFunc func(ctx context.Context) (string, error)

// NewPostgresFromCredentials authenticates with a static username and
// password. cfg.Port defaults to 5432. cfg.ConnectKwargs are libpq
// connection parameters (sslmode, sslrootcert, application_name, ...);
// cfg.ConnectTimeout becomes connect_timeout.
func NewPostgresFromCredentials(cfg Config) (*PostgresBackend, error) {
	return newPostgres("postgresql", cfg, nil)
}

// NewPostgresFromURL authenticates from cfg.URL, e.g.
// postgresql://user:pass@host:5432/db. The scheme and any query string are
// ignored, as in Python; pass libpq parameters through cfg.ConnectKwargs.
func NewPostgresFromURL(cfg Config) (*PostgresBackend, error) {
	return newPostgresFromURL("postgresql", cfg)
}

// tokenSSLMode is the default sslmode for token auth (IAM, Entra, Cloud SQL).
// The token is a working credential, so it goes only to a server whose
// certificate and hostname verify. Python defaults to "require", which
// encrypts without verifying; a caller can still choose that, or any other
// mode, through cfg.ConnectKwargs["sslmode"].
const tokenSSLMode = "verify-full"

// NewPostgresFromIAMAuth authenticates to AWS RDS/Aurora PostgreSQL with an
// IAM auth token, minted for every new physical connection and used in place
// of a password. cfg.Username is the database user granted rds_iam;
// cfg.Region is required. sslmode defaults to "verify-full" (see
// tokenSSLMode); RDS certificates chain to the RDS CA bundle, which is not in
// the system trust store, so pass its path as cfg.ConnectKwargs["sslrootcert"].
// cfg.Pool and the pgx Pool work as with static credentials; each pooled
// connection mints its own token.
func NewPostgresFromIAMAuth(ctx context.Context, cfg Config) (*PostgresBackend, error) {
	return newPostgresIAM(ctx, "postgresql", cfg)
}

func newPostgresIAM(ctx context.Context, dialect string, cfg Config) (*PostgresBackend, error) {
	cfg.Port = portOrDefault(cfg.Port, postgresDefaultPort)
	token, err := rdsIAMToken(ctx, cfg.Host, cfg.Port, cfg.Username, cfg.Region)
	if err != nil {
		return nil, err
	}
	cfg.ConnectKwargs = withDefault(cfg.ConnectKwargs, "sslmode", tokenSSLMode)
	return newPostgres(dialect, cfg, token)
}

// NewPostgresFromEntraManagedIdentity authenticates to Azure Database for
// PostgreSQL with a Microsoft Entra access token, used in place of a password
// on every new physical connection. cfg.Username is the Entra principal's
// role name on the server. cfg.ClientID selects a user-assigned managed
// identity; empty means the system-assigned one. sslmode defaults to
// "verify-full" (see tokenSSLMode); Azure's server certificates chain to
// public roots, so the system trust store verifies them.
//
// The identity resolves through core.NewAzureCredential — workload identity,
// then managed identity, then the Azure CLI — so the same code runs on AKS
// with workload identity, on a VM or Container App, and on a laptop. Python
// uses ManagedIdentityCredential(client_id), or DefaultAzureCredential without
// one; ManagedIdentityCredential cannot read a workload-identity token file.
func NewPostgresFromEntraManagedIdentity(cfg Config) (*PostgresBackend, error) {
	return newPostgresEntraMI("postgresql", cfg)
}

func newPostgresEntraMI(dialect string, cfg Config) (*PostgresBackend, error) {
	cred, err := core.NewAzureCredential(cfg.ClientID)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to build the Azure credential for PostgreSQL: %w", core.ErrSQLAuth, err)
	}
	return newPostgresEntra(dialect, cfg, cred)
}

func newPostgresEntra(dialect string, cfg Config, cred azcore.TokenCredential) (*PostgresBackend, error) {
	cfg.ConnectKwargs = withDefault(cfg.ConnectKwargs, "sslmode", tokenSSLMode)
	return newPostgres(dialect, cfg, entraToken(cred, entraOSSRDBMSScope, "PostgreSQL"))
}

// NewPostgresFromGCPIAMAuth authenticates to Cloud SQL or AlloyDB for
// PostgreSQL with an IAM access token in place of a password. No database
// password is stored. The instance needs IAM database authentication on, and
// the principal added as a database user with roles/cloudsql.instanceUser.
//
// cfg.Username is the principal's database username, which GCP derives per
// engine: for PostgreSQL a service-account email without the
// ".gserviceaccount.com" suffix (sa@project.iam), or a person's full email.
// It is passed through untouched — use what the instance's user list shows.
//
// The identity is cfg.ServiceAccountJSON, cfg.ServiceAccountFile,
// cfg.PreferMetadata (the metadata server only), or Application Default
// Credentials. It is built on first use and its token refreshed only when
// expired. cfg.Port defaults to 5432. sslmode defaults to "verify-full" (see
// tokenSSLMode). Cloud SQL's per-instance server CA is not in the system
// trust store and its certificates do not name the instance IP, so pass
// cfg.ConnectKwargs{"sslmode": "verify-ca", "sslrootcert": <server CA>}.
//
// Python's from_gcp_iam_auth takes no pool arguments, though its pool code
// handles GCP tokens; here cfg.Pool and the pgx Pool work as for the other
// auth methods.
func NewPostgresFromGCPIAMAuth(cfg Config) (*PostgresBackend, error) {
	return newPostgresGCP("postgresql", cfg)
}

func newPostgresGCP(dialect string, cfg Config) (*PostgresBackend, error) {
	token, err := cloudSQLIAMToken(cfg.gcpIdentity())
	if err != nil {
		return nil, err
	}
	cfg.ConnectKwargs = withDefault(cfg.ConnectKwargs, "sslmode", tokenSSLMode)
	return newPostgres(dialect, cfg, token)
}

func newPostgresFromURL(dialect string, cfg Config) (*PostgresBackend, error) {
	p, err := ParseURL(cfg.URL, postgresDefaultPort)
	if err != nil {
		return nil, err
	}
	cfg.Host, cfg.Port, cfg.Username, cfg.Password, cfg.Database = p.Host, p.Port, p.Username, p.Password, p.Database
	return newRedshiftAware(dialect, cfg)
}

// newRedshiftAware applies Redshift's from_credentials default (a UTF-8
// client encoding) before building the backend.
func newRedshiftAware(dialect string, cfg Config) (*PostgresBackend, error) {
	if dialect == "redshift" {
		cfg.ConnectKwargs = withDefault(cfg.ConnectKwargs, "client_encoding", "utf8")
	}
	return newPostgres(dialect, cfg, nil)
}

func newPostgres(dialect string, cfg Config, token tokenFunc) (*PostgresBackend, error) {
	cfg.Port = portOrDefault(cfg.Port, postgresDefaultPort)
	cc, err := pgx.ParseConfig(postgresDSN(cfg))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid PostgreSQL configuration: %w", core.ErrSQL, err)
	}
	if token == nil {
		cc.Password = cfg.Password
	}
	b := &PostgresBackend{cfg: cfg, connConfig: cc, token: token}

	var opts []stdlib.OptionOpenDB
	if token != nil {
		opts = append(opts, stdlib.OptionBeforeConnect(b.beforeConnect))
	}
	target := fmt.Sprintf("%s at %s:%d", postgresEngineName(dialect), cfg.Host, cfg.Port)
	b.dbBackend = newDBBackend(dialect, target, stdlib.GetConnector(*cc, opts...), cfg)
	b.onClose = append(b.onClose, b.closePool)
	return b, nil
}

func postgresEngineName(dialect string) string {
	if dialect == "redshift" {
		return "Redshift"
	}
	return "PostgreSQL"
}

// postgresDSN renders a libpq keyword/value connection string. ConnectKwargs
// come first so the explicit fields win (libpq keeps the last duplicate).
// The password is never rendered: it is set on the parsed config, or minted
// per connection for token auth.
func postgresDSN(cfg Config) string {
	var parts []string
	keys := make([]string, 0, len(cfg.ConnectKwargs))
	for k := range cfg.ConnectKwargs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if k == "password" {
			continue
		}
		parts = append(parts, k+"="+libpqQuote(cfg.ConnectKwargs[k]))
	}
	if cfg.ConnectTimeout > 0 {
		parts = append(parts, "connect_timeout="+strconv.Itoa(timeoutSeconds(cfg.ConnectTimeout)))
	}
	for _, kv := range [][2]string{
		{"host", cfg.Host},
		{"port", strconv.Itoa(cfg.Port)},
		{"user", cfg.Username},
		{"dbname", cfg.Database},
	} {
		if kv[1] != "" {
			parts = append(parts, kv[0]+"="+libpqQuote(kv[1]))
		}
	}
	return strings.Join(parts, " ")
}

// libpqQuote single-quotes a libpq connection-string value.
func libpqQuote(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `'`, `\'`)
	return "'" + v + "'"
}

// beforeConnect sets a freshly minted token as the password of each new
// physical connection — Python's _TokenConnection.connect.
func (b *PostgresBackend) beforeConnect(ctx context.Context, cc *pgx.ConnConfig) error {
	tok, err := b.token(ctx)
	if err != nil {
		return err
	}
	cc.Password = tok
	return nil
}

// PoolConfig returns a pgx pool configuration for this backend: the same
// connection settings, MinConns/MaxConns from cfg.PoolMinSize/PoolMaxSize,
// and, for token auth, a BeforeConnect hook that mints a fresh token per
// physical connection. Customise it (tracer, lifetimes) and pass it to
// pgxpool.NewWithConfig; the caller owns that pool.
func (b *PostgresBackend) PoolConfig() (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, fmt.Errorf("%w: invalid PostgreSQL pool configuration: %w", core.ErrSQL, err)
	}
	pc.ConnConfig = b.connConfig.Copy()
	pc.MaxConns = int32(b.cfg.poolMaxSize())
	pc.MinConns = int32(b.cfg.PoolMinSize)
	if b.token != nil {
		pc.BeforeConnect = b.beforeConnect
	}
	return pc, nil
}

// Pool returns the backend's pgx pool, creating it on first use (Python's
// _ensure_pool). Close closes it.
func (b *PostgresBackend) Pool(ctx context.Context) (*pgxpool.Pool, error) {
	b.poolMu.Lock()
	defer b.poolMu.Unlock()
	if b.poolClosed {
		return nil, fmt.Errorf("%w: the backend is closed", core.ErrSQLConnection)
	}
	if b.pool != nil {
		return b.pool, nil
	}
	pc, err := b.PoolConfig()
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, b.connectError(err)
	}
	b.pool = pool
	return pool, nil
}

func (b *PostgresBackend) closePool() {
	b.poolMu.Lock()
	defer b.poolMu.Unlock()
	b.poolClosed = true
	if b.pool != nil {
		b.pool.Close()
		b.pool = nil
	}
}

// URL returns a connection URL for this backend (Python's sqlalchemy_url).
// scheme defaults to "postgresql", which pgx and libpq accept. Connection
// parameters are not included, as in Python. Token auth has no URL — the
// password is minted per connection — and returns core.ErrSQLAuth.
func (b *PostgresBackend) URL(scheme string) (string, error) {
	if b.token != nil {
		return "", fmt.Errorf("%w: URL is unavailable for token auth (IAM/Entra/GCP tokens are dynamic); "+
			"use DB, Pool, or PoolConfig, which mint a fresh token per connection", core.ErrSQLAuth)
	}
	if scheme == "" {
		scheme = "postgresql"
	}
	return BuildURL(scheme, URLParts{
		Host: b.cfg.Host, Port: b.cfg.Port, Username: b.cfg.Username,
		Password: b.cfg.Password, Database: b.cfg.Database,
	}), nil
}

// timeoutSeconds converts a timeout to the whole seconds that driver
// parameters take (Python's int(timeout)), rounding a sub-second timeout up to
// 1: for libpq and ODBC, 0 means "wait forever".
func timeoutSeconds(d time.Duration) int {
	if s := int(d.Seconds()); s > 0 {
		return s
	}
	return 1
}

func portOrDefault(port, def int) int {
	if port != 0 {
		return port
	}
	return def
}

// withDefault returns a copy of m with key set to value unless m has it.
func withDefault(m map[string]string, key, value string) map[string]string {
	out := make(map[string]string, len(m)+1)
	for k, v := range m {
		out[k] = v
	}
	if _, ok := out[key]; !ok {
		out[key] = value
	}
	return out
}

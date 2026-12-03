// Package sql is a connection and authentication factory for relational
// databases across clouds: static credentials, AWS RDS/Aurora IAM tokens,
// Azure Entra tokens, and GCP Cloud SQL IAM tokens.
//
// It abstracts how a service connects and authenticates, not how it queries.
// A Backend hands back native Go handles — a database/sql *sql.DB for every
// engine, plus a *pgxpool.Pool for PostgreSQL — and the caller uses the
// driver's own API for queries, transactions, and dialect-specific SQL.
//
//	b, err := sql.New(ctx, "postgres", "from_credentials", sql.Config{
//	    Host: "db", Port: 5432, Username: "u", Password: "p", Database: "app", Pool: true})
//	rows, err := b.DB().QueryContext(ctx, "SELECT 1")
//
// Token auth (IAM, Entra, Cloud SQL IAM) authenticates every new physical
// connection with a fresh short-lived token, so neither the caller nor the
// pool ever holds an expired one. That is the Go equivalent of the Python
// library's "a fresh token per connect()" contract.
//
// The package name shadows database/sql; import one of them under an alias:
//
//	import cloudsql "github.com/LYZR-OSS/cloudrift-go/sql"
//
// Ports cloudrift (Python) cloudrift/sql.
package sql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// Backend is a connected, authenticated database. Construct it once at
// service startup via New and share it; release it at shutdown with Close.
//
// Mapping from the Python SQLBackend:
//
//	connect(timeout) / acquire(timeout)  ->  Connect(ctx)   (deadline from ctx)
//	pooling (pool=True)                  ->  Config.Pool, applied to DB()
//	close()                              ->  Close(ctx)
//	dialect                              ->  Dialect()
type Backend interface {
	// Dialect is the engine family: "postgresql", "redshift", "mysql",
	// "mssql", "oracle", or "databricks".
	Dialect() string

	// DB returns the backend's database/sql handle. Every physical connection
	// it opens authenticates through the backend, minting a fresh token for
	// token auth. Without Config.Pool it keeps no idle connections, so each
	// connection is opened fresh and closed on release (Python's non-pooled
	// connect()/acquire()); with Config.Pool idle connections are reused, up
	// to Config.PoolMaxSize.
	DB() *sql.DB

	// Connect leases one authenticated connection for the caller, who must
	// Close it. It is a fresh physical connection unless Config.Pool is set,
	// in which case it may be a pooled one.
	Connect(ctx context.Context) (*sql.Conn, error)

	// HealthCheck reports whether the database is reachable and accepts the
	// backend's credentials (never errors). Go-only: the Python backends have
	// no health check.
	HealthCheck(ctx context.Context) bool

	// Close releases the backend's pools. Connections already leased through
	// Connect are closed as they are returned.
	Close(ctx context.Context) error
}

// Config carries the union of engine and auth-method options, like the
// Python factory's keyword arguments. Only the fields relevant to the chosen
// provider and auth method are read.
type Config struct {
	// URL is a connection URL for from_url, e.g.
	// postgresql://user:pass@host:5432/db. The scheme is ignored.
	URL string

	// Host is the server name. Python's `host` (Postgres, MySQL, Oracle,
	// Databricks) and `server` (MSSQL).
	Host string
	// Port is the server port; 0 selects the engine default.
	Port int
	// Username is Python's `user` (Postgres, MySQL) and `username` (MSSQL,
	// Oracle). For token auth it is the database user mapped to the identity.
	Username string
	Password string
	Database string

	// ConnectKwargs are extra driver connection parameters, passed through as
	// given (Python's connect_kwargs / connection_kwargs). Keys and values
	// are driver-specific; see each engine's constructor.
	ConnectKwargs map[string]string
	// ConnectTimeout bounds opening a connection (Python's connect(timeout=)).
	// 0 uses the engine default; a context deadline also applies.
	ConnectTimeout time.Duration

	// Pool keeps idle connections in DB() for reuse (Python's pool=True).
	Pool bool
	// PoolMinSize is the minimum number of open connections. Only the pgx
	// pool (PostgreSQL) can hold a minimum; database/sql cannot.
	PoolMinSize int
	// PoolMaxSize caps open connections when Pool is set; 0 means 10, the
	// Python default.
	PoolMaxSize int

	// AWS RDS/Aurora IAM auth (from_iam_auth).
	Region string

	// Azure Entra auth. ClientID alone selects a user-assigned managed
	// identity (from_entra_managed_identity); with TenantID and ClientSecret
	// it is a service principal (from_entra_service_principal).
	TenantID     string
	ClientID     string
	ClientSecret string

	// GCP Cloud SQL IAM auth (from_gcp_iam_auth). Unset means Application
	// Default Credentials.
	ServiceAccountFile string // path to a service-account JSON key
	ServiceAccountJSON string // service-account JSON key contents (Python's service_account_info)
	PreferMetadata     bool   // use the metadata server's attached service account only

	// MSSQL.
	ServerCertificate string // PEM of a self-signed server certificate to pin (from_credentials)

	// Oracle.
	ServiceName    string // service name; set this or SID
	SID            string
	Protocol       string // "tcp" (default) or "tcps"
	WalletPath     string // directory holding the wallet, for thin-mode mTLS
	WalletPassword string

	// Databricks SQL warehouse, served by the separate module
	// github.com/LYZR-OSS/cloudrift-go/sql/databricks.
	HTTPPath string // warehouse HTTP path, e.g. /sql/1.0/warehouses/abc123
	Token    string // personal access token or OAuth access token (from_token)
	Catalog  string // initial catalog
	Schema   string // initial schema
}

// defaultPoolMaxSize is Python's pool_max_size default on every engine.
const defaultPoolMaxSize = 10

func (c Config) gcpIdentity() gcpIdentity {
	return gcpIdentity{file: c.ServiceAccountFile, json: c.ServiceAccountJSON, preferMetadata: c.PreferMetadata}
}

func (c Config) poolMaxSize() int {
	if c.PoolMaxSize > 0 {
		return c.PoolMaxSize
	}
	return defaultPoolMaxSize
}

// New instantiates a SQL backend. Ports Python's get_sql(provider,
// auth_method, **kwargs).
//
// provider (case-insensitive) is "postgres"/"postgresql", "redshift",
// "mysql", "mssql"/"azuresql"/"sqlserver", or "oracle". Databricks is served
// by the github.com/LYZR-OSS/cloudrift-go/sql/databricks module, whose
// databricks.New takes the same auth method and Config.
//
// authMethod names the constructor, exactly as in the Python library:
//
//	New(ctx, "postgres", "from_credentials", Config{Host: "db", Username: "u", Password: "p", Database: "app"})
//	New(ctx, "postgres", "from_url", Config{URL: "postgresql://u:p@db:5432/app"})
//	New(ctx, "mysql", "from_url", Config{URL: "mysql://u:p@db:3306/app"})
//	New(ctx, "postgres", "from_iam_auth", Config{Host: "x.rds.amazonaws.com", Username: "svc", Database: "app", Region: "us-east-1"})
//	New(ctx, "postgres", "from_entra_managed_identity", Config{Host: "x.postgres.database.azure.com", Username: "svc-identity", Database: "app"})
//	New(ctx, "postgres", "from_gcp_iam_auth", Config{Host: "10.20.0.5", Username: "sa@project.iam", Database: "app"})
//	New(ctx, "azuresql", "from_entra_service_principal", Config{Host: "x.database.windows.net", Database: "app",
//	    TenantID: "...", ClientID: "...", ClientSecret: "..."})
//	New(ctx, "mssql", "from_credentials", Config{Host: "x.database.windows.net", Database: "app", Username: "u", Password: "p"})
func New(ctx context.Context, provider, authMethod string, cfg Config) (Backend, error) {
	switch p := strings.ToLower(provider); p {
	case "postgres", "postgresql", "redshift":
		dialect := "postgresql"
		if p == "redshift" {
			dialect = "redshift"
		}
		switch authMethod {
		case "from_credentials":
			return newRedshiftAware(dialect, cfg)
		case "from_url":
			return newPostgresFromURL(dialect, cfg)
		case "from_iam_auth":
			return newPostgresIAM(ctx, dialect, cfg)
		case "from_entra_managed_identity":
			return newPostgresEntraMI(dialect, cfg)
		case "from_gcp_iam_auth":
			return newPostgresGCP(dialect, cfg)
		}
	case "mysql":
		switch authMethod {
		case "from_credentials":
			return NewMySQLFromCredentials(cfg)
		case "from_url":
			return NewMySQLFromURL(cfg)
		case "from_iam_auth":
			return NewMySQLFromIAMAuth(ctx, cfg)
		case "from_gcp_iam_auth":
			return NewMySQLFromGCPIAMAuth(cfg)
		}
	case "mssql", "azuresql", "sqlserver":
		switch authMethod {
		case "from_credentials":
			return NewMSSQLFromCredentials(cfg)
		case "from_entra_service_principal":
			return NewMSSQLFromEntraServicePrincipal(cfg)
		case "from_entra_managed_identity":
			return NewMSSQLFromEntraManagedIdentity(cfg)
		}
	case "oracle":
		if authMethod == "from_credentials" {
			return NewOracleFromCredentials(cfg)
		}
	case "databricks":
		// The Databricks driver needs a newer Go and a large dependency tree,
		// so it ships as its own module rather than through this factory.
		return nil, fmt.Errorf("%w: databricks is provided by the module github.com/LYZR-OSS/cloudrift-go/sql/databricks; "+
			"use databricks.New(ctx, %q, cfg)", core.ErrSQL, authMethod)
	default:
		return nil, fmt.Errorf("%w: unknown SQL provider %q (choose 'postgres', 'redshift', 'mysql', "+
			"'mssql'/'azuresql', or 'oracle')", core.ErrSQL, provider)
	}
	return nil, fmt.Errorf("%w: provider %q has no auth method %q", core.ErrSQL, provider, authMethod)
}

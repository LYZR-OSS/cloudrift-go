// Package databricks is the Databricks SQL warehouse backend of cloudrift's
// sql package, on the official databricks/databricks-sql-go driver. Python's
// cloudrift.sql.databricks.DatabricksSQLBackend.
//
// It is a separate module because the driver requires a newer Go release
// than cloudrift-go and brings in Apache Arrow and Thrift; services that do
// not use Databricks never download or build them.
//
//	import (
//	    cloudsql "github.com/LYZR-OSS/cloudrift-go/sql"
//	    "github.com/LYZR-OSS/cloudrift-go/sql/databricks"
//	)
//
//	b, err := databricks.New(ctx, "from_token", cloudsql.Config{
//	    Host: "adb-123.azuredatabricks.net", HTTPPath: "/sql/1.0/warehouses/abc", Token: "dapi..."})
//	rows, err := b.DB().QueryContext(ctx, "SELECT 1")
package databricks

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	// Registers the "databricks" database/sql driver.
	_ "github.com/databricks/databricks-sql-go/v2"

	"github.com/LYZR-OSS/cloudrift-go/core"
	cloudsql "github.com/LYZR-OSS/cloudrift-go/sql"
)

const defaultPort = 443

// Backend is the Databricks SQL warehouse backend. It implements
// cloudsql.Backend.
type Backend struct {
	db     *sql.DB
	target string
	token  string // redacted from connect errors
}

var _ cloudsql.Backend = (*Backend)(nil)

// New instantiates a Databricks backend. authMethod is "from_token", the
// only method the Python backend has.
func New(_ context.Context, authMethod string, cfg cloudsql.Config) (cloudsql.Backend, error) {
	if authMethod != "from_token" {
		return nil, fmt.Errorf("%w: provider \"databricks\" has no auth method %q", core.ErrSQL, authMethod)
	}
	return NewFromToken(cfg)
}

// NewFromToken authenticates with an access token (a personal access token
// or an OAuth token): cfg.Host is the workspace hostname, cfg.HTTPPath the
// warehouse path, cfg.Token the token. cfg.Port defaults to 443;
// cfg.Catalog and cfg.Schema set the initial namespace.
//
// cfg.ConnectKwargs are the driver's DSN parameters (maxRows, timeout,
// userAgentEntry, useCloudFetch, ...); any other key is sent as a session
// parameter. cfg.ConnectTimeout bounds opening a connection (Python's
// asyncio.wait_for). Without cfg.Pool every connection opens a new session,
// as Python's connect() does; cfg.Pool reuses idle sessions up to
// cfg.PoolMaxSize (default 10).
func NewFromToken(cfg cloudsql.Config) (*Backend, error) {
	if cfg.Host == "" || cfg.HTTPPath == "" || cfg.Token == "" {
		return nil, fmt.Errorf("%w: from_token requires Host, HTTPPath, and Token", core.ErrSQL)
	}
	if cfg.Port == 0 {
		cfg.Port = defaultPort
	}
	dsn := DSN(cfg)
	// The driver exports no DSN-to-connector function; sql.Open parses the
	// DSN through its registered driver, which then builds the connector.
	probe, err := sql.Open("databricks", dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid Databricks configuration: %w", core.ErrSQL, redact(err, cfg.Token))
	}
	drv, _ := probe.Driver().(driver.DriverContext)
	_ = probe.Close()
	if drv == nil {
		return nil, fmt.Errorf("%w: the databricks driver does not build connectors", core.ErrSQL)
	}
	connector, err := drv.OpenConnector(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid Databricks configuration: %w", core.ErrSQL, redact(err, cfg.Token))
	}

	db := sql.OpenDB(timeoutConnector{Connector: connector, timeout: cfg.ConnectTimeout})
	if cfg.Pool {
		size := cfg.PoolMaxSize
		if size <= 0 {
			size = 10
		}
		db.SetMaxOpenConns(size)
		db.SetMaxIdleConns(size)
	} else {
		db.SetMaxIdleConns(0)
	}
	return &Backend{db: db, target: fmt.Sprintf("Databricks at %s:%d", cfg.Host, cfg.Port), token: cfg.Token}, nil
}

// DSN renders the driver connection string: token:<token>@host:port/path?...
// It contains the token.
func DSN(cfg cloudsql.Config) string {
	port := cfg.Port
	if port == 0 {
		port = defaultPort
	}
	q := url.Values{}
	for k, v := range cfg.ConnectKwargs {
		q.Set(k, v)
	}
	if cfg.Catalog != "" {
		q.Set("catalog", cfg.Catalog)
	}
	if cfg.Schema != "" {
		q.Set("schema", cfg.Schema)
	}
	u := url.URL{
		Scheme:   "https",
		User:     url.UserPassword("token", cfg.Token),
		Host:     net.JoinHostPort(cfg.Host, strconv.Itoa(port)),
		Path:     cfg.HTTPPath,
		RawQuery: q.Encode(),
	}
	return u.String()
}

// Dialect returns "databricks".
func (b *Backend) Dialect() string { return "databricks" }

// DB returns the database/sql handle.
func (b *Backend) DB() *sql.DB { return b.db }

// Connect leases one connection (a warehouse session) for the caller, who
// must Close it.
func (b *Backend) Connect(ctx context.Context) (*sql.Conn, error) {
	conn, err := b.db.Conn(ctx)
	if err != nil {
		if errors.Is(err, core.ErrSQL) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: failed to connect to %s: %w", core.ErrSQLConnection, b.target, redact(err, b.token))
	}
	return conn, nil
}

// HealthCheck reports whether the warehouse is reachable and accepts the
// token (never errors).
func (b *Backend) HealthCheck(ctx context.Context) bool { return b.db.PingContext(ctx) == nil }

// Close releases idle sessions.
func (b *Backend) Close(context.Context) error { return b.db.Close() }

// timeoutConnector bounds each connection attempt with a deadline.
type timeoutConnector struct {
	driver.Connector
	timeout time.Duration
}

func (c timeoutConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.timeout <= 0 {
		return c.Connector.Connect(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.Connector.Connect(ctx)
}

// redact keeps the token out of a driver error that echoes the DSN.
func redact(err error, token string) error {
	if token == "" {
		return err
	}
	return redactedError{err: err, token: token}
}

type redactedError struct {
	err   error
	token string
}

func (e redactedError) Error() string {
	msg := e.err.Error()
	for _, t := range []string{e.token, url.QueryEscape(e.token), url.PathEscape(e.token)} {
		msg = strings.ReplaceAll(msg, t, "REDACTED")
	}
	return msg
}

func (e redactedError) Unwrap() error { return e.err }

package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// dbBackend implements Backend over a driver.Connector. Each engine builds a
// connector whose Connect authenticates (and mints a token, for token auth),
// then embeds a dbBackend.
type dbBackend struct {
	dialect string
	target  string // e.g. "PostgreSQL at db:5432", for error messages
	db      *sql.DB
	onClose []func()
}

// newDBBackend wraps connector in a *sql.DB sized by cfg's pool settings.
// sql.OpenDB does not dial, so construction never touches the network.
func newDBBackend(dialect, target string, connector driver.Connector, cfg Config) *dbBackend {
	db := sql.OpenDB(connector)
	if cfg.Pool {
		db.SetMaxOpenConns(cfg.poolMaxSize())
		db.SetMaxIdleConns(cfg.poolMaxSize())
	} else {
		// No idle connections: every lease opens a fresh physical connection
		// and closes it on release, as the Python backends do without a pool.
		db.SetMaxIdleConns(0)
	}
	return &dbBackend{dialect: dialect, target: target, db: db}
}

func (b *dbBackend) Dialect() string { return b.dialect }

func (b *dbBackend) DB() *sql.DB { return b.db }

func (b *dbBackend) Connect(ctx context.Context) (*sql.Conn, error) {
	conn, err := b.db.Conn(ctx)
	if err != nil {
		return nil, b.connectError(err)
	}
	return conn, nil
}

func (b *dbBackend) HealthCheck(ctx context.Context) bool {
	return b.db.PingContext(ctx) == nil
}

func (b *dbBackend) Close(context.Context) error {
	for _, f := range b.onClose {
		f()
	}
	b.onClose = nil
	return b.db.Close()
}

// loginTimeoutConnector bounds each physical connection attempt — dial, TLS,
// and login — with a deadline, for drivers whose own timeout setting means
// something else (Python's ODBC "Connection Timeout" and asyncio.wait_for).
type loginTimeoutConnector struct {
	driver.Connector
	timeout time.Duration
}

func (c loginTimeoutConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.timeout <= 0 {
		return c.Connector.Connect(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.Connector.Connect(ctx)
}

// connectError translates a connection failure. A credential failure is
// already a core.ErrSQLAuth and passes through unchanged, as Python re-raises
// SQLAuthError; anything else becomes core.ErrSQLConnection.
func (b *dbBackend) connectError(err error) error {
	if errors.Is(err, core.ErrSQLAuth) || errors.Is(err, core.ErrSQLConnection) {
		return err
	}
	return fmt.Errorf("%w: failed to connect to %s: %w", core.ErrSQLConnection, b.target, err)
}

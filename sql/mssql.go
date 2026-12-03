package sql

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// MSSQLBackend is the backend for Microsoft SQL Server and Azure SQL
// Database, on the pure-Go microsoft/go-mssqldb driver. Python's
// MSSQLSQLBackend, on aioodbc and the Microsoft ODBC Driver 18 — no ODBC
// driver is needed here, so Python's odbc_driver option has no counterpart.
//
// Construct with:
//   - NewMSSQLFromCredentials — SQL login (username/password)
type MSSQLBackend struct {
	*dbBackend
	cfg          Config
	server       string // "host" or "host,port", the connection string's SERVER
	encrypt      string
	trustCert    string
	loginTimeout time.Duration
	extra        map[string]string // ConnectKwargs minus the keys consumed above
	token        tokenFunc         // nil for SQL login
}

var _ Backend = (*MSSQLBackend)(nil)

// mssqlDefaultLoginTimeout is Python's "Connection Timeout" default.
const mssqlDefaultLoginTimeout = 30 * time.Second

// NewMSSQLFromCredentials authenticates with a SQL login. cfg.Host is the
// server (Python's `server`); cfg.Port is optional and folded in as
// "host,port".
//
// Encryption defaults to Encrypt=yes and TrustServerCertificate=no (verify
// the server certificate). Override either through cfg.ConnectKwargs, under
// any casing. Other ConnectKwargs are appended to the connection string as
// key=value pairs, which go-mssqldb reads in ADO / ODBC keyword form.
//
// Opening a connection (dial, TLS, and login) is bounded by
// cfg.ConnectTimeout, else ConnectKwargs["Connection Timeout"] in seconds,
// else 30s — the ODBC login timeout. It is not passed to go-mssqldb as
// "connection timeout", which there is a read/write deadline on every
// packet for the life of the connection.
//
// Set cfg.Pool to keep idle connections (Python's aioodbc pool).
// database/sql has no minimum pool size, so cfg.PoolMinSize is not used.
func NewMSSQLFromCredentials(cfg Config) (*MSSQLBackend, error) {
	return newMSSQL(cfg, nil)
}

func newMSSQL(cfg Config, token tokenFunc) (*MSSQLBackend, error) {
	b := &MSSQLBackend{cfg: cfg, token: token, server: cfg.Host}
	if cfg.Port != 0 {
		b.server = fmt.Sprintf("%s,%d", cfg.Host, cfg.Port)
	}

	kwargs := make(map[string]string, len(cfg.ConnectKwargs))
	for k, v := range cfg.ConnectKwargs {
		kwargs[k] = v
	}
	b.encrypt = popKwarg(kwargs, "Encrypt", "yes")
	b.trustCert = popKwarg(kwargs, "TrustServerCertificate", "no")
	timeout := popKwarg(kwargs, "Connection Timeout", "")
	b.extra = kwargs

	switch {
	case cfg.ConnectTimeout > 0:
		b.loginTimeout = cfg.ConnectTimeout
	case timeout != "":
		secs, err := strconv.Atoi(strings.TrimSpace(timeout))
		if err != nil || secs < 0 {
			return nil, fmt.Errorf("%w: invalid Connection Timeout %q", core.ErrSQL, timeout)
		}
		b.loginTimeout = time.Duration(secs) * time.Second
	default:
		b.loginTimeout = mssqlDefaultLoginTimeout
	}

	connector, err := mssql.NewConnector(b.ConnectionString())
	if err != nil {
		return nil, fmt.Errorf("%w: invalid MS SQL configuration: %w", core.ErrSQL, err)
	}
	b.dbBackend = newDBBackend("mssql", "MS SQL / Azure SQL at "+b.server,
		loginTimeoutConnector{Connector: connector, timeout: b.loginTimeout}, cfg)
	return b, nil
}

// ConnectionString returns the go-mssqldb connection string (Python's
// build_connection_string, without the ODBC DRIVER and Connection Timeout
// keys). It contains the password for SQL login; token auth omits UID/PWD.
func (b *MSSQLBackend) ConnectionString() string {
	parts := []string{
		"SERVER=" + adoQuote(b.server),
		"DATABASE=" + adoQuote(b.cfg.Database),
	}
	if b.token == nil {
		parts = append(parts, "UID="+adoQuote(b.cfg.Username), "PWD="+adoQuote(b.cfg.Password))
	}
	parts = append(parts, "Encrypt="+adoQuote(b.encrypt), "TrustServerCertificate="+adoQuote(b.trustCert))
	keys := make([]string, 0, len(b.extra))
	for k := range b.extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		parts = append(parts, k+"="+adoQuote(b.extra[k]))
	}
	return strings.Join(parts, ";") + ";"
}

// adoQuote double-quotes a connection-string value that would otherwise end
// the pair early (';'), lose spaces, or open a quote. Python leaves values
// bare, which breaks on a password containing ';'.
func adoQuote(v string) string {
	if v == "" || (!strings.ContainsAny(v, `;"`) && strings.TrimSpace(v) == v) {
		return v
	}
	return `"` + strings.ReplaceAll(v, `"`, `""`) + `"`
}

// popKwarg removes key from kwargs case-insensitively and returns its value,
// or def when absent (Python's _pop_kwarg).
func popKwarg(kwargs map[string]string, key, def string) string {
	for k, v := range kwargs {
		if strings.EqualFold(k, key) {
			delete(kwargs, k)
			return v
		}
	}
	return def
}

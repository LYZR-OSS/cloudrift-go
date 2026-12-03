package sql

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/microsoft/go-mssqldb/msdsn"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// MSSQLBackend is the backend for Microsoft SQL Server and Azure SQL
// Database, on the pure-Go microsoft/go-mssqldb driver. Python's
// MSSQLSQLBackend, on aioodbc and the Microsoft ODBC Driver 18 — no ODBC
// driver is needed here, so Python's odbc_driver option has no counterpart.
//
// Construct with:
//   - NewMSSQLFromCredentials           — SQL login (username/password), with
//     optional certificate pinning for self-signed servers (Config.ServerCertificate)
//   - NewMSSQLFromEntraServicePrincipal — Entra service principal (tenant, client ID, secret)
//   - NewMSSQLFromEntraManagedIdentity  — Entra managed / workload identity
//
// For the Entra methods a token is acquired for every new physical
// connection, so opening a connection per query is safe.
type MSSQLBackend struct {
	*dbBackend
	cfg          Config
	server       string // "host" or "host,port", the connection string's SERVER
	encrypt      string
	trustCert    string
	loginTimeout time.Duration
	extra        map[string]string // ConnectKwargs minus the keys consumed above
	token        tokenFunc         // nil for SQL login
	dsn          msdsn.Config      // the parsed config handed to the connector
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
// cfg.ServerCertificate (a PEM string) pins a self-signed server
// certificate: every TLS handshake checks that the server presents exactly
// that certificate (same SHA-256 fingerprint) and skips chain and hostname
// validation, so Encrypt=yes and TrustServerCertificate=yes are forced.
//
// Set cfg.Pool to keep idle connections (Python's aioodbc pool).
// database/sql has no minimum pool size, so cfg.PoolMinSize is not used.
func NewMSSQLFromCredentials(cfg Config) (*MSSQLBackend, error) {
	return newMSSQL(cfg, nil)
}

// NewMSSQLFromEntraServicePrincipal authenticates through a Microsoft Entra
// service principal: cfg.TenantID, cfg.ClientID, and cfg.ClientSecret. The
// connection string carries no UID/PWD; the driver sends the access token.
//
// Connection pooling is not supported with Entra auth, as in Python:
// cfg.Pool returns core.ErrSQLConnection.
func NewMSSQLFromEntraServicePrincipal(cfg Config) (*MSSQLBackend, error) {
	cred, err := azidentity.NewClientSecretCredential(cfg.TenantID, cfg.ClientID, cfg.ClientSecret, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to build the Entra service principal credential: %w", core.ErrSQLAuth, err)
	}
	return newMSSQLEntra(cfg, cred)
}

// NewMSSQLFromEntraManagedIdentity authenticates through workload identity,
// then managed identity, then the Azure CLI (core.NewAzureCredential).
// cfg.ClientID selects a user-assigned identity; empty means the
// system-assigned one. Python's credential_options has no counterpart: the
// shared Go credential chain takes only the client ID.
//
// Connection pooling is not supported with Entra auth, as in Python:
// cfg.Pool returns core.ErrSQLConnection.
func NewMSSQLFromEntraManagedIdentity(cfg Config) (*MSSQLBackend, error) {
	cred, err := core.NewAzureCredential(cfg.ClientID)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to build the Azure credential for MS SQL: %w", core.ErrSQLAuth, err)
	}
	return newMSSQLEntra(cfg, cred)
}

func newMSSQLEntra(cfg Config, cred azcore.TokenCredential) (*MSSQLBackend, error) {
	if cfg.Pool {
		return nil, fmt.Errorf("%w: connection pooling is not supported with Azure AD/Entra token auth "+
			"(as in the Python library); use Connect per query instead", core.ErrSQLConnection)
	}
	// Pinning is a from_credentials option in Python.
	cfg.ServerCertificate = ""
	return newMSSQL(cfg, entraToken(cred, entraSQLScope, "MS SQL"))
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
	if cfg.ServerCertificate != "" {
		// Pinning: the fingerprint check below replaces the driver's chain
		// validation, so the server must encrypt and the driver must not
		// reject a self-signed chain.
		popKwarg(kwargs, "Encrypt", "")
		popKwarg(kwargs, "TrustServerCertificate", "")
		b.encrypt, b.trustCert = "yes", "yes"
	} else {
		b.encrypt = popKwarg(kwargs, "Encrypt", "yes")
		b.trustCert = popKwarg(kwargs, "TrustServerCertificate", "no")
	}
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

	dsn, err := msdsn.Parse(b.ConnectionString())
	if err != nil {
		return nil, fmt.Errorf("%w: invalid MS SQL configuration: %w", core.ErrSQL, err)
	}
	applyLoginTimeout(&dsn, b.loginTimeout, b.extra)
	if cfg.ServerCertificate != "" {
		if err := pinServerCertificate(&dsn, cfg.ServerCertificate); err != nil {
			return nil, err
		}
	}
	b.dsn = dsn
	var connector *mssql.Connector
	if token != nil {
		// go-mssqldb calls the provider for every new physical connection.
		connector, err = mssql.NewSecurityTokenConnector(dsn, token)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid MS SQL configuration: %w", core.ErrSQL, err)
		}
	} else {
		connector = mssql.NewConnectorConfig(dsn)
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

// pinServerCertificate makes every TLS handshake accept only the server
// certificate in pemData, compared by SHA-256 fingerprint — Python's
// validate_pinned_certificate. Python fetches the certificate in a separate
// TDS PRELOGIN probe before connecting, because ODBC exposes no TLS hook; here
// the check runs inside the connection's own handshake, so the certificate
// checked is the one the session actually uses.
func pinServerCertificate(dsn *msdsn.Config, pemData string) error {
	block, _ := pem.Decode([]byte(pemData))
	if block == nil {
		return fmt.Errorf("%w: failed to parse the pinned server certificate: no PEM block", core.ErrSQLConnection)
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return fmt.Errorf("%w: failed to parse the pinned server certificate: %w", core.ErrSQLConnection, err)
	}
	pinned := sha256.Sum256(block.Bytes)

	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if dsn.TLSConfig != nil {
		tlsCfg = dsn.TLSConfig.Clone()
	}
	tlsCfg.InsecureSkipVerify = true // replaced by the fingerprint check
	tlsCfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return fmt.Errorf("%w: server did not present a TLS certificate", core.ErrSQLConnection)
		}
		if sha256.Sum256(rawCerts[0]) != pinned {
			return fmt.Errorf("%w: server certificate does not match the provided pinned certificate",
				core.ErrSQLConnection)
		}
		return nil
	}
	dsn.TLSConfig = tlsCfg
	return nil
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

// applyLoginTimeout lets the login timeout cover the TCP dial. go-mssqldb
// bounds the dial at 15s by default, which would cut a longer login timeout
// short (ODBC's Connection Timeout covers the whole login). An explicit
// "dial timeout" kwarg wins. A zero timeout (Connection Timeout=0) puts no
// deadline on the login but leaves the dial at the driver's 15s.
func applyLoginTimeout(dsn *msdsn.Config, timeout time.Duration, extra map[string]string) {
	if timeout > 0 && !hasKwarg(extra, "dial timeout") {
		dsn.DialTimeout = timeout
	}
}

// hasKwarg reports whether kwargs sets key, compared case-insensitively.
func hasKwarg(kwargs map[string]string, key string) bool {
	for k := range kwargs {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	return false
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

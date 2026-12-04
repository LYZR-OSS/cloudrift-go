package sql

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"

	"github.com/go-sql-driver/mysql"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// MySQLBackend is the backend for MySQL and wire-compatible engines (Amazon
// Aurora MySQL, Cloud SQL for MySQL), on go-sql-driver/mysql. Python's
// MySQLSQLBackend, on mysql-connector.
//
// Construct with one of:
//   - NewMySQLFromCredentials — static username/password
//   - NewMySQLFromURL         — mysql://user:pass@host:3306/db
//   - NewMySQLFromIAMAuth     — AWS RDS/Aurora IAM token per connection
//   - NewMySQLFromGCPIAMAuth  — Cloud SQL IAM token
type MySQLBackend struct {
	*dbBackend
	cfg   Config
	token tokenFunc // nil for static credentials
}

var _ Backend = (*MySQLBackend)(nil)

const mysqlDefaultPort = 3306

// NewMySQLFromCredentials authenticates with a static username and password.
// cfg.Port defaults to 3306; cfg.Database may be empty.
//
// cfg.ConnectKwargs are go-sql-driver DSN parameters (tls, charset,
// parseTime, loc, ...; other keys set session variables). TLS defaults to
// "preferred" — encrypt when the server supports it, without verifying the
// certificate — which is what mysql-connector does by default. For a
// verified connection register a tls.Config with mysql.RegisterTLSConfig and
// pass its name as "tls" (Python's ssl_ca / ssl_verify_identity).
// cfg.ConnectTimeout is the dial timeout (Python's connection_timeout).
func NewMySQLFromCredentials(cfg Config) (*MySQLBackend, error) {
	return newMySQL(cfg, nil)
}

// NewMySQLFromURL authenticates from cfg.URL, e.g.
// mysql://user:pass@host:3306/db. The scheme and any query string are
// ignored; the database may be omitted.
func NewMySQLFromURL(cfg Config) (*MySQLBackend, error) {
	p, err := ParseURL(cfg.URL, mysqlDefaultPort)
	if err != nil {
		return nil, err
	}
	cfg.Host, cfg.Port, cfg.Username, cfg.Password, cfg.Database = p.Host, p.Port, p.Username, p.Password, p.Database
	return newMySQL(cfg, nil)
}

// NewMySQLFromIAMAuth authenticates to AWS RDS/Aurora MySQL with an IAM auth
// token, minted for every new physical connection and sent as the password.
// cfg.Username is the database user created WITH AWSAuthenticationPlugin;
// cfg.Region is required.
//
// The token travels through MySQL's cleartext auth plugin, which this
// enables, so TLS defaults to "true": the server certificate and hostname are
// verified against the system roots. RDS certificates chain to the RDS CA
// bundle, which the system roots lack: register it with
// mysql.RegisterTLSConfig and pass that name as cfg.ConnectKwargs["tls"].
func NewMySQLFromIAMAuth(ctx context.Context, cfg Config) (*MySQLBackend, error) {
	cfg.Port = portOrDefault(cfg.Port, mysqlDefaultPort)
	token, err := rdsIAMToken(ctx, cfg.Host, cfg.Port, cfg.Username, cfg.Region)
	if err != nil {
		return nil, err
	}
	return newMySQL(cfg, token)
}

// NewMySQLFromGCPIAMAuth authenticates to Cloud SQL for MySQL with an IAM
// access token as the password. No database password is stored. The
// instance needs IAM database authentication on, and the principal added as a
// database user with roles/cloudsql.instanceUser.
//
// cfg.Username is the principal's database username. MySQL usernames are
// capped at 32 characters, so GCP uses only the local part of a service
// account email (sa-name from sa-name@project.iam.gserviceaccount.com) — a
// different rule from PostgreSQL. It is passed through untouched.
//
// The identity and token caching are as in NewPostgresFromGCPIAMAuth. TLS
// defaults to "true" (verified against the system roots). Cloud SQL's
// per-instance server CA is not in them, and its certificates do not name the
// instance IP: register a tls.Config with that CA (and a ServerName matching
// the certificate) via mysql.RegisterTLSConfig and pass its name as
// cfg.ConnectKwargs["tls"]. cfg.Port defaults to 3306.
func NewMySQLFromGCPIAMAuth(cfg Config) (*MySQLBackend, error) {
	token, err := cloudSQLIAMToken(cfg.gcpIdentity())
	if err != nil {
		return nil, err
	}
	return newMySQL(cfg, token)
}

func newMySQL(cfg Config, token tokenFunc) (*MySQLBackend, error) {
	cfg.Port = portOrDefault(cfg.Port, mysqlDefaultPort)
	mc, err := mysqlConfig(cfg, token != nil)
	if err != nil {
		return nil, err
	}
	b := &MySQLBackend{cfg: cfg, token: token}
	if token != nil {
		// Each new physical connection gets a freshly minted token.
		err = mc.Apply(mysql.BeforeConnect(func(ctx context.Context, c *mysql.Config) error {
			tok, err := token(ctx)
			if err != nil {
				return err
			}
			c.Passwd = tok
			return nil
		}))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid MySQL configuration: %w", core.ErrSQL, err)
		}
	}
	connector, err := mysql.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid MySQL configuration: %w", core.ErrSQL, err)
	}
	target := fmt.Sprintf("MySQL at %s:%d", cfg.Host, cfg.Port)
	b.dbBackend = newDBBackend("mysql", target, connector, cfg)
	return b, nil
}

// mysqlConfig builds the driver config. tokenAuth selects the settings an
// IAM token needs: the cleartext auth plugin (the token is sent as is) and
// verified TLS ("true": certificate and hostname checked against the system
// roots), so the token goes only to the real server. Python defaults to
// encrypt-without-verify; ConnectKwargs["tls"] still selects any mode.
func mysqlConfig(cfg Config, tokenAuth bool) (*mysql.Config, error) {
	params := url.Values{}
	for k, v := range cfg.ConnectKwargs {
		params.Set(k, v)
	}
	if params.Get("tls") == "" {
		if tokenAuth {
			params.Set("tls", "true")
		} else {
			params.Set("tls", "preferred")
		}
	}
	// The address goes into the DSN, not onto the parsed config: ParseDSN
	// derives the TLS ServerName from it, and would otherwise derive it from
	// its 127.0.0.1 default, so verified TLS would check the wrong name.
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	mc, err := mysql.ParseDSN("tcp(" + addr + ")/?" + params.Encode())
	if err != nil {
		return nil, fmt.Errorf("%w: invalid MySQL connection parameters: %w", core.ErrSQL, err)
	}
	mc.User = cfg.Username
	mc.DBName = cfg.Database
	if !tokenAuth {
		mc.Passwd = cfg.Password
	}
	mc.AllowCleartextPasswords = mc.AllowCleartextPasswords || tokenAuth
	if cfg.ConnectTimeout > 0 {
		mc.Timeout = cfg.ConnectTimeout
	}
	return mc, nil
}

// URL returns a connection URL for this backend (Python's sqlalchemy_url).
// scheme defaults to "mysql". Connection parameters are not included, as in
// Python. Token auth has no URL and returns core.ErrSQLAuth.
func (b *MySQLBackend) URL(scheme string) (string, error) {
	if b.token != nil {
		return "", fmt.Errorf("%w: URL is unavailable for IAM auth (token is dynamic)", core.ErrSQLAuth)
	}
	if scheme == "" {
		scheme = "mysql"
	}
	return BuildURL(scheme, URLParts{
		Host: b.cfg.Host, Port: b.cfg.Port, Username: b.cfg.Username,
		Password: b.cfg.Password, Database: b.cfg.Database,
	}), nil
}

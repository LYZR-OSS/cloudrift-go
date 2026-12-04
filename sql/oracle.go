package sql

import (
	"fmt"
	"strings"

	goora "github.com/sijms/go-ora/v3"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// OracleBackend is the backend for Oracle Database, on the pure-Go
// sijms/go-ora thin client. Python's OracleSQLBackend, on oracledb in thin
// mode — neither needs Oracle Instant Client.
//
// Construct with:
//   - NewOracleFromCredentials — username/password, optional TCPS and wallet
type OracleBackend struct {
	*dbBackend
	cfg Config
}

var _ Backend = (*OracleBackend)(nil)

const oracleDefaultPort = 1521

// NewOracleFromCredentials authenticates with a username and password.
// cfg.Port defaults to 1521. Set exactly one of cfg.ServiceName or cfg.SID.
//
// cfg.Protocol is "tcp" (default) or "tcps" (TLS). cfg.WalletPath is a
// directory holding an Oracle wallet (cwallet.sso or ewallet.p12) for
// thin-mode mTLS, with cfg.WalletPassword if the wallet needs one.
// cfg.ConnectKwargs are go-ora URL options (e.g. "SSL VERIFY", "TIMEOUT").
// cfg.ConnectTimeout bounds the whole connect (Python's asyncio.wait_for).
func NewOracleFromCredentials(cfg Config) (*OracleBackend, error) {
	cfg.Port = portOrDefault(cfg.Port, oracleDefaultPort)
	connStr, err := oracleURL(cfg)
	if err != nil {
		return nil, err
	}
	b := &OracleBackend{cfg: cfg}
	connector := loginTimeoutConnector{Connector: goora.NewConnector(connStr), timeout: cfg.ConnectTimeout}
	b.dbBackend = newDBBackend("oracle", fmt.Sprintf("Oracle at %s:%d", cfg.Host, cfg.Port), connector, cfg)
	return b, nil
}

// oracleURL renders the go-ora connection URL from the Python
// ConnectParams fields.
func oracleURL(cfg Config) (string, error) {
	if (cfg.ServiceName == "") == (cfg.SID == "") {
		return "", fmt.Errorf("%w: set exactly one of ServiceName or SID", core.ErrSQL)
	}
	opts := make(map[string]string, len(cfg.ConnectKwargs)+4)
	for k, v := range cfg.ConnectKwargs {
		opts[k] = v
	}
	if cfg.SID != "" {
		opts["SID"] = cfg.SID
	}
	switch strings.ToLower(cfg.Protocol) {
	case "", "tcp":
	case "tcps":
		opts["SSL"] = "true"
	default:
		return "", fmt.Errorf("%w: unsupported Oracle protocol %q (choose 'tcp' or 'tcps')", core.ErrSQL, cfg.Protocol)
	}
	if cfg.WalletPath != "" {
		opts["WALLET"] = cfg.WalletPath
		if cfg.WalletPassword != "" {
			opts["WALLET PASSWORD"] = cfg.WalletPassword
		}
	}
	if len(opts) == 0 {
		opts = nil
	}
	return goora.BuildUrl(cfg.Host, cfg.Port, cfg.ServiceName, cfg.Username, cfg.Password, opts), nil
}

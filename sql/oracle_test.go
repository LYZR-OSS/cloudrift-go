package sql

import (
	"context"
	"errors"
	"strings"
	"testing"

	goora "github.com/sijms/go-ora/v3"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestOracleServiceName(t *testing.T) {
	u, err := oracleURL(Config{Host: "ora.internal", Port: 1521, Username: "app", Password: "p@ss/w:rd", ServiceName: "ORCLPDB1"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := goora.ParseConfig(u)
	if err != nil {
		t.Fatalf("go-ora cannot parse %q: %v", u, err)
	}
	if c.UserID != "app" || c.Password != "p@ss/w:rd" || c.ServiceName != "ORCLPDB1" || c.SID != "" {
		t.Fatalf("parsed user=%s service=%s sid=%s", c.UserID, c.ServiceName, c.SID)
	}
	if len(c.Servers) != 1 || c.Servers[0].Addr != "ora.internal" || c.Servers[0].Port != 1521 {
		t.Fatalf("servers = %+v", c.Servers)
	}
	if c.SSL {
		t.Fatal("tcp must not enable TLS")
	}
}

func TestOracleSIDAndTCPS(t *testing.T) {
	u, err := oracleURL(Config{Host: "h", Port: 2484, Username: "u", Password: "p", SID: "ORCL", Protocol: "TCPS",
		ConnectKwargs: map[string]string{"SSL VERIFY": "false"}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := goora.ParseConfig(u)
	if err != nil {
		t.Fatalf("go-ora cannot parse %q: %v", u, err)
	}
	if c.SID != "ORCL" || c.ServiceName != "" || !c.SSL || c.SSLVerify {
		t.Fatalf("parsed sid=%s service=%s ssl=%v verify=%v", c.SID, c.ServiceName, c.SSL, c.SSLVerify)
	}
}

func TestOracleWallet(t *testing.T) {
	u, err := oracleURL(Config{Host: "h", Port: 1522, Username: "u", Password: "p", ServiceName: "s",
		Protocol: "tcps", WalletPath: "/etc/oracle/wallet", WalletPassword: "wpw"})
	if err != nil {
		t.Fatal(err)
	}
	// go-ora opens the wallet while parsing, so check the URL itself.
	for _, want := range []string{"WALLET=%2Fetc%2Foracle%2Fwallet", "WALLET PASSWORD=wpw", "SSL=true"} {
		if !strings.Contains(u, want) {
			t.Fatalf("URL %q lacks %q", u, want)
		}
	}
}

func TestOracleValidation(t *testing.T) {
	if _, err := oracleURL(Config{Host: "h"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("neither ServiceName nor SID: err = %v; want core.ErrSQL", err)
	}
	if _, err := oracleURL(Config{Host: "h", ServiceName: "s", SID: "x"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("both service name and SID: err = %v; want core.ErrSQL", err)
	}
	if _, err := oracleURL(Config{Host: "h", ServiceName: "s", Protocol: "ipc"}); !errors.Is(err, core.ErrSQL) {
		t.Fatalf("unknown protocol: err = %v; want core.ErrSQL", err)
	}
}

func TestNewOracle(t *testing.T) {
	b, err := New(context.Background(), "oracle", "from_credentials", Config{Host: "h", Username: "u", Password: "p", ServiceName: "s"})
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(t, b)
	ob := b.(*OracleBackend)
	if ob.Dialect() != "oracle" || ob.cfg.Port != 1521 {
		t.Fatalf("dialect=%q port=%d", ob.Dialect(), ob.cfg.Port)
	}
}

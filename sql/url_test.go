package sql

import (
	"errors"
	"strings"
	"testing"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// The expectations below are the output of Python's parse_sql_url and
// build_sqlalchemy_url on the same inputs, so both libraries read and write
// URLs alike.

func TestParseURL(t *testing.T) {
	cases := []struct {
		url         string
		defaultPort int
		want        URLParts
	}{
		{"postgresql://u:p@h:5432/db", 5432, URLParts{"h", 5432, "u", "p", "db"}},
		// Scheme ignored (driver suffix included), host lowercased, port defaulted, %-decoded.
		{"postgresql+psycopg://u:p%40ss@DB.Example.com/app", 5432, URLParts{"db.example.com", 5432, "u", "p@ss", "app"}},
		// Schemeless.
		{"u:p@h:3306/db", 3306, URLParts{"h", 3306, "u", "p", "db"}},
		// Database optional, password optional.
		{"mysql://u@h", 3306, URLParts{"h", 3306, "u", "", ""}},
		// Query string ignored.
		{"postgresql://u:p@h/db?sslmode=require", 5432, URLParts{"h", 5432, "u", "p", "db"}},
		// IPv6, encoded user/password/database, a malformed escape kept as is.
		{"postgres://us%3Aer:p%2Fw%zz@[::1]:6543/my%20db", 5432, URLParts{"::1", 6543, "us:er", "p/w%zz", "my db"}},
		// No default port.
		{"postgresql://h", 0, URLParts{Host: "h"}},
		// A password may contain ':'; the user may contain '@' (split on the last '@').
		{"postgresql://u:p:q@h/db", 5432, URLParts{"h", 5432, "u", "p:q", "db"}},
		{"postgresql://a@b:p@h/db", 5432, URLParts{"h", 5432, "a@b", "p", "db"}},
	}
	for _, tc := range cases {
		got, err := ParseURL(tc.url, tc.defaultPort)
		if err != nil {
			t.Errorf("ParseURL(%q): %v", tc.url, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseURL(%q) = %+v; want %+v", tc.url, got, tc.want)
		}
	}
}

func TestParseURLErrors(t *testing.T) {
	for _, bad := range []string{
		"postgresql:///db",            // no host
		"postgresql://u:p@h:99999/db", // port out of range
		"postgresql://u:p@h:abc/db",   // port not a number
		"postgresql://[::1/db",        // unterminated IPv6 literal
	} {
		_, err := ParseURL(bad, 5432)
		if !errors.Is(err, core.ErrSQL) {
			t.Errorf("ParseURL(%q) err = %v; want core.ErrSQL", bad, err)
		}
	}
}

func TestParseURLErrorOmitsCredentials(t *testing.T) {
	_, err := ParseURL("postgresql://u:secret@h:abc/db", 5432)
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("err = %v; must not echo the URL's password", err)
	}
}

func TestBuildURL(t *testing.T) {
	cases := []struct {
		scheme string
		parts  URLParts
		want   string
	}{
		{"mysql+aiomysql", URLParts{"h", 3306, "u", "p@ss w/:", "d b"}, "mysql+aiomysql://u:p%40ss%20w%2F%3A@h:3306/d%20b"},
		{"postgresql", URLParts{Host: "h"}, "postgresql://h"},
		{"postgresql", URLParts{Host: "h", Username: "u", Database: "app"}, "postgresql://u@h/app"},
		{"postgresql", URLParts{Host: "h", Username: "ü~-._", Password: "ẞ"}, "postgresql://%C3%BC~-._:%E1%BA%9E@h"},
		// IPv6 literals are bracketed, with or without a port.
		{"postgresql", URLParts{"::1", 5432, "u", "p", "db"}, "postgresql://u:p@[::1]:5432/db"},
		{"mysql", URLParts{Host: "fe80::1"}, "mysql://[fe80::1]"},
		{"mysql", URLParts{Host: "[::1]", Port: 3306}, "mysql://[::1]:3306"},
	}
	for _, tc := range cases {
		if got := BuildURL(tc.scheme, tc.parts); got != tc.want {
			t.Errorf("BuildURL(%q, %+v) = %q; want %q", tc.scheme, tc.parts, got, tc.want)
		}
	}
}

func TestURLRoundTrip(t *testing.T) {
	for _, in := range []URLParts{
		{"db.internal", 5432, "app user", "p@ss:w/rd%", "my db"},
		{"::1", 5432, "u", "p", "db"},
		{"2001:db8::7", 3306, "u", "", ""},
	} {
		got, err := ParseURL(BuildURL("postgresql", in), 0)
		if err != nil || got != in {
			t.Fatalf("round trip = %+v, %v; want %+v", got, err, in)
		}
	}
}

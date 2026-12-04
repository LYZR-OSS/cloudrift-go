package sql

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// URLParts are the components of a SQL connection URL. Empty strings mean
// absent (Python's None).
type URLParts struct {
	Host     string
	Port     int // 0 = absent
	Username string
	Password string
	Database string
}

// ParseURL parses [scheme://]user:pass@host:port/database into its parts.
//
// The scheme (e.g. postgresql+psycopg) is accepted but ignored — the caller
// already knows the dialect — and a bare user:pass@host:port/db with no scheme
// is also accepted. Percent-encoded credentials and database names are
// decoded; the host is lowercased; a query string is ignored. Port is
// defaultPort when the URL has none.
//
// Ports Python's parse_sql_url, which splits the URL with urllib's urlsplit;
// the split rules below are urlsplit's, so both libraries read a URL alike.
func ParseURL(rawURL string, defaultPort int) (URLParts, error) {
	work := rawURL
	if i := strings.Index(work, "://"); i >= 0 {
		work = work[i+3:]
	} else {
		work = strings.TrimPrefix(work, "//")
	}
	// The authority ends at the first '/', '?' or '#'.
	netloc, rest := work, ""
	if i := strings.IndexAny(work, "/?#"); i >= 0 {
		netloc, rest = work[:i], work[i:]
	}
	path := rest
	if i := strings.IndexAny(path, "?#"); i >= 0 {
		path = path[:i]
	}

	var userinfo string
	hostport := netloc
	if i := strings.LastIndex(netloc, "@"); i >= 0 {
		userinfo, hostport = netloc[:i], netloc[i+1:]
	}
	var p URLParts
	if userinfo != "" {
		user, pass, hasPass := strings.Cut(userinfo, ":")
		p.Username = unquote(user)
		if hasPass {
			p.Password = unquote(pass)
		}
	}

	host, portStr := hostport, ""
	if strings.HasPrefix(hostport, "[") {
		end := strings.Index(hostport, "]")
		if end < 0 {
			return URLParts{}, fmt.Errorf("%w: invalid IPv6 host in SQL URL", core.ErrSQL)
		}
		host, portStr = hostport[1:end], strings.TrimPrefix(hostport[end+1:], ":")
	} else if i := strings.LastIndex(hostport, ":"); i >= 0 {
		host, portStr = hostport[:i], hostport[i+1:]
	}
	if host == "" {
		return URLParts{}, fmt.Errorf("%w: could not parse host from SQL URL", core.ErrSQL)
	}
	p.Host = strings.ToLower(host)

	p.Port = defaultPort
	if portStr != "" {
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 0 || port > 65535 {
			return URLParts{}, fmt.Errorf("%w: invalid port %q in SQL URL", core.ErrSQL, portStr)
		}
		p.Port = port
	}
	p.Database = unquote(strings.TrimLeft(path, "/"))
	return p, nil
}

// BuildURL builds a percent-encoded connection URL such as
// mysql://user:p%40ss@host:3306/db. Empty Username, Password, Database or a
// zero Port are omitted. Ports Python's build_sqlalchemy_url.
func BuildURL(scheme string, p URLParts) string {
	var b strings.Builder
	b.WriteString(scheme)
	b.WriteString("://")
	if p.Username != "" {
		b.WriteString(quote(p.Username))
		if p.Password != "" {
			b.WriteString(":")
			b.WriteString(quote(p.Password))
		}
		b.WriteString("@")
	}
	if strings.Contains(p.Host, ":") && !strings.HasPrefix(p.Host, "[") {
		// An IPv6 literal: ParseURL strips the brackets, so put them back
		// (a host already given in brackets is left as is).
		b.WriteString("[" + p.Host + "]")
	} else {
		b.WriteString(p.Host)
	}
	if p.Port != 0 {
		b.WriteString(":")
		b.WriteString(strconv.Itoa(p.Port))
	}
	if p.Database != "" {
		b.WriteString("/")
		b.WriteString(quote(p.Database))
	}
	return b.String()
}

// quote percent-encodes everything except RFC 3986 unreserved characters,
// matching Python's urllib.parse.quote(s, safe="").
func quote(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' ||
			c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&0xF])
	}
	return b.String()
}

// unquote decodes %XX escapes and leaves malformed ones as they are, matching
// Python's urllib.parse.unquote (which, unlike net/url, never fails). '+' is
// not a space.
func unquote(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			if hi, ok := unhex(s[i+1]); ok {
				if lo, ok := unhex(s[i+2]); ok {
					b.WriteByte(hi<<4 | lo)
					i += 2
					continue
				}
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func unhex(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

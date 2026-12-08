package email

import (
	"net/mail"
	"strings"
)

// address is one sender or recipient as the backends write it.
type address struct {
	spec   string // the bare address for the SMTP envelope, quoted where needed
	header string // the form for an address header
	bare   string // the unquoted address, e.g. for the Message-ID domain
}

// parseAddress parses one sender or recipient. It accepts a bare address or
// "Name <address>"; net/mail quotes or RFC 2047-encodes the name, so a
// non-ASCII name stays 7-bit clean.
//
// An address net/mail rejects is returned unchanged when it has no angle
// bracket or line break: relays commonly accept a local user ("root") or
// "first..last@acme.com". One with "<" or ">" is an error, since it was meant
// as "Name <address>" and never produced a valid envelope. So is one with a
// control character (see hasControl): a CR or LF could otherwise start a new
// header or SMTP command.
func parseAddress(s string) (address, error) {
	a, err := mail.ParseAddress(s)
	if err == nil {
		return address{spec: addrSpec(a), header: headerForm(a), bare: a.Address}, nil
	}
	if strings.ContainsAny(s, "<>") || hasControl(s) {
		return address{}, err
	}
	return address{spec: s, header: s, bare: s}, nil
}

// hasControl reports whether s has a control character (C0 or DEL) other
// than tab, which is legal whitespace in a header. parseAddress rejects such
// an address, and writeAddressHeader encodes such a value.
func hasControl(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return (r < ' ' && r != '\t') || r == 0x7f }) >= 0
}

// headerForm renders an address for a header: the bare address when it has
// no display name, otherwise net/mail's "Name" <address>.
func headerForm(a *mail.Address) string {
	if a.Name == "" {
		return addrSpec(a)
	}
	return a.String()
}

// addrSpec returns the bare address as it must be written on the wire.
// mail.Address.Address holds the local part unquoted ("john doe" for
// "\"john doe\"@acme.com"); net/mail's String re-quotes it where needed.
func addrSpec(a *mail.Address) string {
	s := (&mail.Address{Address: a.Address}).String()
	return strings.TrimSuffix(strings.TrimPrefix(s, "<"), ">")
}

// addressHeader renders a list of addresses for a To, Cc or Reply-To header.
// An entry that does not parse is written as given.
func addressHeader(addrs []string) string {
	out := make([]string, len(addrs))
	for i, s := range addrs {
		if a, err := parseAddress(s); err == nil {
			out[i] = a.header
		} else {
			out[i] = s
		}
	}
	return strings.Join(out, ", ")
}

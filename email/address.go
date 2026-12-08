package email

import (
	"io"
	"mime"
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
// "first..last@acme.com". Its header form is encoded (see unparsedHeader).
// One with "<" or ">" is an error, since it was meant as "Name <address>"
// and never produced a valid envelope. So is one with a control character
// (see hasControl): a CR or LF could otherwise start a new header or SMTP
// command.
//
// A display name already RFC 2047-encoded in a charset net/mail cannot
// decode (it knows only UTF-8, ISO-8859-1 and US-ASCII), such as
// "=?windows-1252?q?Caf=E9?= <ops@acme.com>", does not fail the parse: the
// address is taken as usual (see keepEncodedName).
func parseAddress(s string) (address, error) {
	undecoded := false
	p := mail.AddressParser{WordDecoder: &mime.WordDecoder{
		CharsetReader: func(_ string, r io.Reader) (io.Reader, error) {
			undecoded = true
			return r, nil
		},
	}}
	a, err := p.Parse(s)
	if err == nil {
		spec, header := addrSpec(a), headerForm(a)
		if undecoded {
			header = keepEncodedName(s, spec)
		}
		return address{spec: spec, header: header, bare: a.Address}, nil
	}
	if strings.ContainsAny(s, "<>") || hasControl(s) {
		return address{}, err
	}
	return address{spec: s, header: unparsedHeader(s), bare: s}, nil
}

// keepEncodedName renders the header form of s, a "Name <address>" whose
// name net/mail could not decode. mail.Address.Name then holds the raw
// bytes of another charset, which String would label UTF-8, so the name is
// kept as given, already 7-bit, before the parsed address. A name that is
// not 7-bit, or a name in a comment, is dropped.
func keepEncodedName(s, spec string) string {
	i := strings.LastIndex(s, "<")
	if i <= 0 {
		return spec
	}
	name := strings.TrimSpace(s[:i])
	if name == "" || !isASCII(name) || hasControl(name) || strings.ContainsAny(name, "<>") {
		return spec
	}
	return name + " <" + spec + ">"
}

// unparsedHeader renders an address that does not parse for a header. Only
// a parsed address may carry raw UTF-8 (RFC 6532); anything else is RFC
// 2047-encoded whole when it has non-ASCII or a control character, as
// before 1.4.2, so the header stays 7-bit and on one line.
func unparsedHeader(s string) string {
	return mime.QEncoding.Encode("UTF-8", s)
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
// Each entry is rendered on its own, so one that does not parse cannot
// take the others into its encoded-word.
func addressHeader(addrs []string) string {
	out := make([]string, len(addrs))
	for i, s := range addrs {
		if a, err := parseAddress(s); err == nil {
			out[i] = a.header
		} else {
			out[i] = unparsedHeader(s)
		}
	}
	return strings.Join(out, ", ")
}

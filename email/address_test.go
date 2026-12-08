package email

import "testing"

// A display name RFC 2047-encoded in a charset net/mail cannot decode is
// kept as given in the header form; the address is parsed as usual.
func TestParseAddressNameInOtherCharset(t *testing.T) {
	for s, want := range map[string]address{
		"=?windows-1252?q?Caf=E9?= <ops@acme.com>": {spec: "ops@acme.com",
			header: "=?windows-1252?q?Caf=E9?= <ops@acme.com>", bare: "ops@acme.com"},
		// A UTF-8 address is written as RFC 6532 UTF-8, as when the name parses.
		"=?windows-1252?q?Caf=E9?= <zoë@acme.com>": {spec: "zoë@acme.com",
			header: "=?windows-1252?q?Caf=E9?= <zoë@acme.com>", bare: "zoë@acme.com"},
		// A name in a comment cannot be kept beside the address; it is dropped.
		"ops@acme.com (=?windows-1252?q?Caf=E9?=)": {spec: "ops@acme.com",
			header: "ops@acme.com", bare: "ops@acme.com"},
	} {
		got, err := parseAddress(s)
		if err != nil || got != want {
			t.Errorf("parseAddress(%q) = %+v, %v; want %+v", s, got, err, want)
		}
	}
}

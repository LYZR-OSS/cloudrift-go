package email

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/mail"
	"strings"
	"testing"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// smtpCapture is what fakeSMTPServer recorded for one session.
type smtpCapture struct {
	mailFrom string   // MAIL FROM argument, e.g. "<a@b.com>"
	rcptTo   []string // RCPT TO arguments
	data     string   // the message, dot-unstuffed
}

// fakeSMTPServer accepts one plaintext SMTP session, records the envelope and
// the message, and sends the result on the returned channel. It speaks just
// enough SMTP for net/smtp's client: no extensions, no auth.
func fakeSMTPServer(t *testing.T) (host string, port int, got <-chan smtpCapture) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ch := make(chan smtpCapture, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		r := bufio.NewReader(conn)
		reply := func(s string) { _, _ = conn.Write([]byte(s + "\r\n")) }
		var c smtpCapture
		reply("220 fake ESMTP")
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			verb := strings.ToUpper(line)
			switch {
			case strings.HasPrefix(verb, "EHLO"), strings.HasPrefix(verb, "HELO"):
				reply("250 fake")
			case strings.HasPrefix(verb, "MAIL FROM:"):
				c.mailFrom = line[len("MAIL FROM:"):]
				reply("250 ok")
			case strings.HasPrefix(verb, "RCPT TO:"):
				c.rcptTo = append(c.rcptTo, line[len("RCPT TO:"):])
				reply("250 ok")
			case verb == "DATA":
				reply("354 go ahead")
				var b strings.Builder
				for {
					l, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if l == ".\r\n" {
						break
					}
					b.WriteString(strings.TrimPrefix(l, "."))
				}
				c.data = b.String()
				reply("250 queued")
			case verb == "QUIT":
				reply("221 bye")
				ch <- c
				return
			default:
				reply("502 not implemented")
			}
		}
	}()
	addr := ln.Addr().(*net.TCPAddr)
	return addr.IP.String(), addr.Port, ch
}

// awaitSMTP waits for the fake server's capture, failing the test instead of
// hanging when the server goroutine exits early.
func awaitSMTP(t *testing.T, got <-chan smtpCapture) smtpCapture {
	t.Helper()
	select {
	case c := <-got:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("the fake SMTP server recorded no complete session")
		return smtpCapture{}
	}
}

func TestSMTPSenderForms(t *testing.T) {
	tests := []struct {
		name     string
		sender   string
		wantFrom mail.Address // the From header, decoded
		wantRaw  string       // the From header as written, 7-bit
		wantMail string       // the MAIL FROM argument
	}{
		{"bare address", "alerts@acme.com",
			mail.Address{Address: "alerts@acme.com"}, "alerts@acme.com", "<alerts@acme.com>"},
		{"display name", "opencontroller <alerts@acme.com>",
			mail.Address{Name: "opencontroller", Address: "alerts@acme.com"}, `"opencontroller" <alerts@acme.com>`, "<alerts@acme.com>"},
		{"quoted name with a comma", `"Ops, Team" <ops@acme.com>`,
			mail.Address{Name: "Ops, Team", Address: "ops@acme.com"}, `"Ops, Team" <ops@acme.com>`, "<ops@acme.com>"},
		{"non-ASCII name", "Zoë Ops <ops@acme.com>",
			mail.Address{Name: "Zoë Ops", Address: "ops@acme.com"}, "=?utf-8?q?Zo=C3=AB_Ops?= <ops@acme.com>", "<ops@acme.com>"},
		// A quoted local part keeps its quotes on the wire.
		{"quoted local part", `"john doe"@acme.com`,
			mail.Address{Address: "john doe@acme.com"}, `"john doe"@acme.com`, `<"john doe"@acme.com>`},
		{"quoted local part with a name", `Ops <"john doe"@acme.com>`,
			mail.Address{Name: "Ops", Address: "john doe@acme.com"}, `"Ops" <"john doe"@acme.com>`, `<"john doe"@acme.com>`},
		// A UTF-8 address is written as RFC 6532 UTF-8, not inside an
		// encoded-word; only the name is encoded.
		{"non-ASCII address", "Zoë <zoë@acme.com>",
			mail.Address{Name: "Zoë", Address: "zoë@acme.com"}, "=?utf-8?q?Zo=C3=AB?= <zoë@acme.com>", "<zoë@acme.com>"},
		// Needlessly quoted local parts are written plainly.
		{"needless quotes", `"a.b"@acme.com`,
			mail.Address{Address: "a.b@acme.com"}, "a.b@acme.com", "<a.b@acme.com>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, port, got := fakeSMTPServer(t)
			b, err := NewSMTP(Config{Mode: "plaintext", Host: host, Port: port, DefaultFrom: tt.sender})
			if err != nil {
				t.Fatal(err)
			}
			id, err := b.Send(context.Background(), EmailMessage{
				To: []string{"bob@example.com"}, Bcc: []string{"audit@example.com"},
				Subject: "hi", BodyText: "hello"})
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			c := awaitSMTP(t, got)

			// The envelope carries only the bare address.
			if c.mailFrom != tt.wantMail {
				t.Errorf("MAIL FROM:%s; want %s", c.mailFrom, tt.wantMail)
			}
			if strings.Join(c.rcptTo, ",") != "<bob@example.com>,<audit@example.com>" {
				t.Errorf("RCPT TO = %v", c.rcptTo)
			}

			m, err := mail.ReadMessage(strings.NewReader(c.data))
			if err != nil {
				t.Fatalf("parsing the sent message: %v", err)
			}
			if raw := m.Header.Get("From"); raw != tt.wantRaw {
				t.Errorf("From header = %q; want %q", raw, tt.wantRaw)
			}
			from, err := m.Header.AddressList("From")
			if err != nil || len(from) != 1 || *from[0] != tt.wantFrom {
				t.Errorf("From = %v, %v; want %v", from, err, tt.wantFrom)
			}
			if m.Header.Get("Bcc") != "" {
				t.Error("Bcc leaked into the headers")
			}
			// The Message-ID takes the bare address's domain.
			if m.Header.Get("Message-Id") != id || !strings.HasSuffix(id, "@acme.com>") {
				t.Errorf("Message-ID = %q (header %q); want @acme.com", id, m.Header.Get("Message-Id"))
			}
		})
	}
}

func TestSMTPMessageFromOverridesDefault(t *testing.T) {
	host, port, got := fakeSMTPServer(t)
	b, err := NewSMTP(Config{Mode: "plaintext", Host: host, Port: port, DefaultFrom: "noreply@acme.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(context.Background(), EmailMessage{From: "Billing <billing@acme.com>",
		To: []string{"bob@example.com"}, Subject: "s", BodyHTML: "<b>x</b>"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if c := awaitSMTP(t, got); c.mailFrom != "<billing@acme.com>" {
		t.Fatalf("MAIL FROM:%s; want <billing@acme.com>", c.mailFrom)
	}
}

// A sender net/mail cannot parse but with no angle bracket goes out unchanged,
// as before 1.4.1: local relays accept local users and loose local parts.
// The From header stays 7-bit: a non-ASCII one is RFC 2047-encoded whole.
func TestSMTPUnparsedSenderPassesThrough(t *testing.T) {
	for _, tt := range []struct{ sender, wantFrom, domain string }{
		{"root", "root", "localhost"},
		{"first..last@acme.com", "first..last@acme.com", "acme.com"},
		{"Zoë", "=?UTF-8?q?Zo=C3=AB?=", "localhost"},
	} {
		sender, domain := tt.sender, tt.domain
		t.Run(sender, func(t *testing.T) {
			host, port, got := fakeSMTPServer(t)
			b, err := NewSMTP(Config{Mode: "plaintext", Host: host, Port: port, DefaultFrom: sender})
			if err != nil {
				t.Fatal(err)
			}
			id, err := b.Send(context.Background(), EmailMessage{
				To: []string{"bob@example.com"}, Subject: "s", BodyText: "x"})
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			c := awaitSMTP(t, got)
			if c.mailFrom != "<"+sender+">" {
				t.Errorf("MAIL FROM:%s; want <%s>", c.mailFrom, sender)
			}
			m, err := mail.ReadMessage(strings.NewReader(c.data))
			if err != nil {
				t.Fatalf("parsing the sent message: %v", err)
			}
			if raw := m.Header.Get("From"); raw != tt.wantFrom {
				t.Errorf("From header = %q; want %q", raw, tt.wantFrom)
			}
			if !strings.HasSuffix(id, "@"+domain+">") {
				t.Errorf("Message-ID = %q; want @%s", id, domain)
			}
		})
	}
}

func TestSMTPInvalidSender(t *testing.T) {
	// Rejected before any connection: port 1 is never dialled.
	b, err := NewSMTP(Config{Mode: "plaintext", Host: "127.0.0.1", Port: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Each has an angle bracket, so it was meant as "Name <address>" and
	// never produced a valid MAIL FROM, or a line break, which must never
	// reach the envelope or the headers.
	for _, sender := range []string{"ops <ops@acme.com", "Ops: Alerts <a@acme.com>", "Ops <root>",
		"ops@acme.com>", "root\r\nBcc: evil@example.com", "a@acme.com\r\nX-Inj: 1", "a@acme.com\n",
		"ops@acme.com\x00", "ops@acme.com\x7f"} {
		_, err := b.Send(context.Background(), EmailMessage{From: sender,
			To: []string{"bob@example.com"}, Subject: "s", BodyText: "x"})
		if !errors.Is(err, core.ErrEmail) || errors.Is(err, core.ErrEmailSend) {
			t.Errorf("sender %q: err = %v; want core.ErrEmail (a config error, not a send failure)", sender, err)
		}
	}
}

func TestNewMessageID(t *testing.T) {
	for addr, domain := range map[string]string{
		"alerts@acme.com": "acme.com",
		"a@b@c.example":   "c.example",
		"nodomain":        "localhost",
		"trailing@":       "localhost",
		"ops@zoë.example": "localhost", // a Message-ID must be ASCII
	} {
		id := newMessageID(addr)
		if !strings.HasPrefix(id, "<") || !strings.HasSuffix(id, "@"+domain+">") {
			t.Errorf("newMessageID(%q) = %q; want <...@%s>", addr, id, domain)
		}
	}
	if first, second := newMessageID("a@b.com"), newMessageID("a@b.com"); first == second {
		t.Error("Message-IDs should be unique")
	}
}

func TestSMTPRecipientsWithDisplayNames(t *testing.T) {
	host, port, got := fakeSMTPServer(t)
	b, err := NewSMTP(Config{Mode: "plaintext", Host: host, Port: port, DefaultFrom: "ops@acme.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(context.Background(), EmailMessage{
		To:      []string{"Bob <bob@example.com>", "carol@example.com"},
		Cc:      []string{"Zoë <zoe@example.com>"},
		Bcc:     []string{"Audit <audit@example.com>", "root"},
		ReplyTo: []string{`"Help, Desk" <help@acme.com>`, "root"},
		Subject: "s", BodyText: "x"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	c := awaitSMTP(t, got)

	// The envelope carries only bare addresses; an unparsed one goes as given.
	want := "<bob@example.com>,<carol@example.com>,<zoe@example.com>,<audit@example.com>,<root>"
	if strings.Join(c.rcptTo, ",") != want {
		t.Errorf("RCPT TO = %v; want %s", c.rcptTo, want)
	}

	m, err := mail.ReadMessage(strings.NewReader(c.data))
	if err != nil {
		t.Fatalf("parsing the sent message: %v", err)
	}
	for _, h := range []struct{ key, raw string }{
		{"To", `"Bob" <bob@example.com>, carol@example.com`},
		// The name is encoded on its own; the address stays readable.
		{"Cc", "=?utf-8?q?Zo=C3=AB?= <zoe@example.com>"},
		// An unparsed ASCII entry is written as given.
		{"Reply-To", `"Help, Desk" <help@acme.com>, root`},
	} {
		if got := m.Header.Get(h.key); got != h.raw {
			t.Errorf("%s header = %q; want %q", h.key, got, h.raw)
		}
	}
	cc, err := m.Header.AddressList("Cc")
	if err != nil || len(cc) != 1 || cc[0].Name != "Zoë" {
		t.Errorf("Cc = %v, %v; want Zoë <zoe@example.com>", cc, err)
	}
	if m.Header.Get("Bcc") != "" {
		t.Error("Bcc leaked into the headers")
	}
}

// A display name already RFC 2047-encoded in a charset net/mail cannot
// decode is kept as given: the envelope gets the bare address and the
// header the name, still 7-bit, with the address.
func TestSMTPNameInOtherCharset(t *testing.T) {
	const name = "=?windows-1252?q?Caf=E9?="
	host, port, got := fakeSMTPServer(t)
	b, err := NewSMTP(Config{Mode: "plaintext", Host: host, Port: port, DefaultFrom: name + " <ops@acme.com>"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(context.Background(), EmailMessage{
		To:      []string{name + " <bob@example.com>"},
		Cc:      []string{name + " <carol@example.com>"},
		Bcc:     []string{name + " <audit@example.com>"},
		ReplyTo: []string{name + " <help@acme.com>"},
		Subject: "s", BodyText: "x"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	c := awaitSMTP(t, got)
	if c.mailFrom != "<ops@acme.com>" {
		t.Errorf("MAIL FROM:%s; want <ops@acme.com>", c.mailFrom)
	}
	want := "<bob@example.com>,<carol@example.com>,<audit@example.com>"
	if strings.Join(c.rcptTo, ",") != want {
		t.Errorf("RCPT TO = %v; want %s", c.rcptTo, want)
	}
	m, err := mail.ReadMessage(strings.NewReader(c.data))
	if err != nil {
		t.Fatalf("parsing the sent message: %v", err)
	}
	for key, addr := range map[string]string{"From": "ops@acme.com", "To": "bob@example.com",
		"Cc": "carol@example.com", "Reply-To": "help@acme.com"} {
		if got, want := m.Header.Get(key), name+" <"+addr+">"; got != want {
			t.Errorf("%s header = %q; want %q", key, got, want)
		}
	}
}

func TestSMTPInvalidRecipient(t *testing.T) {
	// Rejected before any connection: port 1 is never dialled.
	b, err := NewSMTP(Config{Mode: "plaintext", Host: "127.0.0.1", Port: 1, DefaultFrom: "ops@acme.com"})
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []EmailMessage{
		{To: []string{"bob <bob@example.com"}},
		{To: []string{"bob@example.com"}, Cc: []string{"Ops: Team <ops@acme.com>"}},
		{To: []string{"bob@example.com"}, Bcc: []string{"Audit <audit>"}},
		{To: []string{"bob@example.com>"}},
		{To: []string{"bob@example.com\r\nBcc: evil@example.com"}},
		{To: []string{"bob@example.com"}, Bcc: []string{"audit@example.com\x00"}},
		// Reply-To never reaches the envelope, so net/smtp's own CR/LF
		// check does not cover it.
		{To: []string{"bob@example.com"}, ReplyTo: []string{"Help Desk <help@acme.com>", "ok@x.com\r\nBcc: e@x"}},
		{To: []string{"bob@example.com"}, ReplyTo: []string{"Zoë, Help <help@acme.com>"}},
	} {
		msg.Subject, msg.BodyText = "s", "x"
		_, err := b.Send(context.Background(), msg)
		if !errors.Is(err, core.ErrEmail) || errors.Is(err, core.ErrEmailSend) {
			t.Errorf("%v: err = %v; want core.ErrEmail", msg, err)
		}
	}
}

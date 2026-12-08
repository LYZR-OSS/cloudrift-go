package email

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"strings"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// SMTP transport modes.
const (
	modeStartTLS  = "starttls"
	modeTLS       = "tls"
	modePlaintext = "plaintext"
)

// SMTPBackend is a raw SMTP backend (SendGrid, Mailgun, Postmark, Office365,
// MailHog, ...).
//
// A fresh connection is opened per Send. SMTP servers commonly drop idle
// connections and transactional volumes don't benefit from pooling.
type SMTPBackend struct {
	host        string
	port        int
	mode        string
	username    string
	password    string
	defaultFrom string
	dialContext func(ctx context.Context, network, address string) (net.Conn, error)
	// roots are the CAs the server's certificate is checked against; nil is
	// the system's. Only tests set it.
	roots *x509.CertPool
}

var _ Backend = (*SMTPBackend)(nil)

// NewSMTP constructs an SMTP backend. Mode defaults to "starttls". Port
// defaults by mode: 587 (starttls), 465 (tls), 25 (plaintext).
func NewSMTP(cfg Config) (*SMTPBackend, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = modeStartTLS
	}
	if mode != modeStartTLS && mode != modeTLS && mode != modePlaintext {
		return nil, fmt.Errorf("%w: unknown SMTP mode %q (choose 'starttls', 'tls', or 'plaintext')",
			core.ErrEmail, mode)
	}
	if cfg.Host == "" {
		return nil, fmt.Errorf("%w: SMTP host is required", core.ErrEmail)
	}
	port := cfg.Port
	if port == 0 {
		switch mode {
		case modeTLS:
			port = 465
		case modePlaintext:
			port = 25
		default:
			port = 587
		}
	}
	return &SMTPBackend{
		host:        cfg.Host,
		port:        port,
		mode:        mode,
		username:    cfg.Username,
		password:    cfg.Password,
		defaultFrom: cfg.DefaultFrom,
		dialContext: cfg.DialContext,
	}, nil
}

func (b *SMTPBackend) Send(ctx context.Context, msg EmailMessage) (string, error) {
	sender, err := resolveSender(msg, b.defaultFrom)
	if err != nil {
		return "", err
	}
	// The sender may carry a display name ("Ops <ops@example.com>"). The
	// envelope (MAIL FROM) takes only the bare address; the From header takes
	// the full form.
	envelope, header, address := sender, sender, sender
	if from, err := mail.ParseAddress(sender); err == nil {
		envelope, header, address = addrSpec(from), fromHeader(from), from.Address
	} else if strings.Contains(sender, "<") {
		return "", fmt.Errorf("%w: invalid sender %q: %w", core.ErrEmail, sender, err)
	}
	// Otherwise the sender is not an RFC 5322 address but has no display name
	// either, e.g. a local user ("root") or "first..last@acme.com". Relays
	// commonly accept those, so it goes out unchanged, as before 1.4.1.

	messageID := newMessageID(address)
	raw, err := buildMIME(header, msg, messageID)
	if err != nil {
		return "", fmt.Errorf("%w: building MIME message: %w", core.ErrEmailSend, err)
	}

	// Bcc recipients go in the envelope, never in the headers.
	recipients := make([]string, 0, len(msg.To)+len(msg.Cc)+len(msg.Bcc))
	recipients = append(recipients, msg.To...)
	recipients = append(recipients, msg.Cc...)
	recipients = append(recipients, msg.Bcc...)

	if err := b.deliver(ctx, envelope, recipients, raw); err != nil {
		return "", err
	}
	return messageID, nil
}

func (b *SMTPBackend) SendBatch(ctx context.Context, msgs []EmailMessage) ([]string, error) {
	return sendBatchLoop(ctx, b, msgs)
}

// deliver opens a connection per the mode, authenticates if credentials are
// set, and writes the message.
func (b *SMTPBackend) deliver(ctx context.Context, sender string, recipients []string, raw []byte) error {
	client, release, err := b.dial(ctx)
	if err != nil {
		return sessionErr(ctx, err)
	}
	defer release()
	defer client.Close()

	if b.username != "" {
		auth := smtp.PlainAuth("", b.username, b.password, b.host)
		if err := client.Auth(auth); err != nil {
			return sessionErr(ctx, err)
		}
	}
	if err := client.Mail(sender); err != nil {
		return sessionErr(ctx, err)
	}
	for _, rcpt := range recipients {
		if err := client.Rcpt(rcpt); err != nil {
			return sessionErr(ctx, err)
		}
	}
	w, err := client.Data()
	if err != nil {
		return sessionErr(ctx, err)
	}
	if _, err := w.Write(raw); err != nil {
		return sessionErr(ctx, err)
	}
	if err := w.Close(); err != nil {
		return sessionErr(ctx, err)
	}
	// The server has accepted the message, so the send is done. An error from
	// QUIT (such as ctx ending right after DATA) is dropped: a caller would
	// take it for a failed send, retry, and deliver the message twice.
	_ = client.Quit()
	return nil
}

// dial establishes the SMTP connection and performs the TLS handshake or
// STARTTLS upgrade per the configured mode. The session is bound to ctx:
// when ctx ends, its connection's reads and writes fail at once, so a slow
// or silent server holds the caller no longer than ctx allows. The caller
// calls release once the session is over.
func (b *SMTPBackend) dial(ctx context.Context) (client *smtp.Client, release func(), err error) {
	addr := net.JoinHostPort(b.host, fmt.Sprint(b.port))
	dial := b.dialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	conn, err := dial(ctx, "tcp", addr)
	if err != nil {
		// A caller's dialer may connect and then refuse the address.
		if conn != nil {
			_ = conn.Close()
		}
		return nil, nil, err
	}
	if conn == nil {
		return nil, nil, errors.New("DialContext returned no connection and no error")
	}
	// Closing, not a deadline, ends the session: every net.Conn must unblock
	// its Read and Write on Close, while a caller's DialContext may return
	// one without deadline support. Closing the dialed connection itself
	// stops a TLS connection over it too; conn is replaced by the TLS one
	// below, so the callback, on another goroutine, must not read it.
	raw := conn
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	release = func() { stop() }
	fail := func(err error) (*smtp.Client, func(), error) {
		stop()
		_ = conn.Close()
		return nil, nil, err
	}

	if b.mode == modeTLS {
		tlsConn := tls.Client(conn, &tls.Config{ServerName: b.host, RootCAs: b.roots})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fail(err)
		}
		conn = tlsConn
	}
	client, err = smtp.NewClient(conn, b.host)
	if err != nil {
		return fail(err)
	}
	if b.mode == modeStartTLS {
		if err := client.StartTLS(&tls.Config{ServerName: b.host, RootCAs: b.roots}); err != nil {
			client.Close()
			stop()
			return nil, nil, err
		}
	}
	return client, release, nil
}

func (b *SMTPBackend) HealthCheck(ctx context.Context) bool {
	client, release, err := b.dial(ctx)
	if err != nil {
		return false
	}
	defer release()
	defer client.Close()
	if err := client.Noop(); err != nil {
		return false
	}
	return client.Quit() == nil
}

// Close is a no-op: SMTPBackend opens a fresh connection per Send and holds no
// long-lived sockets.
func (b *SMTPBackend) Close(ctx context.Context) error { return nil }

// fromHeader renders the From header value: the bare address when the sender
// has no display name, otherwise "Name <address>" with the name quoted or
// RFC 2047-encoded by net/mail, so a non-ASCII name stays 7-bit clean.
func fromHeader(from *mail.Address) string {
	if from.Name == "" {
		return addrSpec(from)
	}
	return from.String()
}

// addrSpec returns the sender's bare address as it must be written on the
// wire. mail.Address.Address holds the local part unquoted ("john doe" for
// "\"john doe\"@acme.com"); net/mail's String re-quotes it where needed.
func addrSpec(a *mail.Address) string {
	s := (&mail.Address{Address: a.Address}).String()
	return strings.TrimSuffix(strings.TrimPrefix(s, "<"), ">")
}

// newMessageID generates an RFC 5322 Message-ID using the domain of the bare
// sender address (or "localhost" when it cannot be derived).
func newMessageID(address string) string {
	domain := "localhost"
	if i := strings.LastIndex(address, "@"); i >= 0 && i < len(address)-1 {
		domain = address[i+1:]
	}
	var rnd [16]byte
	_, _ = rand.Read(rnd[:])
	return fmt.Sprintf("<%s@%s>", hex.EncodeToString(rnd[:]), domain)
}

// sessionErr maps an error from an SMTP session. A reply from the server is
// mapped by its code even once ctx has ended, so a rejected recipient is
// not retried as a failed send. Any other error after ctx has ended is
// taken to come from it, and names its cause.
func sessionErr(ctx context.Context, err error) error {
	var protoErr *textproto.Error
	if ctx.Err() == nil || errors.As(err, &protoErr) {
		return mapSMTPErr(err)
	}
	if cause := context.Cause(ctx); !errors.Is(err, cause) {
		return fmt.Errorf("%w: %w: %w", core.ErrEmailSend, err, cause)
	}
	return fmt.Errorf("%w: %w", core.ErrEmailSend, err)
}

func mapSMTPErr(err error) error {
	// net/smtp surfaces SMTP protocol replies as *textproto.Error.
	var protoErr *textproto.Error
	if errors.As(err, &protoErr) {
		switch protoErr.Code {
		case 421, 450, 451, 452:
			return fmt.Errorf("%w: %w", core.ErrEmailThrottled, err)
		case 550, 551, 553:
			return fmt.Errorf("%w: %w", core.ErrRecipientRejected, err)
		}
	}
	return fmt.Errorf("%w: %w", core.ErrEmailSend, err)
}

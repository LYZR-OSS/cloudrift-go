package email

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/mail"
	"strings"
	"testing"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// sesRequest is the part of an SESv2 SendEmail request the tests check.
type sesRequest struct {
	FromEmailAddress string
	Content          struct {
		Raw *struct{ Data []byte }
	}
}

// fakeSES records SendEmail requests and answers each with a message ID.
func fakeSES(t *testing.T) (*SESBackend, <-chan sesRequest) {
	t.Helper()
	ch := make(chan sesRequest, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req sesRequest
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("decoding the SendEmail request: %v", err)
		}
		ch <- req
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"MessageId":"ses-id"}`))
	}))
	t.Cleanup(srv.Close)
	b, err := NewSES(context.Background(), Config{EndpointURL: srv.URL,
		AWSAccessKeyID: "test", AWSSecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return b, ch
}

func TestSESSenderWithDisplayName(t *testing.T) {
	const sender = "Zoë Ops <ops@acme.com>"
	const wantFrom = "=?utf-8?q?Zo=C3=AB_Ops?= <ops@acme.com>"
	tests := []struct {
		name string
		msg  EmailMessage
	}{
		{"simple", EmailMessage{}},
		// Attachments switch SES to a raw MIME message built here.
		{"raw MIME", EmailMessage{Attachments: []Attachment{{Filename: "a.txt", Content: []byte("a")}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, got := fakeSES(t)
			msg := tt.msg
			msg.From, msg.To, msg.Subject, msg.BodyText = sender, []string{"bob@example.com"}, "s", "x"
			if _, err := b.Send(context.Background(), msg); err != nil {
				t.Fatalf("Send: %v", err)
			}
			req := <-got
			if req.FromEmailAddress != wantFrom {
				t.Errorf("FromEmailAddress = %q; want %q", req.FromEmailAddress, wantFrom)
			}
			if req.Content.Raw == nil {
				return
			}
			m, err := mail.ReadMessage(strings.NewReader(string(req.Content.Raw.Data)))
			if err != nil {
				t.Fatalf("parsing the raw message: %v", err)
			}
			if raw := m.Header.Get("From"); raw != wantFrom {
				t.Errorf("From header = %q; want %q", raw, wantFrom)
			}
			from, err := m.Header.AddressList("From")
			if err != nil || len(from) != 1 || from[0].Name != "Zoë Ops" || from[0].Address != "ops@acme.com" {
				t.Errorf("From = %v, %v; want Zoë Ops <ops@acme.com>", from, err)
			}
		})
	}
}

// A display name already RFC 2047-encoded in a charset net/mail cannot
// decode goes to SES as given, as before 1.4.2: SES accepts any charset.
func TestSESSenderNameInOtherCharset(t *testing.T) {
	const sender = "=?windows-1252?q?Caf=E9?= <ops@acme.com>"
	for name, msg := range map[string]EmailMessage{
		"simple":   {},
		"raw MIME": {Attachments: []Attachment{{Filename: "a.txt", Content: []byte("a")}}},
	} {
		t.Run(name, func(t *testing.T) {
			b, got := fakeSES(t)
			msg.From, msg.To, msg.Subject, msg.BodyText = sender, []string{"bob@example.com"}, "s", "x"
			if _, err := b.Send(context.Background(), msg); err != nil {
				t.Fatalf("Send: %v", err)
			}
			req := <-got
			if req.FromEmailAddress != sender {
				t.Errorf("FromEmailAddress = %q; want %q", req.FromEmailAddress, sender)
			}
			if req.Content.Raw == nil {
				return
			}
			m, err := mail.ReadMessage(strings.NewReader(string(req.Content.Raw.Data)))
			if err != nil {
				t.Fatalf("parsing the raw message: %v", err)
			}
			if raw := m.Header.Get("From"); raw != sender {
				t.Errorf("From header = %q; want %q", raw, sender)
			}
		})
	}
}

func TestSESInvalidSender(t *testing.T) {
	b, got := fakeSES(t)
	_, err := b.Send(context.Background(), EmailMessage{From: "ops <ops@acme.com",
		To: []string{"bob@example.com"}, Subject: "s", BodyText: "x"})
	if !errors.Is(err, core.ErrEmail) || errors.Is(err, core.ErrEmailSend) {
		t.Errorf("err = %v; want core.ErrEmail", err)
	}
	select {
	case <-got:
		t.Error("an invalid sender reached SES")
	default:
	}
}

// On SES's raw MIME path To, Cc and Reply-To are not checked, so an entry
// that does not parse reaches the headers. It must be RFC 2047-encoded on
// its own: raw UTF-8 would need SMTPUTF8, a CR or LF could start a header,
// and the entries that do parse must stay readable.
func TestSESRawAddressHeadersStay7Bit(t *testing.T) {
	b, got := fakeSES(t)
	if _, err := b.Send(context.Background(), EmailMessage{From: "ops@acme.com",
		To:      []string{"Zoë, Team <team@example.com>", "bob@example.com"},
		Cc:      []string{"Zoë"},
		ReplyTo: []string{"Zoë, Help <help@acme.com>", "Help Desk <help@acme.com>", "ok@x.com\r\nBcc: e@x"},
		Subject: "s", BodyText: "x",
		Attachments: []Attachment{{Filename: "a.txt", Content: []byte("a")}}}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	req := <-got
	if req.Content.Raw == nil {
		t.Fatal("no raw MIME message was sent")
	}
	m, err := mail.ReadMessage(strings.NewReader(string(req.Content.Raw.Data)))
	if err != nil {
		t.Fatalf("parsing the raw message: %v", err)
	}
	for _, h := range []struct{ key, raw string }{
		{"To", "=?UTF-8?q?Zo=C3=AB,_Team_<team@example.com>?=, bob@example.com"},
		{"Cc", "=?UTF-8?q?Zo=C3=AB?="},
		// Unencoded, "Zoë, Help <help@acme.com>" reads as two addresses.
		{"Reply-To", "=?UTF-8?q?Zo=C3=AB,_Help_<help@acme.com>?=, " +
			`"Help Desk" <help@acme.com>, =?UTF-8?q?ok@x.com=0D=0ABcc:_e@x?=`},
	} {
		if got := m.Header.Get(h.key); got != h.raw {
			t.Errorf("%s header = %q; want %q", h.key, got, h.raw)
		}
	}
	if m.Header.Get("Bcc") != "" {
		t.Errorf("a CR/LF in Reply-To started a Bcc header: %q", m.Header.Get("Bcc"))
	}
}

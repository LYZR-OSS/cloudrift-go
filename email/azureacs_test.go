package email

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// fakeACS records the senderAddress of each emails:send request.
func fakeACS(t *testing.T) (*AzureACSBackend, <-chan string) {
	t.Helper()
	ch := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			SenderAddress string `json:"senderAddress"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("decoding the send request: %v", err)
		}
		ch <- req.SenderAddress
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"acs-id"}`))
	}))
	t.Cleanup(srv.Close)
	b, err := NewAzureACS(Config{ConnectionString: "endpoint=" + srv.URL + ";accesskey=" + b64key})
	if err != nil {
		t.Fatal(err)
	}
	return b, ch
}

func TestACSSenderAddressIsBare(t *testing.T) {
	for sender, want := range map[string]string{
		"ops@example.com":               "ops@example.com",
		"Ops Team <ops@example.com>":    "ops@example.com",
		`"Ops, Team" <ops@example.com>`: "ops@example.com",
		// A charset net/mail cannot decode; the name is dropped anyway.
		"=?windows-1252?q?Caf=E9?= <ops@example.com>": "ops@example.com",
	} {
		b, got := fakeACS(t)
		if _, err := b.Send(context.Background(), EmailMessage{From: sender,
			To: []string{"bob@example.com"}, Subject: "s", BodyText: "x"}); err != nil {
			t.Fatalf("%q: Send: %v", sender, err)
		}
		if addr := <-got; addr != want {
			t.Errorf("%q: senderAddress = %q; want %q", sender, addr, want)
		}
	}
}

func TestACSInvalidSender(t *testing.T) {
	b, got := fakeACS(t)
	_, err := b.Send(context.Background(), EmailMessage{From: "ops <ops@example.com",
		To: []string{"bob@example.com"}, Subject: "s", BodyText: "x"})
	if !errors.Is(err, core.ErrEmail) || errors.Is(err, core.ErrEmailSend) {
		t.Errorf("err = %v; want core.ErrEmail", err)
	}
	select {
	case <-got:
		t.Error("an invalid sender reached ACS")
	default:
	}
}

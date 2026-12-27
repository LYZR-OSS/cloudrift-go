package storage

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestS3CompatibleRequiresEndpointAndCredentials(t *testing.T) {
	for _, cfg := range []Config{
		{AWSAccessKeyID: "k", AWSSecretAccessKey: "s"},
		{EndpointURL: "http://h", AWSSecretAccessKey: "s"},
		{EndpointURL: "http://h", AWSAccessKeyID: "k"},
	} {
		if _, err := New(context.Background(), "s3_compatible", cfg); !errors.Is(err, core.ErrStorage) {
			t.Errorf("%+v: err = %v; want core.ErrStorage", cfg, err)
		}
	}
}

func TestPresignedURLHost(t *testing.T) {
	cfg := Config{Bucket: "files", EndpointURL: "http://seaweedfs:8333", AWSAccessKeyID: "k", AWSSecretAccessKey: "s"}
	for public, want := range map[string]string{
		"":                          "seaweedfs:8333",
		"https://files.example.com": "files.example.com",
	} {
		cfg.PublicEndpointURL = public
		b, err := New(context.Background(), "s3_compatible", cfg)
		if err != nil {
			t.Fatal(err)
		}
		signed, err := b.PresignedURL(context.Background(), "a/b.txt", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		u, err := url.Parse(signed)
		if err != nil {
			t.Fatal(err)
		}
		if u.Host != want || u.Path != "/files/a/b.txt" {
			t.Errorf("public %q: signed %s", public, signed)
		}
	}
}

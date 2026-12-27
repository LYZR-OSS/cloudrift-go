package messaging

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestElasticMQDefaults(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAREAL")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "real-secret")
	b, err := NewElasticMQ(context.Background(), Config{QueueURL: "http://elasticmq:9324/000000000000/jobs"})
	if err != nil {
		t.Fatal(err)
	}
	opts := b.client.Options()
	if got := aws.ToString(opts.BaseEndpoint); got != "http://elasticmq:9324" {
		t.Errorf("endpoint = %q", got)
	}
	creds, err := opts.Credentials.Retrieve(context.Background())
	if err != nil || creds.AccessKeyID != "elasticmq" {
		t.Errorf("credentials = %q, %v; ambient AWS keys must not be used", creds.AccessKeyID, err)
	}
}

func TestElasticMQRejectsQueueURLWithoutOrigin(t *testing.T) {
	for _, u := range []string{"", "jobs", "elasticmq:9324/000000000000/jobs"} {
		if _, err := New(context.Background(), "elasticmq", Config{QueueURL: u}); !errors.Is(err, core.ErrMessaging) {
			t.Errorf("QueueURL %q: err = %v; want core.ErrMessaging", u, err)
		}
	}
}

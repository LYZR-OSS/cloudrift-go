package integration

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/LYZR-OSS/cloudrift-go/cache"
	"github.com/LYZR-OSS/cloudrift-go/core"
	"github.com/LYZR-OSS/cloudrift-go/document"
	"github.com/LYZR-OSS/cloudrift-go/messaging"
	"github.com/LYZR-OSS/cloudrift-go/storage"
)

// These run against the servers in examples/self-hosted/docker-compose.yml
// (which has no Sentinel) and skip unless their variables are set:
//
//	CLOUDRIFT_ELASTICMQ_URL=http://127.0.0.1:9324
//	CLOUDRIFT_S3_ENDPOINT=http://127.0.0.1:8333
//	CLOUDRIFT_MONGODB_HOST=127.0.0.1:27017
//	CLOUDRIFT_REDIS_URL=redis://default:cloudrift-test@127.0.0.1:6379/0
//	CLOUDRIFT_REDIS_SENTINELS=127.0.0.1:26379   (master name: mymaster)

func selfHosted(t *testing.T, name string) (context.Context, string) {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Skipf("%s is not set", name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx, value
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func TestSelfHostedElasticMQ(t *testing.T) {
	ctx, endpoint := selfHosted(t, "CLOUDRIFT_ELASTICMQ_URL")
	admin := sqs.New(sqs.Options{Region: "us-east-1", BaseEndpoint: aws.String(endpoint),
		Credentials: credentials.NewStaticCredentialsProvider("x", "x", "")})
	name := "go-" + time.Now().Format("150405.000000")[7:]
	dlqURL := aws.ToString(must[*sqs.CreateQueueOutput](t)(admin.CreateQueue(ctx,
		&sqs.CreateQueueInput{QueueName: aws.String(name + "-dlq")})).QueueUrl)
	arn := must[*sqs.GetQueueAttributesOutput](t)(admin.GetQueueAttributes(ctx,
		&sqs.GetQueueAttributesInput{QueueUrl: &dlqURL, AttributeNames: []sqstypes.QueueAttributeName{"QueueArn"}})).Attributes["QueueArn"]
	queueURL := aws.ToString(must[*sqs.CreateQueueOutput](t)(admin.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName:  aws.String(name),
		Attributes: map[string]string{"RedrivePolicy": `{"deadLetterTargetArn":"` + arn + `","maxReceiveCount":3}`},
	})).QueueUrl)
	t.Cleanup(func() {
		for _, u := range []string{queueURL, dlqURL} {
			_, _ = admin.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: aws.String(u)})
		}
	})

	open := func(u string) messaging.Backend {
		return must[messaging.Backend](t)(messaging.New(ctx, "elasticmq", messaging.Config{QueueURL: u}))
	}
	queue, dlq := open(queueURL), open(dlqURL)
	if !queue.HealthCheck(ctx) {
		t.Fatal("unhealthy")
	}

	must[string](t)(queue.Send(ctx, []byte(`{"a":1}`), map[string]string{"k": "v"}, 0))
	msgs := must[[]messaging.Message](t)(queue.Receive(ctx, 1, 2*time.Second))
	if len(msgs) != 1 || string(msgs[0].Body) != `{"a":1}` || msgs[0].Attributes["k"] != "v" {
		t.Fatalf("received %+v", msgs)
	}
	if err := queue.DeadLetter(ctx, msgs[0].ReceiptHandle, "bad payload"); err != nil {
		t.Fatal(err)
	}
	msgs = must[[]messaging.Message](t)(dlq.Receive(ctx, 1, 2*time.Second))
	if len(msgs) != 1 || msgs[0].Attributes["DeadLetterReason"] != "bad payload" {
		t.Fatalf("dead-lettered %+v", msgs)
	}
	if err := dlq.Delete(ctx, msgs[0].ReceiptHandle); err != nil {
		t.Fatal(err)
	}

	must[string](t)(queue.Send(ctx, []byte("later"), nil, 2*time.Second))
	if msgs = must[[]messaging.Message](t)(queue.Receive(ctx, 1, 0)); len(msgs) != 0 {
		t.Fatalf("delayed message arrived early: %+v", msgs)
	}
	if msgs = must[[]messaging.Message](t)(queue.Receive(ctx, 1, 6*time.Second)); len(msgs) != 1 {
		t.Fatal("delayed message never arrived")
	}
	if err := queue.Delete(ctx, msgs[0].ReceiptHandle); err != nil {
		t.Fatal(err)
	}

	must[[]string](t)(queue.SendBatch(ctx, []messaging.OutgoingMessage{{Body: []byte("1")}, {Body: []byte("2")}}))
	if n := must[int64](t)(queue.GetQueueDepth(ctx)); n != 2 {
		t.Fatalf("depth = %d; want 2", n)
	}
	if err := queue.Purge(ctx); err != nil {
		t.Fatal(err)
	}
	if n := must[int64](t)(queue.GetQueueDepth(ctx)); n != 0 {
		t.Fatalf("depth after purge = %d", n)
	}
	if _, err := open(queueURL+"-missing").Send(ctx, []byte("x"), nil, 0); !errors.Is(err, core.ErrQueueNotFound) {
		t.Fatalf("missing queue: err = %v; want core.ErrQueueNotFound", err)
	}
}

func TestSelfHostedStorage(t *testing.T) {
	ctx, endpoint := selfHosted(t, "CLOUDRIFT_S3_ENDPOINT")
	bucket := "go-" + time.Now().Format("150405.000000")[7:]
	admin := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(endpoint), UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("cloudrift", "cloudrift-test", "")})
	must[*s3.CreateBucketOutput](t)(admin.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &bucket}))
	t.Cleanup(func() {
		_, _ = admin.DeleteBucket(context.Background(), &s3.DeleteBucketInput{Bucket: &bucket})
	})
	// The same server under another host name stands in for a public address.
	public := strings.Replace(endpoint, "127.0.0.1", "localhost", 1)
	st := must[storage.Backend](t)(storage.New(ctx, "s3_compatible", storage.Config{
		Bucket: bucket, EndpointURL: endpoint, PublicEndpointURL: public,
		AWSAccessKeyID: "cloudrift", AWSSecretAccessKey: "cloudrift-test"}))

	const key = "dir/a b+ü.txt"
	data := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	must[string](t)(st.Upload(ctx, key, data, "text/plain"))
	if got := must[[]byte](t)(st.Download(ctx, key)); !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d bytes; want the %d uploaded", len(got), len(data))
	}
	must[string](t)(st.Copy(ctx, key, "copy"))
	must[string](t)(st.UploadStream(ctx, "stream", bytes.NewReader(data), ""))
	if got := must[[]byte](t)(st.Download(ctx, "stream")); !bytes.Equal(got, data) {
		t.Fatalf("streamed object has %d bytes; want %d", len(got), len(data))
	}
	keys := must[[]string](t)(st.List(ctx, ""))
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"copy", key, "stream"}) {
		t.Fatalf("keys = %q", keys)
	}

	signed := must[string](t)(st.PresignedURL(ctx, key, time.Minute))
	if !strings.HasPrefix(signed, public) {
		t.Fatalf("signed %s; want host %s", signed, public)
	}
	resp := must[*http.Response](t)(http.Get(signed))
	defer resp.Body.Close()
	if body := must[[]byte](t)(io.ReadAll(resp.Body)); resp.StatusCode != 200 || !bytes.Equal(body, data) {
		t.Fatalf("presigned GET: %d, %d bytes", resp.StatusCode, len(body))
	}

	for _, k := range keys {
		if err := st.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.Download(ctx, key); !errors.Is(err, core.ErrObjectNotFound) {
		t.Fatalf("deleted object: err = %v; want core.ErrObjectNotFound", err)
	}
}

func TestSelfHostedMongoDB(t *testing.T) {
	ctx, host := selfHosted(t, "CLOUDRIFT_MONGODB_HOST")
	client, err := document.New("mongodb", document.Config{
		Host: host, Username: "cloudrift", Password: "cloudrift te+st/@"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(ctx)
	db := client.Database("go_" + time.Now().Format("150405.000000")[7:])
	defer db.Drop(ctx)
	if _, err := db.Collection("c").InsertOne(ctx, bson.M{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if n, err := db.Collection("c").CountDocuments(ctx, bson.M{"a": 1}); err != nil || n != 1 {
		t.Fatalf("count = %d, %v", n, err)
	}
}

func TestSelfHostedRedis(t *testing.T) {
	for name, method := range map[string]string{
		"CLOUDRIFT_REDIS_URL": "from_url", "CLOUDRIFT_REDIS_SENTINELS": "from_sentinel",
	} {
		t.Run(method, func(t *testing.T) {
			ctx, value := selfHosted(t, name)
			cfg := cache.Config{URL: value}
			if method == "from_sentinel" {
				cfg = cache.Config{Sentinels: value, MasterName: "mymaster", Password: "cloudrift-test"}
			}
			c := must[cache.Backend](t)(cache.New(ctx, "redis", method, cfg))
			defer c.Close(ctx)
			if err := c.Set(ctx, "cloudrift-go:test", "v", time.Minute); err != nil {
				t.Fatal(err)
			}
			if got := must[[]byte](t)(c.Get(ctx, "cloudrift-go:test")); string(got) != "v" {
				t.Fatalf("got %q", got)
			}
			must[int64](t)(c.Delete(ctx, "cloudrift-go:test"))
		})
	}
}

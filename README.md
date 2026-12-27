# cloudrift-go

Cloud-agnostic abstraction for **storage**, **messaging**, **document databases**, **cache**, **secrets**, **pub/sub**, **email**, and **SQL databases** — built for Lyzr microservices. The Go port of [cloudrift](../README.md) (Python).

- **Context-first.** Every operation takes a `context.Context` and is backed by native Go cloud SDKs (`aws-sdk-go-v2`, `azure-sdk-for-go`, `cloud.google.com/go/pubsub/v2`, `mongo-driver/v2`, `go-redis/v9`, and the standard Go SQL drivers) — connection-pooled, no wrappers.
- **Drop-in providers.** Same interface across AWS, Azure, GCP, and self-hosted backends. Swap `s3` ↔ `azure_blob` (or `sqs` ↔ `azure_bus` ↔ `gcp_pubsub`, `documentdb` ↔ `cosmos` ↔ `firestore`, `redis` ↔ `elasticache` ↔ `azure_redis` ↔ `memorystore`, `ses` ↔ `azure_acs` ↔ `smtp`) by changing one string.
- **Multiple auth methods per provider.** Static keys, IAM roles, profiles, managed identity, service principals, SAS tokens, mTLS, IAM auth, Workload Identity / ADC — pick what your microservice already has.

| Category | Factory | AWS | Azure | GCP | Self-hosted |
|---|---|---|---|---|---|
| Storage | `storage.New` | `s3` | `azure_blob` | — | `s3_compatible` |
| Messaging | `messaging.New` | `sqs` | `azure_bus` | `gcp_pubsub` | `elasticmq` |
| Document DB | `document.New` | `documentdb` | `cosmos` | `firestore` | `mongodb` |
| Cache | `cache.New` | `elasticache` | `azure_redis` | `memorystore` | `redis` |
| Secrets | `secrets.New` | `aws_secrets_manager` | `azure_keyvault` | — | `env` / `file` / `memory` |
| Pub/Sub | `pubsub.New` | `sns` | `azure_eventgrid` | — | — |
| Email | `email.New` | `ses` | `azure_acs` | — | `smtp` |
| SQL | `sql.New` | `postgres` / `mysql` (RDS IAM), `redshift` | `postgres` / `mssql` (Entra) | `postgres` / `mysql` (Cloud SQL IAM) | `postgres` / `mysql` / `mssql` / `oracle` |

> **GCP coverage.** The GCP backends cover the categories the Go services use: messaging, document, and cache. GCS, Secret Manager, and fan-out Pub/Sub exist in the Python library but are not ported yet. GCP has no transactional email service — use `smtp`.

---

## Install

```bash
go get github.com/LYZR-OSS/cloudrift-go
```

Go 1.26+. Import only the categories you use — Go links only what you import, so a service using just the cache never pulls AWS/Azure SDK code into its binary.

---

## Quick start

Every backend is constructed via a factory function and held for the lifetime of the service. Reuse one instance per resource — the underlying client is connection-pooled.

```go
import "github.com/LYZR-OSS/cloudrift-go/storage"

// Construct once at startup
st, err := storage.New(ctx, "s3", storage.Config{
    Bucket:             "my-bucket",
    AWSAccessKeyID:     "AKIA...",
    AWSSecretAccessKey: "...",
    Region:             "us-east-1",
})
if err != nil { ... }

// Use anywhere
_, err = st.Upload(ctx, "docs/hello.txt", []byte("hello world"), "text/plain")
data, err := st.Download(ctx, "docs/hello.txt")
url, err := st.PresignedURL(ctx, "docs/hello.txt", time.Hour)

// Release sockets at shutdown
defer st.Close(ctx)
```

### Configuration via env vars

Pick the provider per environment with a single env var:

```go
st, err := storage.New(ctx, os.Getenv("STORAGE_PROVIDER"), storage.Config{ // "s3" in prod, "azure_blob" in dev
    Bucket:    os.Getenv("STORAGE_BUCKET"),
    Container: os.Getenv("STORAGE_CONTAINER"),
    Region:    os.Getenv("STORAGE_REGION"),
    // ...
})
```

The factory routes to the right auth method based on which credential fields are set (mirroring the Python library's kwargs-presence routing); unset fields are simply ignored.

---

## Self-hosted / bare metal

These providers need no cloud account. [`examples/self-hosted`](examples/self-hosted) is a Docker Compose stack of the servers behind them, and CI tests against it.

```go
storage.New(ctx, "s3_compatible", storage.Config{Bucket: "files",
    EndpointURL: "http://seaweedfs:8333", AWSAccessKeyID: "...", AWSSecretAccessKey: "...",
    PublicEndpointURL: "https://files.example.com"})
messaging.New(ctx, "elasticmq", messaging.Config{QueueURL: "http://elasticmq:9324/000000000000/jobs"})
document.New("mongodb", document.Config{Host: "m1,m2,m3", Username: "u", Password: "p",
    ReplicaSet: "rs0", TLSCAFile: "/etc/ssl/ca.pem"})
cache.New(ctx, "redis", "from_sentinel", cache.Config{
    Sentinels: "s1:26379,s2:26379,s3:26379", MasterName: "mymaster", Password: "..."})
```

- **Storage** is tested against SeaweedFS; Ceph RGW, Garage and others speak the same API. Set `PublicEndpointURL` when browsers cannot reach `EndpointURL`: the host is signed, so a presigned URL cannot be rewritten afterwards.
- **ElasticMQ** speaks the SQS API, with three differences to plan for: it is a **single server with no replication**, it keeps messages **in memory unless `messages-storage` is enabled**, and it has **no authentication**, so keep it on a private network.
- **MongoDB** authentication and TLS are optional, unlike `documentdb`. TLS turns on when a certificate file is set.
- SQL, SMTP and the `env` / `file` secrets backends are self-hosted already. Pub/sub has no self-hosted provider yet.

---

## Storage

```go
// AWS S3
storage.New(ctx, "s3", storage.Config{Bucket: "b", Region: "us-east-1"})       // IAM role
storage.New(ctx, "s3", storage.Config{Bucket: "b", AWSAccessKeyID: "...",      // static keys
    AWSSecretAccessKey: "...", Region: "us-east-1"})
storage.New(ctx, "s3", storage.Config{Bucket: "b", ProfileName: "dev"})        // ~/.aws/credentials

// Azure Blob
storage.New(ctx, "azure_blob", storage.Config{ConnectionString: "...", Container: "c"})
storage.New(ctx, "azure_blob", storage.Config{AccountURL: "https://acct.blob.core.windows.net",
    AccountKey: "...", Container: "c"})
storage.New(ctx, "azure_blob", storage.Config{AccountURL: "...", SASToken: "...", Container: "c"})
storage.New(ctx, "azure_blob", storage.Config{AccountURL: "...", Container: "c"}) // managed identity
storage.New(ctx, "azure_blob", storage.Config{AccountURL: "...", Container: "c",
    TenantID: "...", ClientID: "...", ClientSecret: "..."})                       // service principal
```

**Operations** — same on every backend:

```go
key, err := st.Upload(ctx, key, data, "application/json")
data, err := st.Download(ctx, key)
err = st.Delete(ctx, key)
ok, err := st.Exists(ctx, key)
keys, err := st.List(ctx, "logs/")
for key, err := range st.ListIter(ctx, "logs/") { ... } // lazy, true pagination
url, err := st.PresignedURL(ctx, key, time.Hour)
key, err = st.Copy(ctx, src, dst)
md, err := st.GetMetadata(ctx, key)
key, err = st.UploadStream(ctx, key, reader, "video/mp4")
err = st.Close(ctx)
```

> **Azure note:** `PresignedURL` requires account-key auth (connection string or `AccountKey`) — SAS URLs cannot be minted from managed-identity credentials.

---

## Messaging

```go
import "github.com/LYZR-OSS/cloudrift-go/messaging"

// AWS SQS
q, err := messaging.New(ctx, "sqs", messaging.Config{
    QueueURL: "https://sqs.us-east-1.amazonaws.com/.../q", Region: "us-east-1"})

// Azure Service Bus
q, err := messaging.New(ctx, "azure_bus", messaging.Config{
    ConnectionString: "...", QueueName: "my-queue"})
q, err := messaging.New(ctx, "azure_bus", messaging.Config{
    FullyQualifiedNamespace: "ns.servicebus.windows.net", QueueName: "my-queue"}) // managed identity

// GCP Pub/Sub — a topic to send, a pull subscription to receive
q, err := messaging.New(ctx, "gcp_pubsub", messaging.Config{
    Project: "my-project", Topic: "jobs", Subscription: "jobs-sub"}) // ADC / Workload Identity
q, err := messaging.New(ctx, "gcp_pubsub", messaging.Config{
    Project: "my-project", Topic: "jobs"})                           // send only
```

**Operations**:

Bodies are **raw bytes** (binary-safe — JSON, OTLP protobuf, base64, anything), with optional string attributes (SQS MessageAttributes / Service Bus ApplicationProperties):

```go
// Raw bytes + attributes
id, err := q.Send(ctx, []byte("…otlp bytes…"), map[string]string{"encoding": "otlp_proto"}, 0)
ids, err := q.SendBatch(ctx, []messaging.OutgoingMessage{
    {Body: []byte("a"), Attributes: map[string]string{"k": "v"}},
    {Body: []byte("b")},
})

// JSON convenience for object payloads
id, err = messaging.SendJSON(ctx, q, map[string]any{"action": "process", "id": 42}, nil, 0)

msgs, err := q.Receive(ctx, 10, 20*time.Second) // long-poll
for _, m := range msgs {
    handleJob(m.Body)            // []byte; m.Attributes is map[string]string
    obj, _ := m.JSON()           // decode body as a JSON object when applicable
    err = q.Delete(ctx, m.ReceiptHandle)              // ack
    // or: q.DeadLetter(ctx, m.ReceiptHandle, "bad payload")
}

depth, err := q.GetQueueDepth(ctx)
err = q.Purge(ctx)
err = q.Close(ctx)
```

For cross-account access, set `Config.RoleARN` (+ optional `ExternalID`) on `messaging.New`/`storage.New` — the AWS client assumes the role via STS on top of the base credentials.

> **Dead-lettering:** Azure Service Bus dead-letters natively. SQS has no per-message dead-letter API, so the backend emulates it: it re-sends the message body to the DLQ (from `Config.DLQURL` or the queue's RedrivePolicy) and deletes the original.

**Pub/Sub differences.** Pub/Sub splits a queue into a topic (send) and a pull subscription (receive), so set whichever halves the service uses — calling the other direction returns `core.ErrMessaging`, and a send-only backend never opens a subscriber connection. `Topic`, `Subscription`, and `DeadLetterTopic` take a bare ID or a full `projects/…` name. Where the interface does not map, it says so rather than differing silently:

| Operation | On Pub/Sub |
|---|---|
| `Send` with a delay | `core.ErrNotImplemented` — Pub/Sub has no delayed delivery (use Cloud Tasks) |
| `GetQueueDepth` | `core.ErrNotImplemented` — backlog is the Cloud Monitoring metric `subscription/num_undelivered_messages` |
| `Receive` `waitTime` | Bounds the Pull RPC (3s when 0); an idle pull returns an empty slice, like an SQS long poll |
| `DeadLetter` | Emulated like SQS — publish to `Config.DeadLetterTopic`, then ack; requires `DeadLetterTopic` |
| `Purge` | Seeks the subscription to now |
| `HealthCheck` | `TestIamPermissions` for `pubsub.topics.publish` / `pubsub.subscriptions.consume`, which needs no extra role — an identity with only `roles/pubsub.publisher` / `roles/pubsub.subscriber` reports healthy |

**GCP identity.** Application Default Credentials by default (`GOOGLE_APPLICATION_CREDENTIALS` → gcloud ADC file → metadata server), so the same code runs under GKE Workload Identity, on Cloud Run, and on a laptop after `gcloud auth application-default login`. Pin an identity with `ServiceAccountFile` or `ServiceAccountJSON` (a key held in memory), or set `PreferMetadata: true` to skip ADC so a stray `GOOGLE_APPLICATION_CREDENTIALS` cannot shadow the workload identity. The clients honor `PUBSUB_EMULATOR_HOST`.

---

## Document Database

`document.New` is a connection factory: it returns a configured `*mongo.Client` from the official [MongoDB Go driver](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2/mongo) regardless of provider — AWS DocumentDB, Azure Cosmos DB (MongoDB API), and Firestore with MongoDB compatibility all speak the MongoDB wire protocol. You get the driver's full native API: typed decoding, transactions, bulk writes, change streams, aggregation.

```go
import "github.com/LYZR-OSS/cloudrift-go/document"

// AWS DocumentDB (MongoDB-compatible)
client, err := document.New("documentdb", document.Config{
    URI:       "mongodb://user:pass@cluster.docdb.amazonaws.com:27017/?tls=true",
    TLSCAFile: "/etc/ssl/rds-ca-bundle.pem",
    MaxPoolSize: 200,
})
client, err := document.New("documentdb", document.Config{ // or host/port credentials
    Host: "cluster.docdb.amazonaws.com", Port: 27017, Username: "u", Password: "p"})
client, err := document.New("documentdb", document.Config{ // or mTLS
    Host: "cluster.docdb.amazonaws.com", Port: 27017, Username: "u", Password: "p",
    TLSCertKeyFile: "/etc/ssl/client.pem"})

// Azure Cosmos DB (MongoDB API)
client, err := document.New("cosmos", document.Config{ConnectionString: "mongodb://..."})
client, err := document.New("cosmos", document.Config{Account: "myacct", AccountKey: "..."})

// Firestore with MongoDB compatibility
client, err := document.New("firestore", document.Config{ // OIDC as the workload identity — no secret
    UID: "f116f93a-519c-...", Location: "nam5", Database: "mydb"})
client, err := document.New("firestore", document.Config{ // SCRAM-SHA-256
    UID: "...", Location: "nam5", Database: "mydb", Username: "u", Password: "p"})
client, err := document.New("firestore", document.Config{ // gcloud firestore databases connection-string
    ConnectionString: "mongodb://...firestore.goog:443/mydb?..."})
```

**Operations** — the native driver API, identical on every provider:

```go
import "go.mongodb.org/mongo-driver/v2/bson"

coll := client.Database("lyzr").Collection("users")

res, err := coll.InsertOne(ctx, bson.M{"name": "Alice", "age": 30})
err = coll.FindOne(ctx, bson.M{"name": "Alice"}).Decode(&user)
cur, err := coll.Find(ctx, bson.M{"age": bson.M{"$gte": 18}})
n, err := coll.UpdateOne(ctx, bson.M{"_id": res.InsertedID},
    bson.M{"$set": bson.M{"age": 31}})

err = client.Disconnect(ctx) // lifecycle is caller-managed; call at shutdown
```

> **Cosmos note:** key-based auth only (connection string or account + key) — Cosmos for MongoDB (RU) does not accept Azure AD tokens at the wire-protocol layer. `Account` + `AccountKey` builds the URI with the Cosmos-required parameters (`ssl`, `replicaSet=globaldb`, `retryWrites=false`).

> **Firestore note:** this is a database in **MongoDB compatibility mode** (Enterprise edition), not classic Firestore. `UID` is the UUID in the endpoint host, not the database ID. Firestore's mandatory `loadBalanced=true`, `tls=true`, `retryWrites=false` are applied on every path, including your own URI, and a URI carrying no credentials — such as gcloud's default `connection-string` output — gets OIDC, since Firestore rejects every unauthenticated operation (on first use, not at startup). One endpoint serves exactly one database: select `client.Database(cfg.Database)` — any other name fails, lazily, on first use. Grant `roles/datastore.user`.

---

## Cache

```go
import "github.com/LYZR-OSS/cloudrift-go/cache"

// Self-hosted Redis
c, err := cache.New(ctx, "redis", "from_url", cache.Config{URL: "redis://localhost:6379/0"})
c, err := cache.New(ctx, "redis", "from_credentials", cache.Config{
    Host: "redis.internal", Port: 6379, Password: "...", DB: 0})

// AWS ElastiCache
c, err := cache.New(ctx, "elasticache", "from_auth_token", cache.Config{
    Host: "my-cluster.cache.amazonaws.com", AuthToken: "..."})
c, err := cache.New(ctx, "elasticache", "from_iam_auth", cache.Config{
    Host: "my-cluster.cache.amazonaws.com",
    Username: "lyzr-app", Region: "us-east-1"}) // SigV4 + auto-refresh

// Azure Cache for Redis
c, err := cache.New(ctx, "azure_redis", "from_access_key", cache.Config{
    Host: "my-cache.redis.cache.windows.net", AccessKey: "..."})
c, err := cache.New(ctx, "azure_redis", "from_managed_identity", cache.Config{
    Host: "my-cache.redis.cache.windows.net", Username: "lyzr-app"})

// GCP Memorystore for Redis
c, err := cache.New(ctx, "memorystore", "from_server_ca_cert", cache.Config{ // in-transit encryption, port 6378
    Host: "10.0.0.3", AuthString: "...", CACerts: "/mnt/memorystore/ca.pem"})
c, err := cache.New(ctx, "memorystore", "from_auth_string", cache.Config{    // plaintext instance, port 6379
    Host: "10.0.0.3", AuthString: "..."})
```

> **Memorystore note:** AUTH and in-transit encryption are both opt-in on Memorystore (unlike ElastiCache and Azure), so `from_auth_string` defaults to plaintext. With encryption on, the instance listens on **6378** and presents a certificate from a per-instance CA that is not in the system trust store, so `from_server_ca_cert` requires `CACerts` — include every CA from `gcloud redis instances describe` (an instance carries two during a rotation). The Python library's `from_iam_auth` (Redis Cluster / Valkey only) is not ported.

**Operations** — KV, hash, set, list, counters:

```go
err = c.Set(ctx, "session:abc", data, time.Hour)
val, err := c.Get(ctx, "session:abc") // nil, nil if missing
n, err := c.Delete(ctx, "session:abc")

n, err = c.HSet(ctx, "user:1", "name", "Alice")
fields, err := c.HGetAll(ctx, "user:1")

added, err := c.SAdd(ctx, "dau:2026-06-10", userID) // returns newly-added count (dedup signal)
common, err := c.SInter(ctx, "dau:2026-06-09", "dau:2026-06-10")

n, err = c.LPush(ctx, "jobs", "job-1", "job-2")
batch, err := c.LRange(ctx, "jobs", 0, 99)

n, err = c.Incr(ctx, "hits:home")

// Atomic multi-command round trip (MULTI/EXEC)
err = c.Pipeline(ctx, func(p cache.Pipeliner) {
    p.SAdd("dau:2026-06-10", userID)
    p.Expire("dau:2026-06-10", 48*time.Hour)
})

err = c.Close(ctx)
```

---

## Secrets

```go
import "github.com/LYZR-OSS/cloudrift-go/secrets"

sm, err := secrets.New(ctx, "aws_secrets_manager", secrets.Config{Region: "us-east-1"}) // IAM
kv, err := secrets.New(ctx, "azure_keyvault", secrets.Config{
    VaultURL: "https://myvault.vault.azure.net"}) // managed identity

// Non-cloud backends — same interface, no secrets manager required (dev, on-prem, CI, tests):
env, err := secrets.New(ctx, "env", secrets.Config{Prefix: "SECRET_"})        // read SECRET_<name> env vars
file, err := secrets.New(ctx, "file", secrets.Config{FilePath: "/run/secrets.json"}) // JSON {name: value}
mem, err := secrets.New(ctx, "memory", secrets.Config{                         // in-memory (alias "local")
    Mapping: map[string]string{"db-password": "s3cret"}})

val, err := sm.GetSecret(ctx, "db-password")
cfg, err := sm.GetSecretJSON(ctx, "db-config")
err = sm.SetSecret(ctx, "db-password", "s3cret")
err = sm.DeleteSecret(ctx, "db-password")
names, err := sm.ListSecrets(ctx, "db-")
```

---

## Pub/Sub

```go
import "github.com/LYZR-OSS/cloudrift-go/pubsub"

ps, err := pubsub.New(ctx, "sns", pubsub.Config{Region: "us-east-1"})
ps, err := pubsub.New(ctx, "azure_eventgrid", pubsub.Config{
    Endpoint: "https://topic.region.eventgrid.azure.net/api/events", AccessKey: "..."})

id, err := ps.Publish(ctx, topicARN, `{"event": "user.created"}`,
    map[string]string{"source": "auth-svc"})
ids, err := ps.PublishBatch(ctx, topicARN, []pubsub.BatchMessage{
    {Message: `{"n": 1}`}, {Message: `{"n": 2}`},
}) // SNS chunks at the 10-entry batch limit automatically
```

---

## Email

```go
import "github.com/LYZR-OSS/cloudrift-go/email"

// AWS SES (SESv2)
em, err := email.New(ctx, "ses", email.Config{
    Region: "us-east-1", DefaultFrom: "noreply@example.com"})                  // IAM role / env
em, err := email.New(ctx, "ses", email.Config{AWSAccessKeyID: "AKIA...",       // static keys
    AWSSecretAccessKey: "...", Region: "us-east-1", DefaultFrom: "noreply@example.com"})
em, err := email.New(ctx, "ses", email.Config{ProfileName: "dev",              // ~/.aws profile
    Region: "us-east-1", DefaultFrom: "noreply@example.com"})

// Azure Communication Services (talks to the ACS REST API; no Go SDK needed)
em, err := email.New(ctx, "azure_acs", email.Config{                           // access-key signing
    ConnectionString: "endpoint=https://x.communication.azure.com;accesskey=...",
    DefaultFrom: "DoNotReply@example.com"})
em, err := email.New(ctx, "azure_acs", email.Config{                           // managed identity
    Endpoint: "https://x.communication.azure.com", DefaultFrom: "DoNotReply@example.com"})
em, err := email.New(ctx, "azure_acs", email.Config{                           // service principal
    Endpoint: "https://x.communication.azure.com", TenantID: "...",
    ClientID: "...", ClientSecret: "...", DefaultFrom: "DoNotReply@example.com"})

// Raw SMTP (SendGrid, Mailgun, Postmark, Office365, MailHog, ...)
em, err := email.New(ctx, "smtp", email.Config{Host: "smtp.sendgrid.net",      // STARTTLS, port 587 (default)
    Username: "apikey", Password: "...", DefaultFrom: "noreply@example.com"})
em, err := email.New(ctx, "smtp", email.Config{Mode: "tls", Host: "smtp.example.com", // implicit TLS
    Port: 465, Username: "user", Password: "pw", DefaultFrom: "noreply@example.com"})
em, err := email.New(ctx, "smtp", email.Config{Mode: "plaintext",              // MailHog / Mailpit (dev)
    Host: "localhost", Port: 1025, DefaultFrom: "noreply@example.test"})
```

**Operations** — same on every backend. Build an `EmailMessage`; `From` falls back to `Config.DefaultFrom` when empty, and at least one of `BodyText` / `BodyHTML` must be set:

```go
id, err := em.Send(ctx, email.EmailMessage{
    To:       []string{"alice@example.com"},
    Subject:  "Welcome",
    BodyText: "Plain text body",
    BodyHTML: "<p>HTML body</p>",
    Cc:       []string{"bob@example.com"},
    Bcc:      []string{"audit@example.com"}, // envelope-only, never in headers
    ReplyTo:  []string{"support@example.com"},
    Attachments: []email.Attachment{{
        Filename: "welcome.pdf", Content: pdfBytes, ContentType: "application/pdf"}},
    Headers: map[string]string{"X-Campaign": "welcome-v2"},
})

ids, err := em.SendBatch(ctx, []email.EmailMessage{ // loops Send by default
    {To: []string{"alice@example.com"}, Subject: "hi",  BodyText: "hi"},
    {To: []string{"bob@example.com"},   Subject: "hi2", BodyHTML: "<b>hi2</b>"},
})

ok := em.HealthCheck(ctx)
err = em.Close(ctx)
```

> **Default sender.** Each backend takes a `DefaultFrom` in its config; calls that leave `EmailMessage.From` empty fall back to it. The sender may carry a display name (`"Ops Team <ops@example.com>"`, non-ASCII names included), and on `smtp` so may each recipient: the envelope (`MAIL FROM`, `RCPT TO`) gets the bare address and the headers the full form, with the name RFC 2047-encoded where needed. On `smtp`, an address with a UTF-8 local part or domain is written as UTF-8 (RFC 6532), which needs a server that supports SMTPUTF8. SES does not support SMTPUTF8, so on `ses` the local part must be ASCII and a non-ASCII domain Punycode-encoded ([SES `Destination`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_Destination.html)). `azure_acs` sends only the address: the display name comes from the sender username configured in Azure. A sender (and on `smtp`, each recipient and Reply-To address) with `<`, `>` or a control character that does not parse as one RFC 5322 address is rejected with `core.ErrEmail`; any other that does not parse (a local user such as `root`) goes out unchanged. On `ses` and `azure_acs`, recipients and Reply-To addresses are passed to the provider as given. SES requires the sender (address or domain) to be verified; ACS requires the sending domain to be linked to the resource.

> **SMTP sessions.** On `smtp` the context passed to `Send` or `HealthCheck` bounds the whole session, not only the dial: when it ends, a server that stops answering mid-conversation is cut off and the call fails with `core.ErrEmailSend`. The context is the only limit on a session, so pass one with a deadline: with `context.Background()`, a server that accepts the connection and never greets holds `Send` forever. Set `Config.DialContext` to open the connection yourself, for example to refuse internal addresses when the host comes from a user; the backend calls it with `"tcp"` and `host:port`, and an error it returns fails the send with `core.ErrEmailSend`. That `host` is the configured name, not the address it resolves to, so a check on the name is open to DNS rebinding: the name can pass the check and then resolve to an internal address when dialed. Check the address actually dialed instead, for example with a `net.Dialer` whose `Control` func rejects private, loopback and link-local IPs.

---

## SQL

`sql.New` returns a `Backend` over the standard `database/sql` package, so any query code written for `*sql.DB` works unchanged. Drivers: [pgx](https://github.com/jackc/pgx) (PostgreSQL, Redshift), [go-sql-driver/mysql](https://github.com/go-sql-driver/mysql), [go-mssqldb](https://github.com/microsoft/go-mssqldb) (SQL Server, Azure SQL), and [go-ora](https://github.com/sijms/go-ora) (Oracle, pure Go).

```go
import cloudsql "github.com/LYZR-OSS/cloudrift-go/sql"

// Static credentials or a URL (every engine)
db, err := cloudsql.New(ctx, "postgres", "from_credentials", cloudsql.Config{
    Host: "db.internal", Username: "app", Password: "...", Database: "app"})
db, err := cloudsql.New(ctx, "mysql", "from_url", cloudsql.Config{
    URL: "mysql://app:...@db.internal:3306/app"})
db, err := cloudsql.New(ctx, "oracle", "from_credentials", cloudsql.Config{
    Host: "ora.internal", Username: "app", Password: "...", ServiceName: "ORCLPDB1"})

// AWS RDS / Aurora IAM auth (PostgreSQL, MySQL) — a fresh SigV4 token per connection
db, err := cloudsql.New(ctx, "postgres", "from_iam_auth", cloudsql.Config{
    Host: "app.cluster-xyz.us-east-1.rds.amazonaws.com", Username: "app_iam",
    Database: "app", Region: "us-east-1"})

// Azure Entra (PostgreSQL Flexible Server, Azure SQL)
db, err := cloudsql.New(ctx, "postgres", "from_entra_managed_identity", cloudsql.Config{
    Host: "app.postgres.database.azure.com", Username: "app-identity", Database: "app"})
db, err := cloudsql.New(ctx, "mssql", "from_entra_service_principal", cloudsql.Config{
    Host: "app.database.windows.net", Database: "app",
    TenantID: "...", ClientID: "...", ClientSecret: "..."})

// GCP Cloud SQL IAM auth (PostgreSQL, MySQL) — ADC, a key file/JSON, or the metadata server
db, err := cloudsql.New(ctx, "postgres", "from_gcp_iam_auth", cloudsql.Config{
    Host: "10.0.0.5", Username: "app@my-project.iam", Database: "app"})

// SQL Server with a self-signed certificate: pin it instead of trusting every certificate
db, err := cloudsql.New(ctx, "mssql", "from_credentials", cloudsql.Config{
    Host: "mssql.internal", Username: "sa", Password: "...", Database: "app",
    ServerCertificate: string(pemBytes)}) // the certificate's PEM contents, e.g. from os.ReadFile
```

| Provider | Auth methods |
|---|---|
| `postgres` / `postgresql` / `redshift` | `from_credentials`, `from_url`, `from_iam_auth`, `from_entra_managed_identity`, `from_gcp_iam_auth` |
| `mysql` | `from_credentials`, `from_url`, `from_iam_auth`, `from_gcp_iam_auth` |
| `mssql` / `azuresql` / `sqlserver` | `from_credentials`, `from_entra_service_principal`, `from_entra_managed_identity` |
| `oracle` | `from_credentials` |

**Operations** — the same on every engine:

```go
rows, err := db.DB().QueryContext(ctx, "SELECT id FROM users WHERE org = $1", org) // the shared *sql.DB

conn, err := db.Connect(ctx) // one leased connection (*sql.Conn); return it with conn.Close()
defer conn.Close()

ok := db.HealthCheck(ctx)
err = db.Close(ctx)
```

Token auth (IAM, Entra, Cloud SQL) mints the token when each physical connection opens, never per query, so long-lived pools keep working after a token expires. Token modes send the token only to a verified server: PostgreSQL defaults to `sslmode=verify-full`, MySQL to `tls=true` (plus the cleartext plugin the token needs), and SQL Server to `Encrypt=yes` with `TrustServerCertificate=no`. Azure certificates verify against the system trust store. RDS and Cloud SQL certificates chain to provider CAs that are not in it, so pass the CA:

```go
// RDS PostgreSQL: the RDS CA bundle (https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem)
ConnectKwargs: map[string]string{"sslrootcert": "/etc/ssl/rds-global-bundle.pem"}
// Cloud SQL PostgreSQL: the instance's server CA; its certificates do not name the IP, so verify-ca
ConnectKwargs: map[string]string{"sslmode": "verify-ca", "sslrootcert": "/etc/ssl/cloudsql-server-ca.pem"}
// MySQL: register a tls.Config holding the CA with mysql.RegisterTLSConfig("rds", cfg), then
ConnectKwargs: map[string]string{"tls": "rds"}
```

This is stricter than the Python library, which encrypts without verifying (`sslmode=require`, `ssl_disabled=False`). That weaker mode stays available as an explicit `ConnectKwargs` setting. `ConnectKwargs` passes driver options through (libpq keywords for PostgreSQL, DSN parameters for MySQL, connection-string keys for SQL Server, URL options for Oracle).

**PostgreSQL extras.** `*sql.PostgresBackend` also exposes a native [pgxpool](https://pkg.go.dev/github.com/jackc/pgx/v5/pgxpool) that uses the same token hook through `BeforeConnect`:

```go
pg := db.(*cloudsql.PostgresBackend)
pool, err := pg.Pool(ctx)       // built once, closed by db.Close; sized by PoolMinSize / PoolMaxSize
cfg, err := pg.PoolConfig()     // or build your own pool from the config
url, err := pg.URL("postgresql+psycopg") // static-credential URL for other tools
```

> **Databricks** ships as its own module, because its driver needs Go 1.27.3 and a large Arrow/Thrift dependency tree:
>
> ```go
> import "github.com/LYZR-OSS/cloudrift-go/sql/databricks"
>
> db, err := databricks.New(ctx, "from_token", cloudsql.Config{
>     Host: "adb-123.azuredatabricks.net", HTTPPath: "/sql/1.0/warehouses/abc",
>     Token: "dapi...", Catalog: "main", Schema: "sales"})
> ```

---

## Errors

All backends translate provider-native errors into one hierarchy under `core`, built on wrapped sentinel errors — match with `errors.Is` at any level:

```go
import "github.com/LYZR-OSS/cloudrift-go/core"

data, err := st.Download(ctx, "missing.txt")
switch {
case errors.Is(err, core.ErrObjectNotFound):  // specific
case errors.Is(err, core.ErrStorage):         // any storage error
case errors.Is(err, core.ErrCloudRift):       // any cloudrift error
}
```

Specific errors per category: `ErrObjectNotFound`/`ErrStoragePermission`, `ErrQueueNotFound`/`ErrMessageSend`, `ErrDocumentConnection`, `ErrCacheConnection`/`ErrCacheKeyNotFound`, `ErrSecretNotFound`/`ErrSecretPermission`, `ErrTopicNotFound`/`ErrPublish`, `ErrEmailSend`/`ErrRecipientRejected`/`ErrSenderUnverified`/`ErrEmailThrottled`, `ErrSQLConnection`/`ErrSQLAuth` (a token could not be minted). Operations a provider cannot honor return `core.ErrNotImplemented`. The document package returns a native `*mongo.Client`, so operation errors come from the MongoDB driver directly; likewise SQL query errors come from the `database/sql` driver.

---

## Connection pooling & lifecycle

Every backend holds **one long-lived client** reused across all operations:

- **Don't** call `storage.New(...)` inside a request handler.
- **Do** construct it once at startup and share it (struct field, DI container, or package-level singleton).
- Release sockets at shutdown with `backend.Close(ctx)`. (AWS/Azure HTTP-based backends are no-op closes; Redis, Mongo, Service Bus, Pub/Sub, and SQL actually tear down connections.)
- **SQL pooling is opt-in**, as in the Python library. Without `Config.Pool`, `Connect` opens a new physical connection per lease and closes it on `conn.Close()`; with `Pool: true`, up to `PoolMaxSize` (default 10) connections stay open and are reused. `PoolMinSize` applies to the pgx pool only. Without `Pool`, the number of open connections is not capped either, so a burst of concurrent queries opens a burst of connections (each a TCP, TLS, and auth round trip, plus a token for token auth): set `Pool` for services that query concurrently.

---

## Testing

```bash
go test ./...
```

The cache suite runs against an in-process [miniredis](https://github.com/alicebob/miniredis) (the Go analogue of the Python suite's fakeredis), so no real cloud credentials are needed. AWS backends accept `Config.EndpointURL` for LocalStack/MinIO-style integration testing. Pub/Sub runs against the client library's in-process fake (`pstest`) through `PUBSUB_EMULATOR_HOST`, and every Firestore URI is parsed with the MongoDB driver's own connection-string parser, so a malformed URI fails in tests rather than at connect time.

The live SQL suite runs against real servers and skips unless their URLs are set:

```bash
CLOUDRIFT_POSTGRES_URL=postgresql://user:pass@127.0.0.1:5432/db \
CLOUDRIFT_MYSQL_URL=mysql://user:pass@127.0.0.1:3306/db \
  go test ./integration ./sql -run 'SQL|Live'
```

The self-hosted suite does the same. The Sentinel test needs a group of your own.

```bash
./examples/self-hosted/wait.sh
CLOUDRIFT_ELASTICMQ_URL=http://127.0.0.1:9324 \
CLOUDRIFT_S3_ENDPOINT=http://127.0.0.1:8333 \
CLOUDRIFT_MONGODB_HOST=127.0.0.1:27017 \
CLOUDRIFT_REDIS_URL=redis://default:cloudrift-test@127.0.0.1:6379/0 \
  go test ./integration -run SelfHosted
```

The Databricks module has its own tests: `cd sql/databricks && go test ./...`.

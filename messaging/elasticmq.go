package messaging

import (
	"context"
	"fmt"
	"net/url"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// NewElasticMQ connects to a self-hosted ElasticMQ server over the SQS API.
//
// cfg.EndpointURL defaults to the origin of cfg.QueueURL; set it when the server
// is behind a path prefix. ElasticMQ does not check credentials, but the SDK must
// sign with something: fixed placeholders keep it from looking for (and signing
// with) ambient AWS credentials.
func NewElasticMQ(ctx context.Context, cfg Config) (*AWSSQSBackend, error) {
	if cfg.EndpointURL == "" {
		u, err := url.Parse(cfg.QueueURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("%w: QueueURL must be a full http(s) URL for ElasticMQ, got %q",
				core.ErrMessaging, cfg.QueueURL)
		}
		cfg.EndpointURL = u.Scheme + "://" + u.Host
	}
	if cfg.AWSAccessKeyID == "" {
		cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey = "elasticmq", "elasticmq"
	}
	cfg.ProfileName, cfg.RoleARN = "", ""
	return NewSQS(ctx, cfg)
}

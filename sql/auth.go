package sql

import (
	"context"
	"fmt"
	"net"
	"strconv"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// rdsIAMToken returns a tokenFunc that signs an RDS/Aurora IAM auth token —
// a SigV4-presigned "connect" URL valid for 15 minutes — for each new
// connection. Python's boto3 generate_db_auth_token. AWS credentials come
// from the default chain (env, shared config, web identity, ECS/EC2 role),
// as boto3.client("rds") does; the presign itself is local, no network call.
func rdsIAMToken(ctx context.Context, host string, port int, user, region string) (tokenFunc, error) {
	if region == "" {
		return nil, fmt.Errorf("%w: from_iam_auth requires Region", core.ErrSQL)
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("%w: failed to load AWS configuration for RDS IAM auth: %w", core.ErrSQLAuth, err)
	}
	endpoint := net.JoinHostPort(host, strconv.Itoa(port))
	return func(ctx context.Context) (string, error) {
		tok, err := auth.BuildAuthToken(ctx, endpoint, region, user, awsCfg.Credentials)
		if err != nil {
			return "", fmt.Errorf("%w: failed to generate RDS IAM auth token: %w", core.ErrSQLAuth, err)
		}
		return tok, nil
	}, nil
}

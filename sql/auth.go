package sql

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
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

// Entra (Azure AD) token scopes: the access token replaces the password.
const (
	// Azure Database for PostgreSQL (and MySQL) flexible server.
	entraOSSRDBMSScope = "https://ossrdbms-aad.database.windows.net/.default"
	// Azure SQL Database / SQL Server.
	entraSQLScope = "https://database.windows.net/.default"
)

// entraToken returns a tokenFunc that asks cred for an access token for scope
// on each new connection. azidentity caches the token and refreshes it before
// expiry, so a connection always gets a valid one without a round trip per
// connect.
func entraToken(cred azcore.TokenCredential, scope, engine string) tokenFunc {
	return func(ctx context.Context) (string, error) {
		tk, err := cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{scope}})
		if err != nil {
			return "", fmt.Errorf("%w: failed to acquire Entra token for %s: %w", core.ErrSQLAuth, engine, err)
		}
		return tk.Token, nil
	}
}

package sql

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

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

// cloudSQLLoginScope is the only scope Cloud SQL IAM database authentication
// accepts — notably not cloud-platform: a token minted for the broad scope
// is rejected at login.
const cloudSQLLoginScope = "https://www.googleapis.com/auth/sqlservice.login"

// gcpIdentity selects the Google identity for Cloud SQL IAM auth. Routing
// mirrors Python's core.gcp_credentials.build_credentials and the messaging
// package: ServiceAccountJSON > ServiceAccountFile > PreferMetadata >
// Application Default Credentials.
type gcpIdentity struct {
	file           string
	json           string
	preferMetadata bool
}

func (id gcpIdentity) validate() error {
	switch {
	case id.file != "" && id.json != "":
		return fmt.Errorf("%w: set ServiceAccountFile or ServiceAccountJSON, not both", core.ErrSQL)
	case id.preferMetadata && (id.file != "" || id.json != ""):
		return fmt.Errorf("%w: PreferMetadata reads the attached service account from the metadata server; "+
			"it cannot be combined with an explicit service account", core.ErrSQL)
	}
	return nil
}

// buildCloudSQLTokenSource builds the token source for id with the Cloud SQL
// login scope. A variable so tests can observe what is built and when.
var buildCloudSQLTokenSource = func(id gcpIdentity) (oauth2.TokenSource, error) {
	// The context outlives this call: token refreshes made later use it.
	ctx := context.Background()
	switch {
	case id.json != "":
		creds, err := google.CredentialsFromJSONWithType(ctx, []byte(id.json), google.ServiceAccount, cloudSQLLoginScope)
		if err != nil {
			return nil, err
		}
		return creds.TokenSource, nil
	case id.file != "":
		data, err := os.ReadFile(id.file)
		if err != nil {
			return nil, err
		}
		creds, err := google.CredentialsFromJSONWithType(ctx, data, google.ServiceAccount, cloudSQLLoginScope)
		if err != nil {
			return nil, err
		}
		return creds.TokenSource, nil
	case id.preferMetadata:
		// ADC checks GOOGLE_APPLICATION_CREDENTIALS first, so a stray key path
		// would shadow the workload's attached identity; the metadata server
		// rules that out.
		return google.ComputeTokenSource("", cloudSQLLoginScope), nil
	}
	creds, err := google.FindDefaultCredentials(ctx, cloudSQLLoginScope)
	if err != nil {
		return nil, err
	}
	return creds.TokenSource, nil
}

// cloudSQLIAMToken returns a tokenFunc for Cloud SQL IAM database auth.
//
// Minting a GCP token is a network round trip to the OAuth endpoint (unlike
// RDS's local presign), so — as in Python — the credential is built once, on
// first use, and its token is refreshed only when it has expired, never on
// every connection. A failed build is not cached, so the next connection
// retries it.
func cloudSQLIAMToken(id gcpIdentity) (tokenFunc, error) {
	if err := id.validate(); err != nil {
		return nil, err
	}
	var (
		mu sync.Mutex
		ts oauth2.TokenSource
	)
	return func(context.Context) (string, error) {
		mu.Lock()
		if ts == nil {
			built, err := buildCloudSQLTokenSource(id)
			if err != nil {
				mu.Unlock()
				return "", fmt.Errorf("%w: failed to build Cloud SQL IAM credentials: %w", core.ErrSQLAuth, err)
			}
			ts = oauth2.ReuseTokenSource(nil, built)
		}
		src := ts
		mu.Unlock()

		tok, err := src.Token()
		if err != nil {
			return "", fmt.Errorf("%w: failed to mint Cloud SQL IAM access token: %w", core.ErrSQLAuth, err)
		}
		return tok.AccessToken, nil
	}, nil
}

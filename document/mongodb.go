package document

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// NewMongoDB builds a *mongo.Client for self-hosted MongoDB. Unlike
// NewDocumentDB, authentication and TLS are optional and replica sets are
// supported. cfg.URI wins over cfg.Host; TLSCAFile and TLSCertKeyFile apply to
// both.
func NewMongoDB(cfg Config) (*mongo.Client, error) {
	uri, err := mongoDBURI(cfg)
	if err != nil {
		return nil, err
	}
	return connect(uri, cfg)
}

func mongoDBURI(cfg Config) (string, error) {
	params := url.Values{}
	if cfg.TLSCAFile != "" {
		params.Set("tlsCAFile", cfg.TLSCAFile)
	}
	if cfg.TLSCertKeyFile != "" {
		params.Set("tlsCertificateKeyFile", cfg.TLSCertKeyFile)
	}
	if cfg.URI != "" {
		return addURIParams(cfg.URI, params), nil
	}

	if cfg.Host == "" {
		return "", fmt.Errorf("%w: mongodb requires URI or Host", core.ErrDocumentConnection)
	}
	if cfg.Password != "" && cfg.Username == "" {
		return "", fmt.Errorf("%w: Password was given without Username", core.ErrDocumentConnection)
	}
	if cfg.TLS != nil {
		params.Set("tls", strconv.FormatBool(*cfg.TLS))
	} else if len(params) > 0 {
		params.Set("tls", "true")
	}
	if cfg.ReplicaSet != "" {
		params.Set("replicaSet", cfg.ReplicaSet)
	}
	if cfg.AuthSource != "" {
		params.Set("authSource", cfg.AuthSource)
	}

	port := cfg.Port
	if port == 0 {
		port = 27017
	}
	var hosts []string
	for _, h := range strings.Split(cfg.Host, ",") {
		h = strings.TrimSpace(h)
		if _, _, err := net.SplitHostPort(h); err != nil {
			h = net.JoinHostPort(strings.Trim(h, "[]"), strconv.Itoa(port))
		}
		hosts = append(hosts, h)
	}
	var userinfo string
	if cfg.Username != "" {
		userinfo = url.UserPassword(cfg.Username, cfg.Password).String() + "@"
	}
	return addURIParams("mongodb://"+userinfo+strings.Join(hosts, ",")+"/", params), nil
}

// addURIParams appends the params a MongoDB URI does not already set.
func addURIParams(uri string, params url.Values) string {
	base, query, _ := strings.Cut(uri, "?")
	for _, opt := range strings.Split(query, "&") {
		name, _, _ := strings.Cut(opt, "=")
		for k := range params {
			if strings.EqualFold(k, name) {
				params.Del(k)
			}
		}
	}
	if len(params) == 0 {
		return uri
	}
	// Options must follow a slash: mongodb://host?x=y is invalid.
	if _, rest, ok := strings.Cut(base, "://"); ok && !strings.Contains(rest, "/") {
		base += "/"
	}
	if query != "" {
		query += "&"
	}
	return base + "?" + query + params.Encode()
}

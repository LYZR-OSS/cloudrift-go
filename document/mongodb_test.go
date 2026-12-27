package document

import (
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestMongoDBURI(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
		want string
	}{
		{"no auth, no TLS", Config{Host: "h"}, "mongodb://h:27017/"},
		{"replica set", Config{Host: "h1, h2:27018,::1", Port: 27020, ReplicaSet: "rs0", AuthSource: "app"},
			"mongodb://h1:27020,h2:27018,[::1]:27020/?authSource=app&replicaSet=rs0"},
		{"a TLS file turns TLS on", Config{Host: "h", TLSCAFile: "/ca.pem"},
			"mongodb://h:27017/?tls=true&tlsCAFile=%2Fca.pem"},
		{"explicit TLS", Config{Host: "h", TLS: core.Ptr(true)}, "mongodb://h:27017/?tls=true"},
		{"URI untouched", Config{URI: "mongodb://u:p@h1,h2/?replicaSet=rs0"}, "mongodb://u:p@h1,h2/?replicaSet=rs0"},
		{"URI gains a slash and options", Config{URI: "mongodb://h", TLSCAFile: "/ca.pem"},
			"mongodb://h/?tlsCAFile=%2Fca.pem"},
		{"URI options win", Config{URI: "mongodb://h/?tlscafile=/own.pem", TLSCAFile: "/ca.pem"},
			"mongodb://h/?tlscafile=/own.pem"},
	} {
		got, err := mongoDBURI(tc.cfg)
		if err != nil || got != tc.want {
			t.Errorf("%s: got %q, %v; want %q", tc.name, got, err, tc.want)
		}
	}
}

func TestMongoDBRejectsIncompleteConfig(t *testing.T) {
	for _, cfg := range []Config{{}, {Host: "h", Password: "p"}} {
		if _, err := New("mongodb", cfg); !errors.Is(err, core.ErrDocumentConnection) {
			t.Errorf("%+v: err = %v; want core.ErrDocumentConnection", cfg, err)
		}
	}
}

// The driver must decode exactly the password that was configured. A space used
// to reach it as '+'.
func TestPasswordSurvivesTheURI(t *testing.T) {
	const password = `p w+/@:?#%&"é`
	cfg := Config{Host: "h", Username: "u@x", Password: password, TLS: core.Ptr(false)}
	mongodb, err := mongoDBURI(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, uri := range []string{mongodb, documentDBURI(cfg)} {
		opts := options.Client().ApplyURI(uri)
		if err := opts.Validate(); err != nil {
			t.Fatalf("%s: %v", uri, err)
		}
		if opts.Auth.Username != "u@x" || opts.Auth.Password != password {
			t.Errorf("%s decoded to %q / %q", uri, opts.Auth.Username, opts.Auth.Password)
		}
	}
}

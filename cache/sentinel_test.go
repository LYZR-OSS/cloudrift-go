package cache

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

func TestSentinelAddrs(t *testing.T) {
	got := sentinelAddrs("s1, s2:26380,,::1,[::1]:26381")
	want := []string{"s1:26379", "s2:26380", "[::1]:26379", "[::1]:26381"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v; want %v", got, want)
	}
}

func TestSentinelRequiresAddressesAndMaster(t *testing.T) {
	for _, cfg := range []Config{{MasterName: "m"}, {Sentinels: " , ", MasterName: "m"}, {Sentinels: "s1"}} {
		if _, err := New(context.Background(), "redis", "from_sentinel", cfg); !errors.Is(err, core.ErrCacheConnection) {
			t.Errorf("%+v: err = %v; want core.ErrCacheConnection", cfg, err)
		}
	}
}

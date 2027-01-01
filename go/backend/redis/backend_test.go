package redis

import (
	"os"
	"testing"

	"github.com/mudssky/jobloom/go/internal/conformance"
)

func config(t *testing.T) Config {
	t.Helper()
	url := os.Getenv("JOBLOOM_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set JOBLOOM_TEST_REDIS_URL to run the Redis 7+ integration suite")
	}
	return Config{URL: url, KeyPrefix: newID("jobloom_test")}
}

func open(t *testing.T, cfg Config) *Backend {
	t.Helper()
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("open Redis: %v", err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close Redis: %v", err)
		}
	})
	return b
}

func factory(t *testing.T) conformance.Fixture {
	t.Helper()
	cfg := config(t)
	b := open(t, cfg)
	return conformance.Fixture{Store: b, Peer: open(t, cfg), DispatchSeed: dispatchSeed(t, b), StepCount: func(id string) int {
		n, err := b.client.HLen(t.Context(), cfg.KeyPrefix+":v1/steps:"+id).Result()
		check(t, err)
		return int(n)
	}, SeedToken: seedToken(t, b), ObserveClaim: observeClaim(t, b)}
}

func TestBackend(t *testing.T) { t.Parallel(); conformance.RunBackendConformance(t, factory) }
func TestRuntime(t *testing.T) { t.Parallel(); conformance.RunRuntimeConformance(t, factory) }
func TestStorage(t *testing.T) { t.Parallel(); conformance.RunStorageChecks(t, factory) }
func TestHTTP(t *testing.T)    { t.Parallel(); conformance.RunHTTPConformance(t, factory) }

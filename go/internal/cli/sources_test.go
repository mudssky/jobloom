package cli

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/postgres"
)

func TestPostgresUpgradeAndReadOnlyCLI(t *testing.T) {
	dsn := os.Getenv("JOBLOOM_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("requires isolated test PostgreSQL")
	}
	namespace := "jlc_" + strings.ToLower(rand.Text())
	env := map[string]string{"JOBLOOM_DSN": dsn}
	flags := []string{"--schema", namespace, "--prefix", "team_", "--json"}
	reject(t, env, "invalid_state_transition", "health", "--schema", namespace, "--prefix", "team_")
	invoke(t, env, append([]string{"db", "upgrade"}, flags...)...)
	host, err := postgres.Open(t.Context(), postgres.Config{DSN: dsn, Naming: jl.DatabaseNamingConfig{Schema: namespace, TablePrefix: "team_"}})
	check(t, err)
	defer host.Close()
	defer func() {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		// Only the random schema generated here, never the default schema.
		if _, err := host.Pool().Exec(ctx, `DROP SCHEMA "`+namespace+`" CASCADE`); err != nil {
			t.Error("could not clean the CLI test namespace")
		}
	}()
	item, err := host.Enqueue(t.Context(), jl.EnqueueRequest{JobType: "collect", SubmissionID: "SECRET_SENTINEL"})
	check(t, err)
	raw := invoke(t, env, append([]string{"job", "list"}, flags...)...)
	if !strings.Contains(raw, item.Job.ID) {
		t.Fatal("read-only command missed the host job")
	}
	reject(t, env, "forbidden", "job", "cancel", item.Job.ID, "--schema", namespace, "--prefix", "team_")
}

func TestRedisCLIUsesReadOnlySource(t *testing.T) {
	url := os.Getenv("JOBLOOM_TEST_REDIS_URL")
	if url == "" {
		t.Skip("requires isolated test Redis")
	}
	prefix := "jlc_" + strings.ToLower(rand.Text())
	env := map[string]string{"JOBLOOM_DSN": url}
	raw := invoke(t, env, "job", "list", "--prefix", prefix, "--json")
	if !strings.Contains(raw, `"jobs":[]`) {
		t.Fatal("empty Redis list was not a JSON array")
	}
	invoke(t, env, "queue", "stats", "--prefix", prefix)
	reject(t, env, "invalid_argument", "db", "upgrade", "--prefix", prefix)
	reject(t, env, "forbidden", "job", "retry", "any", "--prefix", prefix)
}

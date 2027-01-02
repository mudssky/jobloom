package cli

import (
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

func TestUpgradeSQLFromFlags(t *testing.T) {
	for _, from := range []string{"", "2", "0000", "0002 ", "9999", "0002;SECRET_SENTINEL"} {
		reject(t, nil, "invalid_argument", "db", "upgrade-sql", "--driver=sqlite", "--from="+from)
	}
	reject(t, nil, "invalid_argument", "db", "upgrade-sql", "--driver=postgres", "--from", "0001", "--from", "0002")
	reject(t, nil, "invalid_argument", "db", "upgrade", "--from", "0001")
}

func TestUpgradeSQLFrom(t *testing.T) {
	for _, driver := range []string{"sqlite", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			var schema string
			table := "q_"
			dsn := filepath.Join(t.TempDir(), "test.db")
			driverName := driver
			env := map[string]string{"JOBLOOM_DSN": "sqlite:" + dsn}
			flags := []string{"--prefix", "q_"}
			if driver == "postgres" {
				dsn = os.Getenv("JOBLOOM_TEST_PG_DSN")
				if dsn == "" {
					t.Skip("requires isolated test PostgreSQL")
				}
				schema = "jlc_" + strings.ToLower(rand.Text())
				flags = append(flags, "--schema", schema)
				table = schema + ".q_"
				driverName = "pgx"
				env["JOBLOOM_DSN"] = dsn
			}
			export := append([]string{"db", "upgrade-sql", "--driver", driver}, flags...)
			db, err := sql.Open(driverName, dsn)
			check(t, err)
			defer db.Close()
			if schema != "" {
				defer db.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
			}
			conn, err := db.Conn(ctx)
			check(t, err)
			defer conn.Close()
			exec := func(stmt string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, stmt)
				check(t, err)
			}
			rejectScript := func(stmt string) {
				t.Helper()
				if _, err := conn.ExecContext(ctx, stmt); err == nil || !strings.Contains(err.Error(), "jobloom_expect_") {
					t.Fatalf("expected starting layout check to fail, got %v", err)
				}
				exec("ROLLBACK")
			}
			// The immutable 0003 header delimits a real, custom-named 0002 bootstrap.
			base, _, ok := strings.Cut(invoke(t, nil, export...), "-- JobLoom v1, revision 0003")
			if !ok {
				t.Fatal("missing revision boundary")
			}
			exec(base + "COMMIT;")
			ledger := table + "schema_migrations"
			exec("INSERT INTO " + table + "jobs(id,job_type,run_at,created_at,updated_at) " +
				"SELECT 'pending_1','demo',applied_at,applied_at,applied_at FROM " + ledger + " WHERE version='0001'")

			delta := invoke(t, nil, append(export, "--from", "0002")...)
			var result map[string]string
			check(t, json.Unmarshal([]byte(invoke(t, nil, append(export, "--from=0002", "--json")...)), &result))
			if result["sql"] != delta || result["version"] != sqlstore.LatestRevision() {
				t.Fatal("inconsistent export")
			}
			rejectScript(invoke(t, nil, append(export, "--from=0001")...))
			var sum string
			check(t, conn.QueryRowContext(ctx, "SELECT checksum FROM "+ledger+" WHERE version='0001'").Scan(&sum))
			exec("UPDATE " + ledger + " SET checksum='invalid' WHERE version='0001'")
			rejectScript(delta)
			_, err = conn.ExecContext(ctx, "UPDATE "+ledger+" SET checksum=$1 WHERE version='0001'", sum)
			check(t, err)
			exec("CREATE TABLE " + table + "job_steps (id text)")
			rejectScript(delta)
			exec("DROP TABLE " + table + "job_steps")
			var version string
			check(t, conn.QueryRowContext(ctx, "SELECT max(version) FROM "+ledger).Scan(&version))
			if version != "0002" {
				t.Fatal("changed ledger on failed check")
			}
			exec(delta)
			rejectScript(delta)
			verify := invoke(t, nil, append(export, "--from", sqlstore.LatestRevision())...)
			exec(verify)
			// The normal read-only path independently validates the upgraded ledger.
			jobs := invoke(t, env, append([]string{"job", "list", "--status", "pending", "--json"}, flags...)...)
			if !strings.Contains(jobs, "pending_1") {
				t.Fatal("lost pending job")
			}
			exec("DROP TABLE " + table + "cache")
			rejectScript(verify)
		})
	}
}

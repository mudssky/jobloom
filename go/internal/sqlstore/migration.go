package sqlstore

import (
	"regexp"
	"strings"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

var tables = []string{"schema_migrations", "jobs", "runs", "attempts", "schedules", "schedule_runs", "leader_leases", "cache"}
var identifier = regexp.MustCompile(`\b(idx_|uq_)?jobloom_[a-z0-9_]+\b`)

func (s *Store) source() string {
	if s.pg {
		return contracts.Postgres
	}
	return contracts.SQLite
}

// Only tokens from the embedded immutable baseline are substituted. Table
// suffixes go through the same allowlist as ordinary statements. A postgres
// index name has no schema component, even when its table is qualified.
func (s *Store) rendered() (string, error) {
	var invalid bool
	statement := identifier.ReplaceAllStringFunc(s.source(), func(token string) string {
		if logical, found := strings.CutPrefix(token, "jobloom_"); found {
			name, err := s.cfg.Naming.Table(s.cfg.Mode, logical)
			if err != nil {
				invalid = true
			}
			return name
		}
		idx := strings.Replace(token, "jobloom_", s.cfg.Naming.TablePrefix, 1)
		if len(idx) > 63 {
			invalid = true
		}
		return `"` + idx + `"`
	})
	if invalid {
		return "", jl.ErrInvalidArgument
	}
	// The catalog check is our idempotence guard. Failing on a name
	// collision is safer than adopting an unrelated existing table/index.
	statement = strings.ReplaceAll(statement, " IF NOT EXISTS ", " ")
	return statement, nil
}

func (s *Store) schemaSQL() string {
	if s.cfg.Naming.Schema == "" {
		return ""
	}
	return `CREATE SCHEMA IF NOT EXISTS "` + s.cfg.Naming.Schema + `"`
}

// UpgradeSQL emits a complete, fail-fast bootstrap for an EMPTY namespace.
// This deliberately fails on existing tables. Use Open(AutoMigrate) to
// verify an existing installation instead of blindly stamping it as 0001.
func UpgradeSQL(mode jl.BackendMode, naming jl.DatabaseNamingConfig) (string, error) {
	s, err := layout(Config{Mode: mode, Naming: naming})
	if err != nil {
		return "", err
	}
	body, err := s.rendered()
	if err != nil {
		return "", err
	}
	var sql strings.Builder
	// These literals contain only normalized identifiers and a hex digest,
	// never a supplied value or an interpolated connection string.
	sql.WriteString("-- JobLoom 0001. Empty namespace only. Stop on the first error.\n")
	now := "CAST(strftime('%s','now') AS INTEGER)*1000+CAST(substr(strftime('%f','now'),4,3) AS INTEGER)"
	if s.pg {
		sql.WriteString("BEGIN;\nSELECT pg_advisory_xact_lock(hashtextextended('jobloom:migrate:" + s.Namespace() + "',0));\n")
		if schema := s.schemaSQL(); schema != "" {
			sql.WriteString(schema + ";\n")
		}
		now = "clock_timestamp()"
	} else {
		sql.WriteString("BEGIN IMMEDIATE;\n")
	}
	sql.WriteString(body)
	sql.WriteString("\nINSERT INTO " + s.migrations + " (version,checksum,applied_at) VALUES ('0001','" + checksum(s.source()) + "'," + now + ");\nCOMMIT;\n")
	return sql.String(), nil
}

func (q session) prepare(migrate bool) error {
	if q.pg && migrate {
		if _, err := q.exec("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "jobloom:migrate:"+q.Namespace()); err != nil {
			return err
		}
		if schema := q.schemaSQL(); schema != "" {
			if _, err := q.exec(schema); err != nil {
				return err
			}
		}
	}
	var args params
	names := make([]any, len(tables))
	for i, logical := range tables {
		names[i] = q.cfg.Naming.TablePrefix + logical
	}
	in := args.group(names...)
	stmt := "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN " + in
	if q.pg {
		schema := args.bind(optional(q.cfg.Naming.Schema))
		stmt = "SELECT count(*) FROM pg_catalog.pg_tables WHERE tablename IN " + in + " AND schemaname=COALESCE(" + schema + "::text,current_schema()::text)"
	}
	var count int
	if err := q.row(stmt, args...).Scan(&count); err != nil {
		return dbError(err)
	}
	sum := checksum(q.source())
	if count > 0 {
		if count != len(tables) {
			return jl.ErrInvalidTransition
		}
		var total, matches int
		err := q.row("SELECT count(*),count(*) FILTER (WHERE version='0001' AND checksum=$1) FROM "+q.migrations, sum).Scan(&total, &matches)
		if err != nil {
			return dbError(err)
		}
		if total != 1 || matches != 1 {
			return jl.ErrInvalidTransition
		}
		return nil
	}
	if !migrate {
		return jl.ErrInvalidTransition
	}
	ddl, err := q.rendered()
	if err != nil {
		return err
	}
	// The 0001 baseline consists of simple statements only, no procedural
	// blocks or semicolons in literals. Native PG accepts one per Exec.
	for _, part := range strings.Split(ddl, ";") {
		if step := strings.TrimSpace(part); step != "" {
			if _, err = q.exec(step); err != nil {
				return err
			}
		}
	}
	now, err := q.now()
	if err != nil {
		return err
	}
	return q.change(jl.ErrInvalidTransition, "INSERT INTO "+q.migrations+"(version,checksum,applied_at) VALUES ('0001',$1,$2)", sum, q.stamp(now))
}
